# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import collections
import contextlib
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import burr.core.config
from burr.core.config import (
    AppConfig,
    PlottingConfig,
    RuntimeConfig,
    ScheduleConfig,
)
from burr.models.observation import ObservationRequest
from burr.models.run import BurrRun
from burr.models.site import LightingCondition, SiteMetadata
from burr.run.utils import get_or_create_run
from burr.scheduler.factory import build_scheduler
from burr.scheduler.scheduler import Scheduler
from burr.scheduler.slot import TaskSlot
from burr.task_source.calsats.manager import CalibrationSatelliteManager
from burr.task_source.coverage.manager import SkyCoverageManager
from burr.task_source.flats.manager import FlatFieldManager
from burr.task_source.lunar.manager import LunarBackgroundManager
from burr.task_source.photometry.manager import PhotometricStandardsManager
from burr.task_source.protocol import TaskSource
from loguru import logger
from pydantic import BaseModel, Field

import sensorkit.api as sk
from sensorkit.astro.common import SitePosition
from sensorkit.burr.models import CollectConfig
from sensorkit.burr.tasks import build_sk_tasks
from sensorkit.common.aio import defer_cancellation


class BurrConfig(BaseModel):
    controller: sk.ControllerRef
    plotting: PlottingConfig = Field(default_factory=PlottingConfig)
    runtime: RuntimeConfig = Field(default_factory=RuntimeConfig)
    schedule: ScheduleConfig = Field(default_factory=ScheduleConfig)
    collect: CollectConfig = Field(default_factory=CollectConfig)
    minimum_altitude_degrees: float = 0.0
    raw_data_root: Path | None = None

    async def to_app_config(self, kit: sk.SensorKit):
        self.controller.resolve(kit)
        pos = await self.controller.require().kv_get_model(SitePosition)
        return AppConfig(
            stage="stage",
            plotting=self.plotting,
            runtime=self.runtime,
            site=SiteMetadata(
                name=self.controller.name or "unknown",
                latitude=pos.latitude_degrees,
                longitude=pos.longitude_degrees,
                altitude_km=pos.altitude_km,
                minimum_altitude_degrees=self.minimum_altitude_degrees,
            ),
            schedule=self.schedule,
        )


sk.declare_config_section(
    "burr",
    list[BurrConfig],
    id_source="by_subkey",
    service_path=__name__,
)


@sk.declare_program
class BurrProgram:
    """Scheduling program backed by the burr scheduler.

    Builds burr task sources (sky coverage, calibration satellites, twilight flats,
    lunar background, photometric standards), advertises observation intervals as
    offers, and translates scheduled burr slots into sensorkit collect tasks.
    """

    run: BurrRun | None = None
    sources: dict[str, TaskSource] | None = None
    scheduler: Scheduler | None = None
    _offer_task: asyncio.Task | None = None

    def __init__(self, *, now: Callable[[], datetime] | None = None, offer_cadence: float = 1800):
        self._now = now or (lambda: datetime.now(UTC))
        self._offer_cadence = offer_cadence

    @sk.on_attach
    async def startup(self):
        self._queue: collections.deque[PendingTask] = collections.deque()

        # Get configuration.
        program = sk.program()
        self.config = await program.kv_get_model(BurrConfig)
        self.app_config = await self.config.to_app_config(program.sensorkit())
        logger.debug(f"burr service starting for site {self.app_config.site.name}")

        # FIXME: Burr needs a way of setting config
        burr.core.config._config_instance = self.app_config

    @sk.on_enable
    async def enable(self):
        program = sk.program()
        await self._cleanup_offer_task()

        # Set the assigned controller name in burr's internal config.
        # FIXME: SK API needs a public way to get at the assigned controller.
        self.app_config.site.name = program._state.enable_state.controller

        await self._start_night(self._now())
        self._offer_task = asyncio.create_task(self._offer_loop(program))

    @sk.on_disable
    async def disable(self):
        await self._cleanup_offer_task()
        self.run = None
        self.sources = None
        self.scheduler = None
        program = sk.program()
        program.clear_offers()
        await program.publish_offers()

    @sk.task_factory
    async def next_task(self):
        await self.validate_instrument_selection()

        if not self._queue:
            await self._queue_next_request()
            if not self._queue:
                return

        pending = self._queue.popleft()
        error: Exception | None = None
        start_time = time.monotonic()

        try:
            deadline = pending.task.expiry_time
            if deadline is not None and self._now() >= deadline:
                raise TimeoutError("Burr collect expired before dispatch")

            logger.debug(
                f"yielding SK task for {pending.slot.name} "
                f"(request {pending.request.task_id}, "
                f"{'final' if pending.is_last_of_request else 'intermediate'} of fan-out)"
            )
            await (yield pending.task)
        except Exception as e:
            error = e

            # Drain the rest of the tasks for this request.
            while self._queue and not pending.is_last_of_request:
                pending = self._queue.popleft()

        if pending.is_last_of_request:
            duration = time.monotonic() - start_time

            # The request's last SK task has completed — record completion.
            # Treat any non-None result as success; the result type may or
            # may not expose success flags depending on sensorkit version.
            def finalize():
                if error:
                    pending.slot.record_failure()
                    pending.slot.source.on_request_failed(pending.request, str(error) or "unknown")
                else:
                    pending.slot.record_success(duration, self._current_condition(pending.run))
                    pending.slot.source.on_request_completed(pending.request, duration)

            await asyncio.to_thread(finalize)

    async def validate_instrument_selection(self) -> None:
        """Require named instruments on the configured and assigned controller."""
        names = [name for name, _ in self.config.collect.instrument_settings() if name is not None]

        if not names:
            return

        program = sk.program()
        # FIXME: Expose the assigned controller through the local public API.
        assigned = program._state.enable_state.controller
        configured = self.config.controller.name

        if assigned is None or assigned != configured:
            raise ValueError(
                f"Instrument selection requires controller '{configured}', "
                f"but this program is assigned to '{assigned}'"
            )

        details = await self.config.controller.require().get_details()
        available = {item.name for item in details.instruments}

        if missing := [name for name in names if name not in available]:
            listed = ", ".join(f"'{name}'" for name in missing)
            raise ValueError(f"Controller '{assigned}' has no instrument {listed}")

    async def _offer_loop(self, program: sk.ProgramImpl):
        logged_run = None
        while True:
            try:
                await self._roll_over_if_due()
                windows = self._offer_intervals()
                program.clear_offers()
                for start, end in windows:
                    program.add_offer(start, end)

                logger.debug("burr publishing offers")
                await program.publish_offers()

                if self.run is not logged_run:
                    logged_run = self.run
                    self.scheduler.log_status(
                        self._current_condition(self.run), offer_intervals=windows
                    )
            except Exception:
                logger.exception("Could not refresh Burr's observing windows")
                # A failed night build can mask a pending cancel.
                if asyncio.current_task().cancelling():
                    raise asyncio.CancelledError from None

            await asyncio.sleep(self._offer_cadence)

    async def _roll_over_if_due(self):
        now = self._now()
        midnight = self.run.lighting_schedule.local_midnight
        site_tz = self.run.site.get_timezone()
        # Burr's schedule ends twelve hours after midnight, which can differ from local noon.
        noon = midnight.astimezone(site_tz).replace(hour=12)
        if now >= noon:
            await self._start_night(now, previous_midnight=midnight)

    async def _start_night(self, now: datetime, *, previous_midnight: datetime | None = None):
        run, sources, scheduler = await defer_cancellation(
            asyncio.to_thread(self._build_night, now)
        )
        if run.lighting_schedule.local_midnight != previous_midnight:
            self.run, self.sources, self.scheduler = run, sources, scheduler

    def _build_night(self, now: datetime):
        config = self.app_config
        run = get_or_create_run(site=config.site, observation_date=now, new_config=config)
        sources = dict(self._build_task_sources(run))
        return run, sources, build_scheduler(config, run, sources)

    def _build_task_sources(self, run: BurrRun):
        config = self.config.schedule

        if config.twilight_flats.collect:
            yield "twilight_flats", FlatFieldManager(run, sk_data_root=self.config.raw_data_root)

        if config.lunar_background.collect:
            yield "lunar_background", LunarBackgroundManager(run)

        if config.photometric_standards.collect:
            yield "photometric_standards", PhotometricStandardsManager(run)

        if config.coverage.collect:
            yield "coverage", SkyCoverageManager(run)

        if config.calsats.collect:
            yield "calsats", CalibrationSatelliteManager(run)

    def _required_conditions(self) -> set[LightingCondition]:
        """Union of suitable_conditions across all registered task sources."""
        conditions: set[LightingCondition] = set()

        for slot in self.scheduler.slots:
            conditions.update(slot.source.suitable_conditions)

        return conditions

    def _offer_intervals(self) -> list[tuple[datetime, datetime]]:
        """Merged offer windows for the currently registered sources."""
        return self.run.lighting_schedule.merged_windows_for(self._required_conditions())

    def _current_condition(self, run: BurrRun) -> LightingCondition:
        try:
            return run.lighting_schedule.get_lighting_condition(self._now())
        except Exception as e:
            logger.warning(f"could not determine lighting condition: {e}")
            return LightingCondition.NIGHT

    async def _queue_next_request(self):
        run, scheduler = self.run, self.scheduler
        if run is None or scheduler is None:
            return

        tasks = await asyncio.to_thread(self._build_next_tasks, run, scheduler)
        if self.run is run:
            self._queue.extend(tasks)

    def _build_next_tasks(self, run: BurrRun, scheduler: Scheduler) -> list[PendingTask]:
        condition = self._current_condition(run)
        candidates = scheduler.ranked_suitable(condition)
        logger.info(f"SK requested next task (condition={condition.value})")

        if not candidates:
            logger.info(
                f"no suitable task source for condition={condition.value} — "
                "nothing to generate this cycle"
            )
            return []

        logger.info(
            f"considering {len(candidates)} suitable slot(s) in priority order: "
            f"{[s.name for s in candidates]}"
        )

        chosen_slot = None
        chosen_request = None

        for slot in candidates:
            task_id = str(uuid.uuid4())

            try:
                request = slot.source.generate_request(task_id=task_id)
            except Exception as e:
                logger.exception(
                    f"{slot.name}.generate_request raised: {e} — "
                    "recording failure, trying next slot"
                )
                slot.record_failure()
                continue

            if request is None:
                logger.info(
                    f"{slot.name}.generate_request returned None "
                    "(nothing to produce right now) — trying next slot"
                )
                slot.record_failure()
                continue

            chosen_slot = slot
            chosen_request = request
            break

        if chosen_slot is None:
            logger.info("every suitable slot returned None this cycle — nothing to generate")
            return []

        logger.info(
            f"selected {chosen_slot.name} → generating request {chosen_request.task_id} "
            f"target={type(chosen_request.target).__name__} "
            f"exposures={len(chosen_request.exposure_seconds)} "
            f"modes={[s.tracking_mode.value for s in chosen_request.exposure_map]}"
        )

        try:
            sk_tasks = list(
                build_sk_tasks(
                    run,
                    self.app_config,
                    chosen_request,
                    collect=self.config.collect,
                )
            )
        except Exception as e:
            logger.exception(f"could not build SK tasks for {chosen_slot.name} request: {e}")
            chosen_slot.record_failure()
            return []

        logger.info(
            f"{chosen_slot.name} request {chosen_request.task_id}: generated "
            f"{len(sk_tasks)} SK task(s) from {len(chosen_request.exposure_seconds)} "
            f"exposure(s) × {len(chosen_request.exposure_map)} mode(s)"
        )

        return [
            PendingTask(
                task=task,
                run=run,
                slot=chosen_slot,
                request=chosen_request,
                is_last_of_request=(i == len(sk_tasks) - 1),
            )
            for i, task in enumerate(sk_tasks)
        ]

    @sk.on_detach
    async def _cleanup_offer_task(self):
        if self._offer_task:
            self._offer_task.cancel()

            with contextlib.suppress(asyncio.CancelledError):
                await self._offer_task

            self._offer_task = None


@dataclass
class PendingTask:
    """A collect and the Burr request it contributes to."""

    task: sk.TaskSubmission
    run: BurrRun
    slot: TaskSlot
    request: ObservationRequest
    is_last_of_request: bool


@sk.service_entrypoint(version=sk.VERSION)
async def main(service: sk.Service):
    service.include(BurrProgram())
    await service.run()
