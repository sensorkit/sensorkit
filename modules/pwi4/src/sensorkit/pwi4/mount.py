# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import contextlib
import math
from typing import Literal, override

from astropy import units as u
from astropy.coordinates import ICRS, AltAz, EarthLocation, SkyCoord
from astropy.time import Time
from astropy.utils import iers
from loguru import logger
from pydantic import BaseModel

import sensorkit.api as sk
from sensorkit.astro.common import AltAzPointing, RADecPointing, ReferenceFrame, SitePosition
from sensorkit.astro.coords import Geodetic
from sensorkit.astro.target import (
    AltAzTarget,
    EphemerisTarget,
    FrameTarget,
    ICRSTarget,
    RateTarget,
    TLETarget,
)
from sensorkit.common.aio import AsyncLoop
from sensorkit.pwi4.device import (
    PWI4Client,
    PWI4Device,
    PWI4DeviceConfig,
    PWI4DeviceState,
)
from sensorkit.std import (
    AltAzArcseconds,
    ApplyOffset,
    AxisEnabled,
    AxisRate,
    AxisRates,
    AxisTargetDistance,
    AzimuthWrapRange,
    Connect,
    Connected,
    Deinit,
    DisableAxis,
    Disconnect,
    EnableAxis,
    FollowTarget,
    Home,
    Init,
    ModelAddPoint,
    ModelClearPoints,
    ModelDeletePoint,
    ModelDisablePoint,
    ModelEnablePoint,
    ModelLoad,
    ModelSave,
    MountAxis,
    MoveToPark,
    RADecArcseconds,
    SetAzimuthWrapRangeMin,
    SetParkPosition,
    Slewing,
    StandardMount,
    Stop,
    Tracking,
)

iers.conf.auto_download = False
iers.conf.auto_max_age = None


@sk.declare_keyword
class MountAxisEnabled(BaseModel):
    axis: list[AxisEnabled]


@sk.declare_keyword
class MountTargetDistance(BaseModel):
    axis: list[AxisTargetDistance]


async def wrap_autocenter_loop(
    client: PWI4Client,
    interval: float = 60.0,
    deadband_deg: float = 10.0,
):
    """Background task that keeps azimuth wrap centered.

    Periodically reads the current axis0 position and adjusts the wrap
    range minimum to keep it centered, preventing the mount from hitting
    a cable wrap limit during long tracking sessions.
    """

    stalled = False

    while True:
        try:
            await recenter_wrap(client, deadband_deg)

            if stalled:
                stalled = False
                logger.info("wrap autocenter recovered")
        except Exception as e:
            # Report the onset of a run of failures only, so a sustained outage
            # does not repeat every interval.
            if not stalled:
                stalled = True
                logger.opt(exception=e).warning(
                    "wrap autocenter stalled; the mount can reach a cable wrap limit"
                )

        await asyncio.sleep(interval)


async def recenter_wrap(client: PWI4Client, deadband_deg: float):
    """Move the axis0 wrap range so the current position sits near its center.

    The move is skipped when the range is already centered to within
    deadband_deg.
    """

    st = await client.status()

    pos = client.get_float(st, "mount.axis0.position_degs")
    min_mech = client.get_float(st, "mount.axis0.min_mech_position_degs")
    max_mech = client.get_float(st, "mount.axis0.max_mech_position_degs")
    current_min = client.get_float(st, "mount.axis0_wrap_range_min_degs")

    desired_min = pos - 180.0
    desired_min = max(desired_min, min_mech)
    desired_min = min(desired_min, max_mech - 360.0)

    if abs(desired_min - current_min) >= deadband_deg:
        await client.request(
            "/mount/set_axis0_wrap_range_min",
            params={"degs": desired_min},
        )


def altaz_rates_to_radec_rates(
    alt_deg: float,
    az_deg: float,
    alt_rate_deg_per_sec: float,
    az_rate_deg_per_sec: float,
    location: EarthLocation,
    time: Time,
) -> tuple[float, float]:
    """Convert altitude and azimuth angular rates to equatorial rates.

    Args:
        az_deg: Azimuth in degrees.
        alt_deg: Altitude in degrees.
        az_rate_deg_per_sec: Azimuth rate in degrees per second.
        alt_rate_deg_per_sec: Altitude rate in degrees per second.
        location: Observer location.
        time: Observation time.

    Returns:
        Right ascension and declination rates, in degrees per second.
    """

    # Numerical derivative for rates
    dt = 0.01  # seconds

    # Current AltAz coordinate
    coord_altaz = SkyCoord(
        alt=alt_deg * u.deg,
        az=az_deg * u.deg,
        frame=AltAz(obstime=time, location=location)
    )

    # Convert to RA/Dec
    coord_radec = coord_altaz.transform_to(ICRS())
    ra_deg = coord_radec.ra.deg
    dec_deg = coord_radec.dec.deg

    # New alt/az after dt
    new_alt = alt_deg + alt_rate_deg_per_sec * dt
    new_az = az_deg + az_rate_deg_per_sec * dt

    # Create coordinate at new Alt/Az
    new_coord_altaz = SkyCoord(
        alt=new_alt * u.deg,
        az=new_az * u.deg,
        frame=AltAz(obstime=time + dt * u.s, location=location)
    )

    # Transform to RA/Dec
    new_coord_radec = new_coord_altaz.transform_to(ICRS())

    # Compute rates in deg/sec
    ra_rate_deg_per_sec = (new_coord_radec.ra.deg - ra_deg) / dt
    dec_rate_deg_per_sec = (new_coord_radec.dec.deg - dec_deg) / dt

    return ra_rate_deg_per_sec, dec_rate_deg_per_sec


@sk.declare_device(type=StandardMount)
class PWI4Mount(PWI4Device):
    """PWI4 mount implementation."""

    config: PWI4MountConfig
    device_name = "Mount"

    slew_onset_timeout = 2.0
    """Seconds to wait for a commanded slew to begin before waiting for it to settle.

    Also the worst-case stall on a positional no-op, such as parking when already parked.
    """

    homing_sample_interval = 1.0
    """Seconds between status samples while homing."""

    homing_motion_timeout = 10.0
    """Seconds to confirm stationary axes or detect the first axis movement.

    The first deadline starts with the stop request. The second starts when the home
    request returns.
    """

    homing_stationary_threshold_degs = 0.001
    """Displacement between samples below which an axis counts as stationary."""

    homing_stationary_intervals = 2
    """Number of consecutive intervals in which both axes must be stationary."""

    def __init__(self, config: PWI4MountConfig, client: PWI4Client):
        super().__init__(config=config, client=client)
        self._geodetic: Geodetic | None = None
        self._location: EarthLocation | None = None
        self._wrap_task: asyncio.Task | None = None
        self._sidereal = False

    @sk.on_attach
    async def entity_init(self):
        device = sk.device()

        # Restore state
        try:
            self.state = await device.kv_get_model(PWI4MountState)
            logger.debug(f"restored state for {device.entity}")
        except Exception:
            self.state = PWI4MountState()
            logger.warning(f"No saved state for {device.entity}")

        # Site location
        st = await self.client.status()
        self._site_lat = self.client.get_float(st, "site.latitude_degs")
        self._site_lon = self.client.get_float(st, "site.longitude_degs")
        self._site_elev = self.client.get_float(st, "site.height_meters")
        self._geodetic = Geodetic(
            lon=self._site_lon,
            lat=self._site_lat,
            elev=self._site_elev,
        )
        self._location = EarthLocation(
            lat=self._site_lat * u.deg,
            lon=self._site_lon * u.deg,
            height=(self._site_elev) * u.m,
        )
        logger.debug(
            f"site info: lat={self._site_lat}, lon={self._site_lon}, "
            f"height={self._site_elev} m"
        )

        self.status_loop = AsyncLoop(
            self.status_publish, interval=self.config.status_frequency_slow, log=True
        )
        self.fast_loop = AsyncLoop(
            self.status_publish_fast, interval=self.config.status_frequency_fast, log=True
        )

    @sk.on_detach
    async def entity_deinit(self):
        await asyncio.sleep(self.config.status_frequency_slow)
        await self.status_loop.stop()
        await self.fast_loop.stop()
        await self.mount_disconnect(Disconnect())
        await sk.device().kv_put_model(self.state)

    @sk.command_handler
    async def mount_init(self, cmd: Init):
        # Connect to the hardware
        self._reconnect = lambda: self.mount_connect(Connect())

        await self.mount_connect(Connect())
        self.status_loop.start()

        # Enable the motors
        await asyncio.gather(
            self.mount_enable_axis(EnableAxis(axis=MountAxis.AZIMUTH)),
            self.mount_enable_axis(EnableAxis(axis=MountAxis.ALTITUDE)),
        )

        # Zero out any residual rates
        await self.client.request(
            "/mount/offset",
            params={
                "ra_set_rate_arcsec_per_sec": 0,
                "dec_set_rate_arcsec_per_sec": 0,
            },
        )
        await self.client.request("/mount/tracking_off")

        # Home, as needed
        await self.mount_home(Home())

        # Initialize the optical tube
        await self.init_ot()

        # Keep the mount azimuth centered w.r.t. the wrap
        if self.config.wrap_autocenter:
            self._wrap_task = asyncio.create_task(
                wrap_autocenter_loop(
                    self.client,
                    interval=self.config.wrap_interval,
                    deadband_deg=self.config.wrap_deadband_deg,
                )
            )

    @sk.command_handler
    async def mount_deinit(self, cmd: Deinit):
        if not self.device_connected:
            # Init may not have run, but mount may still be tracking from a failed run.
            # Connect so we can ensure it's parked.
            try:
                await self.mount_connect(Connect())
            except Exception:
                logger.warning("Unable to connect mount for Deinit park; skipping")
                return

        await self.fast_loop.stop()
        await self.mount_stop(Stop())

        if self._wrap_task is not None:
            self._wrap_task.cancel()

            with contextlib.suppress(asyncio.CancelledError):
                await self._wrap_task

        await self.mount_park(MoveToPark())
        await asyncio.gather(
            self.mount_disable_axis(DisableAxis(axis=MountAxis.AZIMUTH)),
            self.mount_disable_axis(DisableAxis(axis=MountAxis.ALTITUDE)),
        )
        await self.deinit_ot()

    @sk.command_handler
    async def mount_connect(self, cmd: Connect):
        logger.debug("connecting to mount")
        await self.client.request("/mount/connect")

        async with asyncio.timeout(self.config.timeout):
            await self.client.poll(
                lambda s: self.client.get_bool(s, "mount.is_connected"),
            )

        self.device_connected = True
        await sk.device().publish(Connected(is_connected=True))

        logger.debug("connected to mount")

    @sk.command_handler
    async def mount_disconnect(self, cmd: Disconnect):
        logger.debug("disconnecting from mount")
        await self.client.request("/mount/disconnect")

        async with asyncio.timeout(self.config.timeout):
            await self.client.poll(
                lambda s: not self.client.get_bool(s, "mount.is_connected"),
            )

        self.device_connected = False
        await sk.device().publish(Connected(is_connected=False))

        logger.debug("disconnected from mount")

    @sk.command_handler
    async def mount_enable_axis(self, cmd: EnableAxis):
        await self.require_connected()
        axis = 0 if cmd.axis == MountAxis.AZIMUTH else 1
        logger.debug(f"enabling axis {axis}")
        await self.client.request("/mount/enable", params={"axis": axis})
        logger.debug(f"enabled axis {axis}")

    @sk.command_handler
    async def mount_disable_axis(self, cmd: DisableAxis):
        await self.require_connected()
        axis = 0 if cmd.axis == MountAxis.AZIMUTH else 1
        logger.debug(f"disabling axis {axis}")
        await self.client.request("/mount/disable", params={"axis": axis})
        logger.debug(f"disabled axis {axis}")

    @sk.command_handler
    async def mount_stop(self, cmd: Stop):
        await self.require_connected()

        logger.debug("stopping mount")
        await self.client.request("/mount/stop")
        await self._wait_for_mount(await_onset=False)
        logger.debug("stopped mount")
        self._sidereal = False

        await self.fast_loop.stop()

    @sk.command_handler
    async def mount_home(self, cmd: Home):
        await self.require_connected()

        match self.config.homing:
            case "disabled":
                return
            case "flags" if self._axes_initialized(await self.client.status()):
                return

        await asyncio.gather(
            self.mount_enable_axis(EnableAxis(axis=MountAxis.AZIMUTH)),
            self.mount_enable_axis(EnableAxis(axis=MountAxis.ALTITUDE)),
        )

        logger.debug("homing mount")
        try:
            match self.config.homing:
                case "flags":
                    async with asyncio.timeout(self.config.timeout):
                        await self.client.request("/mount/find_home")
                        await self.client.poll(
                            self._axes_initialized, interval=self.homing_sample_interval
                        )
                        await self._wait_for_axes_to_be_stationary()
                case "motion":
                    await self._home_by_motion()
        except BaseException:
            with contextlib.suppress(Exception):
                await self.client.request("/mount/stop")
            raise

        logger.debug("homed mount")

    def _axes_initialized(self, status: dict[str, str]) -> bool:
        return self.client.get_bool(
            status, "mount.axis0.is_position_initialized"
        ) and self.client.get_bool(status, "mount.axis1.is_position_initialized")

    async def _home_by_motion(self):
        async with asyncio.timeout(self.homing_motion_timeout):
            await self.mount_stop(Stop())
            origin = await self._wait_for_axes_to_be_stationary()

        await self.client.request("/mount/find_home")
        async with asyncio.timeout(self.config.timeout):
            async with asyncio.timeout(self.homing_motion_timeout):
                await self._wait_for_axes_to_move(origin)
            await self._wait_for_axes_to_be_stationary()

    def _axes_moved(self, before: tuple[float, float], after: tuple[float, float]) -> bool:
        return any(
            abs(b - a) >= self.homing_stationary_threshold_degs
            for a, b in zip(before, after, strict=True)
        )

    async def _read_axis_positions(self) -> tuple[float, float]:
        status = await self.client.status()
        axis0 = self.client.get_float(status, "mount.axis0.position_degs", default=math.nan)
        axis1 = self.client.get_float(status, "mount.axis1.position_degs", default=math.nan)
        if not (math.isfinite(axis0) and math.isfinite(axis1)):
            raise ValueError("PWI4 homing requires finite positions for both mount axes")

        return axis0, axis1

    async def _wait_for_axes_to_move(self, origin: tuple[float, float]):
        while True:
            await asyncio.sleep(self.homing_sample_interval)
            if self._axes_moved(origin, await self._read_axis_positions()):
                return

    async def _wait_for_axes_to_be_stationary(self) -> tuple[float, float]:
        previous = await self._read_axis_positions()
        stationary_intervals = 0
        while stationary_intervals < self.homing_stationary_intervals:
            await asyncio.sleep(self.homing_sample_interval)
            positions = await self._read_axis_positions()
            stationary_intervals = (
                0 if self._axes_moved(previous, positions) else stationary_intervals + 1
            )
            previous = positions

        return previous

    @sk.command_handler
    async def mount_park(self, cmd: MoveToPark):
        await self.require_connected()

        await asyncio.gather(
            self.mount_enable_axis(EnableAxis(axis=MountAxis.AZIMUTH)),
            self.mount_enable_axis(EnableAxis(axis=MountAxis.ALTITUDE)),
        )

        logger.debug("parking mount")
        await self.client.request("/mount/park")
        await self._wait_for_mount()
        logger.debug("parked mount")

    @sk.command_handler
    async def mount_set_park_position(self, cmd: SetParkPosition):
        await self.require_connected()
        logger.debug("setting park position")
        await self.client.request("/mount/set_park_here")
        logger.debug("set park position")

    @sk.command_handler
    async def mount_follow_target(self, cmd: FollowTarget):
        await self.require_connected()
        await asyncio.gather(
            self.mount_enable_axis(EnableAxis(axis=MountAxis.AZIMUTH)),
            self.mount_enable_axis(EnableAxis(axis=MountAxis.ALTITUDE)),
        )

        target = await cmd.target.adapt(
            ICRSTarget,
            AltAzTarget,
            (FrameTarget, ReferenceFrame.ICRF),
            (FrameTarget, ReferenceFrame.ALTAZ),
            TLETarget,
            (RateTarget, ReferenceFrame.ICRF),
            (EphemerisTarget, ReferenceFrame.ICRF),
            observer=self._geodetic,
        )

        self._sidereal = False

        match target:
            case ICRSTarget():
                logger.debug("executing RADec follow")

                await self.client.request(
                    "/mount/goto_ra_dec_j2000",
                    params={
                        "ra_hours": target.coords.ra / 15.0,
                        "dec_degs": target.coords.dec,
                    },
                )

                await self._wait_for_mount(tracking=True)
                self._sidereal = True
                self.fast_loop.start()

                logger.debug("following RADec target")

            case AltAzTarget():
                logger.debug("executing AltAz follow")

                await self.client.request(
                    "/mount/goto_alt_az",
                    params={
                        "alt_degs": target.coords.alt,
                        "az_degs": target.coords.az,
                    },
                )

                await self._wait_for_mount(tracking=False)
                self.fast_loop.start()

                logger.debug("following AltAz target")

            case TLETarget():
                logger.debug("executing TLE follow")

                await self.client.request(
                    "/mount/follow_tle",
                    params={
                        "line1": target.tle.line0,
                        "line2": target.tle.line1,
                        "line3": target.tle.line2,
                    },
                )

                await self._wait_for_mount(tracking=True)
                self.fast_loop.start()

                logger.debug("following TLE target")

            case RateTarget():
                logger.debug("executing Rate follow")

                # Slew to initial position
                await self.client.request(
                    "/mount/goto_ra_dec_j2000",
                    params={
                        "ra_hours": target.initial_coords.ra / 15.0,
                        "dec_degs": target.initial_coords.dec,
                    },
                )

                await self._wait_for_mount(tracking=True)

                # Apply offset rates (degrees/sec -> arcsec/sec)
                await self.client.request(
                    "/mount/offset",
                    params={
                        "ra_set_rate_arcsec_per_sec": target.rates.ra * 3600,
                        "dec_set_rate_arcsec_per_sec": target.rates.dec * 3600,
                    },
                )
                self.fast_loop.start()

                logger.debug("following Rate target")

            case EphemerisTarget():
                logger.debug("executing Ephemeris follow")

                await self.client.request("/mount/radecpath/new")
                for i in range(len(target.jds)):
                    await self.client.request(
                        "/mount/radecpath/add_point",
                        params={
                            "jd": target.jds[i],
                            "ra_j2000_hours": target.points[i].ra / 15.0,
                            "dec_j2000_degs": target.points[i].dec,
                        },
                    )
                await self.client.request("/mount/radecpath/apply")

                await self._wait_for_mount(tracking=True)
                self.fast_loop.start()

                logger.debug("following Ephemeris target")

            case FrameTarget():
                match target.frame:
                    case ReferenceFrame.ALTAZ:
                        await self.fast_loop.stop()
                        logger.debug("disabling tracking")
                        await self.client.request("/mount/tracking_off")
                        await self._wait_for_mount(tracking=False, await_onset=False)
                        logger.debug("disabled tracking")
                    case ReferenceFrame.ICRF:
                        logger.debug("enabling sidereal tracking")
                        await self.client.request("/mount/tracking_on")
                        await self._wait_for_mount(tracking=True, await_onset=False)
                        self._sidereal = True
                        self.fast_loop.start()
                        logger.debug("enabled sidereal tracking")

            case _:
                track_type = type(cmd.target).__name__
                raise NotImplementedError(f"{track_type} tracking via PWI4 is not supported")

        try:
            st = await self.client.status()
            await self._publish_mount_status(st)
        except Exception as e:
            logger.warning(f"Immediate mount status publish failed: {e}")

    @sk.command_handler
    async def mount_offset(self, cmd: ApplyOffset):
        await self.require_connected()
        logger.debug("applying offset")

        if isinstance(cmd.offset, RADecArcseconds):
            await self.client.request(
                "/mount/offset",
                params={
                    "ra_add_arcsec": cmd.offset.right_ascension_arcseconds,
                    "dec_add_arcsec": cmd.offset.declination_arcseconds,
                },
            )
        elif isinstance(cmd.offset, AltAzArcseconds):
            await self.client.request(
                "/mount/offset",
                params={
                    "axis0_add_arcsec": cmd.offset.azimuth_arcseconds,
                    "axis1_add_arcsec": cmd.offset.altitude_arcseconds,
                },
            )

        logger.debug("applied offset")

    @sk.command_handler
    async def mount_set_wrap_range_min(self, cmd: SetAzimuthWrapRangeMin):
        await self.require_connected()
        logger.debug("setting azimuth wrap range min")
        await self.client.request("/mount/set_axis0_wrap_range_min", params={"degs": cmd.min})
        await sk.device().publish(AzimuthWrapRange(min=cmd.min, max=cmd.min + 360))
        logger.debug("set azimuth wrap range min")

    @sk.command_handler
    async def model_add_point(self, cmd: ModelAddPoint):
        await self.require_connected()
        logger.debug("adding model point")
        if cmd.reference_frame != ReferenceFrame.ICRF:
            raise ValueError("Mount model points must be ICRF")
        await self.client.request(
            "/mount/model/add_point",
            params={
                "ra_j2000_hours": cmd.right_ascension_hours,
                "dec_j2000_degs": cmd.declination_degrees,
            },
        )
        logger.debug("added model point")

    @sk.command_handler
    async def model_delete_point(self, cmd: ModelDeletePoint):
        await self.require_connected()
        logger.debug("deleting model point")
        await self.client.request(
            "/mount/model/delete_point",
            params={"index": ",".join(str(i) for i in cmd.indexes)},
        )
        logger.debug("deleted model point")

    @sk.command_handler
    async def model_enable_point(self, cmd: ModelEnablePoint):
        await self.require_connected()
        logger.debug("enabling model point")
        await self.client.request(
            "/mount/model/enable_point",
            params={"index": ",".join(str(i) for i in cmd.indexes)},
        )
        logger.debug("enabled model point")

    @sk.command_handler
    async def model_disable_point(self, cmd: ModelDisablePoint):
        await self.require_connected()
        logger.debug("disabling model point")
        await self.client.request(
            "/mount/model/disable_point",
            params={"index": ",".join(str(i) for i in cmd.indexes)},
        )
        logger.debug("disabled model point")

    @sk.command_handler
    async def model_clear_points(self, cmd: ModelClearPoints):
        await self.require_connected()
        logger.debug("clearing model points")
        await self.client.request("/mount/model/clear_points")
        logger.debug("cleared model points")

    @sk.command_handler
    async def model_save(self, cmd: ModelSave):
        await self.require_connected()
        logger.debug("saving model")
        await self.client.request("/mount/model/save", params={"filename": cmd.filename})
        logger.debug("saved model")

    @sk.command_handler
    async def model_load(self, cmd: ModelLoad):
        await self.require_connected()
        logger.debug("loading model")
        await self.client.request("/mount/model/load", params={"filename": cmd.filename})
        logger.debug("loaded model")

    async def _wait_for_mount(
        self,
        *,
        slewing: bool = False,
        tracking: bool = False,
        await_onset: bool = True,
    ):
        """Poll /status until mount.is_slewing and mount.is_tracking both match.

        When `await_onset` (the default, for commands that slew), first wait
        briefly for the mount to *start* slewing. Without this, a command whose
        target flags already equal the current flags (e.g. re-following while
        already tracking) would match the stale pre-command state and return
        before motion begins. If no slew is observed within the onset timeout,
        the command was a positional no-op, and we fall through to the settle check.

        Non-slewing commands (stop, enable/disable tracking) must pass
        `await_onset=False`: they never raise is_slewing, so onset would
        otherwise burn the full timeout on every call.

        The settle wait is bounded by config.timeout; both phases poll every 0.1 s.
        """

        if await_onset:
            try:
                async with asyncio.timeout(self.slew_onset_timeout):
                    while True:
                        st = await self.client.status()
                        if self.client.get_bool(st, "mount.is_slewing"):
                            break
                        await asyncio.sleep(0.1)
            except TimeoutError:
                # No slew observed -> positional no-op. Fall through to the
                # settle check, which returns at once if already on target or
                # still waits out any flag change (e.g. tracking engaging).
                pass

        async with asyncio.timeout(self.config.timeout):
            while True:
                st = await self.client.status()
                is_slewing = self.client.get_bool(st, "mount.is_slewing")
                is_tracking = self.client.get_bool(st, "mount.is_tracking")
                if is_slewing == slewing and is_tracking == tracking:
                    break
                await asyncio.sleep(0.1)

    async def _publish_mount_status(self, st: dict[str, str]):
        connected = self.client.get_bool(st, "mount.is_connected")
        self.device_connected = connected

        device = sk.device()
        await device.publish(Connected(is_connected=connected))

        if not connected:
            return

        await device.publish(Slewing(is_slewing=self.client.get_bool(st, "mount.is_slewing")))
        await device.publish(Tracking(is_tracking=self.client.get_bool(st, "mount.is_tracking")))

        ra_hours = self.client.get_float(st, "mount.ra_j2000_hours")
        dec_degs = self.client.get_float(st, "mount.dec_j2000_degs")
        alt_degs = self.client.get_float(st, "mount.altitude_degs")
        az_degs = self.client.get_float(st, "mount.azimuth_degs")

        await device.publish(
            RADecPointing(
                right_ascension_hours=ra_hours,
                declination_degrees=dec_degs,
                reference_frame=ReferenceFrame.ICRF,
            )
        )
        await device.publish(
            AltAzPointing(
                altitude_degrees=alt_degs,
                azimuth_degrees=az_degs,
            )
        )

        # Axis rates + RA/Dec rate conversion
        az_rate = self.client.get_float(st, "mount.axis0.measured_velocity_degs_per_sec")
        alt_rate = self.client.get_float(st, "mount.axis1.measured_velocity_degs_per_sec")

        if self._location is not None:
            ra_rate, dec_rate = altaz_rates_to_radec_rates(
                alt_degs, az_degs, alt_rate, az_rate, self._location, Time.now()
            )
            if self._sidereal:
                ra_rate = dec_rate = 0.0

            await device.publish(
                AxisRates(
                    azimuth=AxisRate(
                        velocity=az_rate,
                        max_velocity=self.client.get_float(
                            st, "mount.axis0.max_velocity_degs_per_sec"
                        ),
                        max_acceleration=self.client.get_float(
                            st, "mount.axis0.acceleration_degs_per_sec_sqr"
                        ),
                        mechanical_position=self.client.get_float(st, "mount.axis0.position_degs"),
                        min_mechanical_position=self.client.get_float(
                            st, "mount.axis0.min_mech_position_degs"
                        ),
                        max_mechanical_position=self.client.get_float(
                            st, "mount.axis0.max_mech_position_degs"
                        ),
                        axis=MountAxis.AZIMUTH,
                    ),
                    altitude=AxisRate(
                        velocity=alt_rate,
                        max_velocity=self.client.get_float(
                            st, "mount.axis1.max_velocity_degs_per_sec"
                        ),
                        max_acceleration=self.client.get_float(
                            st, "mount.axis1.acceleration_degs_per_sec_sqr"
                        ),
                        mechanical_position=self.client.get_float(st, "mount.axis1.position_degs"),
                        min_mechanical_position=self.client.get_float(
                            st, "mount.axis1.min_mech_position_degs"
                        ),
                        max_mechanical_position=self.client.get_float(
                            st, "mount.axis1.max_mech_position_degs"
                        ),
                        axis=MountAxis.ALTITUDE,
                    ),
                    right_ascension=AxisRate(
                        velocity=ra_rate,
                        axis=MountAxis.RIGHT_ASCENSION,
                    ),
                    declination=AxisRate(
                        velocity=dec_rate,
                        axis=MountAxis.DECLINATION,
                    ),
                )
            )

        await device.publish(
            MountTargetDistance(
                axis=[
                    AxisTargetDistance(
                        distance_arcseconds=self.client.get_float(
                            st, "mount.axis0.dist_to_target_arcsec"
                        ),
                        rms_error_arcseconds=self.client.get_float(
                            st, "mount.axis0.rms_error_arcsec"
                        ),
                        axis=MountAxis.AZIMUTH,
                    ),
                    AxisTargetDistance(
                        distance_arcseconds=self.client.get_float(
                            st, "mount.axis1.dist_to_target_arcsec"
                        ),
                        rms_error_arcseconds=self.client.get_float(
                            st, "mount.axis1.rms_error_arcsec"
                        ),
                        axis=MountAxis.ALTITUDE,
                    ),
                ]
            )
        )

        await device.publish(
            MountAxisEnabled(
                axis=[
                    AxisEnabled(
                        axis=MountAxis.AZIMUTH,
                        enabled=self.client.get_bool(st, "mount.axis0.is_enabled"),
                    ),
                    AxisEnabled(
                        axis=MountAxis.ALTITUDE,
                        enabled=self.client.get_bool(st, "mount.axis1.is_enabled"),
                    ),
                ]
            )
        )

        if self._geodetic is not None:
            await device.publish(
                SitePosition(
                    latitude_degrees=self._geodetic.lat,
                    longitude_degrees=self._geodetic.lon,
                    altitude_km=self._geodetic.elev,
                )
            )

    async def status_publish(self):
        st = await self.client.status()

        # The fast loop publishes the full status while it runs, so defer to it and
        # report connectivity only.
        if self.fast_loop.active:
            self.device_connected = self.client.get_bool(st, "mount.is_connected")
            await sk.device().publish(Connected(is_connected=self.device_connected))
        else:
            await self._publish_mount_status(st)

    async def status_publish_fast(self):
        st = await self.client.status()
        await self._publish_mount_status(st)

    async def init_ot(self):
        """Set heater power levels and turn on fans."""

        for role, power in self.config.heaters.items():
            await self.client.request("/heaters/set", params={"role": role, "power": int(power)})
            logger.debug(f"set {role} heater power to {power:.0f}%")

        if self.config.fans:
            roles = ",".join(self.config.fans)
            await self.client.request("/fans/on", params={"roles": roles})
            logger.debug(f"turned on fans: {roles}")

    async def deinit_ot(self):
        """Turn off heaters and fans."""

        for role in self.config.heaters:
            await self.client.request("/heaters/set", params={"role": role, "power": 0})
            logger.debug(f"set {role} heater power to 0%")

        if self.config.fans:
            roles = ",".join(self.config.fans)
            await self.client.request("/fans/off", params={"roles": roles})
            logger.debug(f"turned off fans: {roles}")


class PWI4MountConfig(PWI4DeviceConfig[PWI4Mount]):
    """PWI4 Mount configuration."""

    device_type: Literal["mount"] = "mount"
    homing: Literal["flags", "motion", "disabled"] = "flags"
    wrap_autocenter: bool = False
    wrap_interval: float = 60.0
    wrap_deadband_deg: float = 10.0
    fans: list[str] = []
    heaters: dict[str, float] = {}
    status_frequency_slow: float = 1.0
    status_frequency_fast: float = 0.1

    @override
    def create_device(self, client: PWI4Client):
        return PWI4Mount(config=self, client=client)


class PWI4MountState(PWI4DeviceState):
    """PWI4 Mount state."""

    device_type: Literal["mount"] = "mount"
