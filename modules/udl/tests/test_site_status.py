# SPDX-License-Identifier: Apache-2.0
"""SiteStatus posting: config, the serialized POST, controller readiness, and its task lifetime."""

from __future__ import annotations

import asyncio
import base64
import json
import math
from dataclasses import dataclass, field
from datetime import datetime

import pytest
import pytest_asyncio
from pydantic import ValidationError

from sensorkit.backend.lease import Lease
from sensorkit.common.keyword import KeywordDict
from sensorkit.core.controller import (
    ControllerEnableState,
    ControllerOperatingState,
    ControllerState,
    InternalControllerState,
    TaskExecutionState,
)
from sensorkit.core.impl.entity import EntityImpl
from sensorkit.udl.models import (
    PublishConfig,
    SiteStatusPublishConfig,
    UDLAPIConfig,
    UDLConfig,
)
from sensorkit.udl.program import UDLProgram

OPERATE = InternalControllerState.OPERATE
STANDBY = InternalControllerState.STANDBY
SHUTDOWN = InternalControllerState.SHUTDOWN
ALL_FMC = {"operate": "FMC", "standby": "FMC", "shutdown": "FMC"}
SITE_STATUS = "/udl/sitestatus"

# The SDK imports each resource module on first use, which stalls the loop on a cold bytecode cache.
FIRST_REQUEST_TIMEOUT = 30.0


@dataclass
class Received:
    method: str
    path: str
    headers: dict[str, str]
    body: bytes


@dataclass
class LocalUDL:
    """A local UDL-compliant HTTP endpoint that records every request.

    SiteStatus POSTs wait on `gate` and answer with the next `site_status_codes` entry (201 once
    the list is empty). Every other request is answered with an empty JSON list.
    """

    url: str = ""
    requests: list[Received] = field(default_factory=list)
    site_status_codes: list[int] = field(default_factory=list)
    gate: asyncio.Event = field(default_factory=asyncio.Event)

    def site_statuses(self) -> list[dict]:
        return [json.loads(r.body) for r in self.requests if r.path == SITE_STATUS]

    async def serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode()
                request_line, *lines = head.strip().split("\r\n")
                method, target, _ = request_line.split(" ")
                headers = {
                    name.strip().lower(): value.strip()
                    for name, value in (line.split(":", 1) for line in lines)
                }
                body = await reader.readexactly(int(headers.get("content-length", 0)))
                path = target.split("?", 1)[0]
                self.requests.append(Received(method, path, headers, body))

                status, payload = 200, b"[]"
                if path == SITE_STATUS:
                    await self.gate.wait()
                    status = self.site_status_codes.pop(0) if self.site_status_codes else 201
                    payload = b""

                writer.write(
                    f"HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n\r\n".encode()
                    + payload
                )
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


@pytest_asyncio.fixture
async def udl():
    endpoint = LocalUDL()
    endpoint.gate.set()
    server = await asyncio.start_server(endpoint.serve, "127.0.0.1", 0)
    endpoint.url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

    async with server:
        yield endpoint

        # Closing waits for open connections, so release any held POST.
        endpoint.gate.set()


@pytest_asyncio.fixture
async def controller(kit, service_context):
    """A controller entity holding its own lease, so a test can release it."""
    endpoint = await service_context.register_impl(
        EntityImpl.for_service_context(service_context, "controller1"), acquire_lease=False
    )

    async with await Lease.acquire(
        kit.backend.key_value(endpoint.entity), "EntityLease", 60, None
    ) as lease:
        yield endpoint, lease


async def report(
    endpoint: EntityImpl,
    current: InternalControllerState,
    *,
    enabled: bool = True,
    target: InternalControllerState | None = None,
):
    """Publish a ControllerState snapshot for the controller entity."""
    await endpoint.kv_put_model(
        ControllerState(
            enable_state=ControllerEnableState(enabled=enabled),
            operating_state=ControllerOperatingState(
                current=current, target=target, context=KeywordDict()
            ),
            execution_state=TaskExecutionState(execution=None),
        )
    )


def site_status_config(**overrides) -> SiteStatusPublishConfig:
    return SiteStatusPublishConfig(
        **{
            "id_site": "SITE-01",
            "interval": 3600.0,
            "classification_marking": "U",
            "data_mode": "TEST",
            **overrides,
        }
    )


@pytest_asyncio.fixture
async def configure(program_impl, udl, tmp_path):
    """Store a UDLConfig where program_init() reads it, with basic-auth credentials."""
    env_file = tmp_path / ".env"
    env_file.write_text("UDL_USERNAME=user\nUDL_PASSWORD=secret\n")

    async def store(site_status: SiteStatusPublishConfig | None = None):
        await program_impl.kv_put_model(
            UDLConfig(
                controller="controller1",
                api=UDLAPIConfig(
                    base_url=udl.url,
                    id_sensor="SENSOR-01",
                    source="TEST_SOURCE",
                    env_file=str(env_file),
                ),
                publish=PublishConfig(site_status=site_status),
            )
        )

    return store


@pytest_asyncio.fixture
async def attach():
    """Run program_init(), and program_deinit() at teardown unless the test already did."""
    programs: list[UDLProgram] = []

    async def start() -> UDLProgram:
        program = UDLProgram()
        programs.append(program)
        await program.program_init()
        return program

    yield start

    for program in programs:
        if program.client and not program.client.is_closed():
            await program.program_deinit()


async def first_site_status(configure, attach, udl, until, **overrides) -> dict:
    await configure(site_status_config(**overrides))
    await attach()
    await until(lambda: udl.site_statuses(), timeout=FIRST_REQUEST_TIMEOUT)
    return udl.site_statuses()[0]


class TestConfig:
    def test_disabled_by_default(self):
        assert PublishConfig().site_status is None

    @pytest.mark.parametrize("interval", [0.0, -1.0, math.inf, math.nan])
    def test_interval_must_be_positive_and_finite(self, interval):
        with pytest.raises(ValidationError):
            site_status_config(interval=interval)

    def test_data_mode_must_be_an_sdk_value(self):
        with pytest.raises(ValidationError):
            site_status_config(data_mode="LIVE")

    @pytest.mark.parametrize("missing", ["id_site", "classification_marking", "data_mode"])
    def test_required_fields(self, missing):
        fields = {"id_site": "SITE-01", "classification_marking": "U", "data_mode": "TEST"}
        del fields[missing]

        with pytest.raises(ValidationError):
            SiteStatusPublishConfig(**fields)

    def test_inst_status_defaults(self):
        assert site_status_config().state_mapping == {
            "operate": "FMC",
            "standby": "FMC",
            "shutdown": "NMC",
        }

    def test_inst_status_override_is_per_key(self):
        config = site_status_config(state_mapping={"shutdown": "FMC"})

        assert config.state_mapping == {
            "operate": "FMC",
            "standby": "FMC",
            "shutdown": "FMC",
        }

    @pytest.mark.parametrize("mapping", [{"error": "FMC"}, {"unknown": "FMC"}, {"standby": "OK"}])
    def test_inst_status_accepts_only_achieved_states_and_udl_codes(self, mapping):
        with pytest.raises(ValidationError):
            site_status_config(state_mapping=mapping)


class TestPayload:
    @pytest.mark.asyncio
    async def test_post_carries_site_provenance_and_readiness(
        self, controller, configure, attach, udl, until
    ):
        await report(controller[0], OPERATE)

        body = await first_site_status(configure, attach, udl, until)

        assert {k: v for k, v in body.items() if k != "reportTime"} == {
            "idSite": "SITE-01",
            "source": "TEST_SOURCE",
            "classificationMarking": "U",
            "dataMode": "TEST",
            "opsCapability": "Fully Operational",
            "instStatus": "FMC",
        }
        assert datetime.strptime(body["reportTime"], "%Y-%m-%dT%H:%M:%S.%fZ")

    @pytest.mark.asyncio
    async def test_post_uses_primary_endpoint_credentials(
        self, controller, configure, attach, udl, until
    ):
        await report(controller[0], OPERATE)
        await first_site_status(configure, attach, udl, until)

        (post,) = [r for r in udl.requests if r.path == SITE_STATUS]
        assert post.method == "POST"
        credentials = base64.b64encode(b"user:secret").decode()
        assert post.headers["authorization"] == f"Basic {credentials}"


class TestReadiness:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("current", "expected"),
        [
            (OPERATE, ("Fully Operational", "FMC")),
            (STANDBY, ("Fully Operational", "FMC")),
            (SHUTDOWN, ("Not Operational", "NMC")),
        ],
    )
    async def test_default_map(self, controller, configure, attach, udl, until, current, expected):
        await report(controller[0], current)

        body = await first_site_status(configure, attach, udl, until)

        assert (body["opsCapability"], body["instStatus"]) == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("current", "expected"),
        [
            (OPERATE, ("Fully Operational", "FMC")),
            (STANDBY, ("Partially Operational", "PMC")),
            (SHUTDOWN, ("Fully Operational", "FMC")),
        ],
    )
    async def test_configured_map_overrides_per_state(
        self, controller, configure, attach, udl, until, current, expected
    ):
        await report(controller[0], current)

        body = await first_site_status(
            configure,
            attach,
            udl,
            until,
            state_mapping={"standby": "PMC", "shutdown": "FMC"},
        )

        assert (body["opsCapability"], body["instStatus"]) == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("current", "enabled", "target", "expected"),
        [
            (OPERATE, False, None, ("Not Operational", "NMC")),
            (SHUTDOWN, False, None, ("Not Operational", "NMC")),
            (InternalControllerState.ERROR, True, None, ("Not Operational", "NMC")),
            (InternalControllerState.UNKNOWN, True, None, ("Unknown", "UNK")),
            (InternalControllerState.TRANSITION, True, SHUTDOWN, ("Unknown", "UNK")),
        ],
    )
    async def test_live_faults_and_transitions_outrank_map(
        self, controller, configure, attach, udl, until, current, enabled, target, expected
    ):
        await report(controller[0], current, enabled=enabled, target=target)

        body = await first_site_status(configure, attach, udl, until, state_mapping=ALL_FMC)

        assert (body["opsCapability"], body["instStatus"]) == expected

    @pytest.mark.asyncio
    async def test_missing_state_is_unknown(self, controller, configure, attach, udl, until):
        body = await first_site_status(configure, attach, udl, until, state_mapping=ALL_FMC)

        assert body["instStatus"] == "UNK"

    @pytest.mark.asyncio
    async def test_released_lease_overrides_operate_snapshot(
        self, controller, configure, attach, udl, until
    ):
        endpoint, lease = controller
        await report(endpoint, OPERATE)
        await lease.expire()

        body = await first_site_status(configure, attach, udl, until, state_mapping=ALL_FMC)

        assert body["instStatus"] == "NMC"


class TestCadence:
    @pytest.mark.asyncio
    async def test_failed_post_is_not_retried_and_sends_do_not_overlap(
        self, controller, configure, attach, udl, until
    ):
        endpoint, _ = controller
        await report(endpoint, OPERATE)
        udl.gate.clear()
        udl.site_status_codes = [500]
        await configure(site_status_config(interval=0.05))
        await attach()

        await until(lambda: udl.site_statuses(), timeout=FIRST_REQUEST_TIMEOUT)
        await report(endpoint, OPERATE, enabled=False)
        await asyncio.sleep(0.3)
        assert len(udl.site_statuses()) == 1

        udl.gate.set()
        await until(lambda: len(udl.site_statuses()) >= 2)

        first, *later = udl.site_statuses()
        assert first["instStatus"] == "FMC"
        assert {body["instStatus"] for body in later} == {"NMC"}
        assert later[0]["reportTime"] > first["reportTime"]


class TestLifetime:
    @pytest.mark.asyncio
    async def test_not_started_without_config(self, controller, configure, attach, udl, until):
        await report(controller[0], OPERATE)
        await configure()
        await attach()

        await until(
            lambda: any(r.path == "/udl/collectrequest" for r in udl.requests),
            timeout=FIRST_REQUEST_TIMEOUT,
        )
        assert udl.site_statuses() == []

    @pytest.mark.asyncio
    async def test_detach_cancels_in_flight_post_before_closing_client(
        self, controller, configure, attach, udl, until
    ):
        await report(controller[0], OPERATE)
        udl.gate.clear()
        await configure(site_status_config(interval=0.05))
        program = await attach()
        await until(lambda: udl.site_statuses(), timeout=FIRST_REQUEST_TIMEOUT)

        async with asyncio.timeout(2.0):
            await program.program_deinit()

        assert program._site_status.cancelled()
        assert program.client.is_closed()
