# SPDX-License-Identifier: Apache-2.0
import pytest

from sensorkit.pwi4.mount import PWI4Mount, PWI4MountConfig, PWI4MountState
from sensorkit.std import (
    Connect,
    Connected,
    DisableAxis,
    Disconnect,
    EnableAxis,
    Home,
    Init,
    MountAxis,
    MoveToPark,
    Stop,
)

from .fakes import FakePWI4Client


def axes(axis0: float, axis1: float) -> dict[str, str]:
    return {"mount.axis0.position_degs": str(axis0), "mount.axis1.position_degs": str(axis1)}


class HomingPWI4Client(FakePWI4Client):
    """Apply one scripted status update per read after a home request.

    Each status field keeps its last value after the script runs out.
    """

    def __init__(self, *homing: dict[str, str]):
        super().__init__(
            status_overrides={
                "mount.is_tracking": "false",
                "mount.axis0.is_position_initialized": "false",
                "mount.axis1.is_position_initialized": "false",
            }
        )
        self.homing = list(homing)

    async def status(self):
        if self.find_requests("/mount/find_home") and self.homing:
            self.set_status(**self.homing.pop(0))

        return await super().status()


@pytest.fixture
def homing_mount(mount):
    """A mount with a short interval between homing samples."""
    mount.homing_sample_interval = 0.01
    return mount


class TestMountConnect:
    @pytest.mark.asyncio
    async def test_connect(self, client, mount, recorder):
        mount.device_connected = None
        published = await recorder()

        await mount.mount_connect(Connect())

        reqs = client.find_requests("/mount/connect")
        assert len(reqs) == 1
        assert mount.device_connected is True
        assert (await published.wait_for(Connected)).is_connected is True

    @pytest.mark.asyncio
    async def test_disconnect(self, client, mount, recorder):
        client.set_status(**{"mount.is_connected": "false"})
        published = await recorder()

        await mount.mount_disconnect(Disconnect())

        reqs = client.find_requests("/mount/disconnect")
        assert len(reqs) == 1
        assert mount.device_connected is False
        assert (await published.wait_for(Connected)).is_connected is False


class TestMountHome:
    @pytest.mark.asyncio
    async def test_home_skips_when_initialized(self, client, mount):
        await mount.mount_home(Home())

        reqs = client.find_requests("/mount/find_home")
        assert len(reqs) == 0

    @pytest.mark.asyncio
    async def test_home_waits_for_both_axis_flags_and_stationary_axes(self, homing_mount):
        client = HomingPWI4Client(
            {"mount.axis0.is_position_initialized": "true"},
            {"mount.axis1.is_position_initialized": "true"} | axes(181.0, 60.0),
            axes(182.0, 60.0),
            axes(183.0, 60.0),
        )
        homing_mount.client = client

        await homing_mount.mount_home(Home())

        assert len(client.find_requests("/mount/find_home")) == 1
        assert not client.homing

    @pytest.mark.asyncio
    async def test_home_stops_mount_without_both_axis_flags(self, homing_mount):
        client = HomingPWI4Client({"mount.axis0.is_position_initialized": "true"})
        homing_mount.client = client
        homing_mount.config.timeout = 0.2

        with pytest.raises(TimeoutError):
            await homing_mount.mount_home(Home())

        assert len(client.find_requests("/mount/find_home")) == 1
        assert client.last_request()[0] == "/mount/stop"

    @pytest.mark.asyncio
    async def test_init_enables_both_axes_with_homing_disabled(self, client, mount):
        client.set_status(
            **{
                "mount.axis0.is_position_initialized": "false",
                "mount.axis1.is_position_initialized": "false",
            }
        )
        mount.device_connected = False
        mount.config.homing = "disabled"

        await mount.mount_init(Init())

        assert len(client.find_requests("/mount/connect")) == 1
        assert sorted(params["axis"] for _, params in client.find_requests("/mount/enable")) == [
            0,
            1,
        ]
        assert not client.find_requests("/mount/find_home")


class TestMountStop:
    @pytest.mark.asyncio
    async def test_stop(self, client, mount):
        client.set_status(**{"mount.is_slewing": "false", "mount.is_tracking": "false"})
        await mount.mount_stop(Stop())

        reqs = client.find_requests("/mount/stop")
        assert len(reqs) == 1


class TestMountPark:
    @pytest.mark.asyncio
    async def test_park_default(self, client, mount):
        # mount_park polls until not slewing and not tracking; reflect the parked end-state.
        client.set_status(**{"mount.is_tracking": "false"})
        await mount.mount_park(MoveToPark())

        reqs = client.find_requests("/mount/park")
        assert len(reqs) == 1

    @pytest.mark.asyncio
    async def test_park_waits_for_stop(self, client, mount):
        """Park should poll until mount is not slewing and not tracking."""
        client.set_status(**{"mount.is_slewing": "false", "mount.is_tracking": "false"})
        await mount.mount_park(MoveToPark())

        reqs = client.find_requests("/mount/park")
        assert len(reqs) == 1


class TestMountEnableDisableAxis:
    @pytest.mark.asyncio
    async def test_enable_azimuth(self, client, mount):
        await mount.mount_enable_axis(EnableAxis(axis=MountAxis.AZIMUTH))

        reqs = client.find_requests("/mount/enable")
        assert len(reqs) == 1
        assert reqs[0][1] == {"axis": 0}

    @pytest.mark.asyncio
    async def test_enable_altitude(self, client, mount):
        await mount.mount_enable_axis(EnableAxis(axis=MountAxis.ALTITUDE))

        reqs = client.find_requests("/mount/enable")
        assert len(reqs) == 1
        assert reqs[0][1] == {"axis": 1}

    @pytest.mark.asyncio
    async def test_disable_azimuth(self, client, mount):
        await mount.mount_disable_axis(DisableAxis(axis=MountAxis.AZIMUTH))

        reqs = client.find_requests("/mount/disable")
        assert len(reqs) == 1
        assert reqs[0][1] == {"axis": 0}


class TestMountInitOT:
    @pytest.mark.asyncio
    async def test_init_ot_with_heaters(self, client):
        config = PWI4MountConfig(
            device_type="mount",
            heaters={"m1": 50, "m2": 30},
        )
        m = PWI4Mount(config=config, client=client)
        m.state = PWI4MountState()
        m.device_connected = True

        await m.init_ot()

        reqs = client.find_requests("/heaters/set")
        assert len(reqs) == 2

    @pytest.mark.asyncio
    async def test_init_ot_with_fans(self, client):
        config = PWI4MountConfig(
            device_type="mount",
            fans=["m1", "m2"],
        )
        m = PWI4Mount(config=config, client=client)
        m.state = PWI4MountState()
        m.device_connected = True

        await m.init_ot()

        reqs = client.find_requests("/fans/on")
        assert len(reqs) == 1
        assert reqs[0][1] == {"roles": "m1,m2"}

    @pytest.mark.asyncio
    async def test_init_ot_empty(self, client, mount):
        await mount.init_ot()

        reqs_h = client.find_requests("/heaters/set")
        reqs_f = client.find_requests("/fans/on")
        assert len(reqs_h) == 0
        assert len(reqs_f) == 0

    @pytest.mark.asyncio
    async def test_deinit_ot_with_heaters(self, client):
        config = PWI4MountConfig(
            device_type="mount",
            heaters={"m1": 50, "m2": 30},
        )
        m = PWI4Mount(config=config, client=client)
        m.state = PWI4MountState()
        m.device_connected = True

        await m.deinit_ot()

        reqs = client.find_requests("/heaters/set")
        assert len(reqs) == 2
        # All heaters set to 0
        assert all(r[1]["power"] == 0 for r in reqs)

    @pytest.mark.asyncio
    async def test_deinit_ot_with_fans(self, client):
        config = PWI4MountConfig(
            device_type="mount",
            fans=["m1", "m2"],
        )
        m = PWI4Mount(config=config, client=client)
        m.state = PWI4MountState()
        m.device_connected = True

        await m.deinit_ot()

        reqs = client.find_requests("/fans/off")
        assert len(reqs) == 1
        assert reqs[0][1] == {"roles": "m1,m2"}
