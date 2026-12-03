# SPDX-License-Identifier: Apache-2.0
from typing import cast

import asyncclick as click

from sensorkit.cli.agent import agent_group
from sensorkit.cli.config import config_group
from sensorkit.cli.controller import controller_group
from sensorkit.cli.device import device_group
from sensorkit.cli.go import go_command
from sensorkit.cli.kv import kv_group
from sensorkit.cli.refdata import reference_data_group
from sensorkit.cli.service import service_group


class SensorKitCLI(click.Group):
    """Resolve aliases for SensorKit commands."""

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        if cmd_name == "refdata":
            cmd_name = "reference-data"
        return super().get_command(ctx, cmd_name)


@click.group(cls=SensorKitCLI)
async def cli():
    # Load .env before any command resolves config/backend/imports from the
    # environment (notably with_kit's connect()), so process env > .env > defaults.
    from dotenv import find_dotenv, load_dotenv

    load_dotenv(find_dotenv(usecwd=True))


cli.add_command(cast(click.Command, config_group))
cli.add_command(cast(click.Command, kv_group))
cli.add_command(cast(click.Command, service_group))
cli.add_command(cast(click.Command, go_command))
cli.add_command(cast(click.Command, controller_group))
cli.add_command(cast(click.Command, device_group))
cli.add_command(cast(click.Command, agent_group))
cli.add_command(cast(click.Command, reference_data_group))


def root():
    cli(_anyio_backend="asyncio")


if __name__ == "__main__":
    root()
