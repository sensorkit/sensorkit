# SPDX-License-Identifier: Apache-2.0
import asyncclick as click


@click.group("reference-data")
def reference_data_group():
    """Manage the reference data SensorKit uses."""


@reference_data_group.command("update")
def update_reference_data():
    """Refresh SatKit's ephemeris, Earth orientation, and space weather data."""
    import satkit

    try:
        click.echo(f"Updating SatKit data in {satkit.utils.datadir()}")
        satkit.utils.update_datafiles()
    except RuntimeError as exc:
        raise click.ClickException(str(exc)) from exc
