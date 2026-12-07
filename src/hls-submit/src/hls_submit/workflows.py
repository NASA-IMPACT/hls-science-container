"""Submit full HLS workflow jobs (Sentinel-2, Landsat AC) in debug mode."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import click

from .common import JobSpec, SubmitOptions, job_name, submit_jobs, submit_options

DEFAULT_S30_INPUT_PREFIX = "datasets/belmanip2/inputs/S30/"
LASRC_VERSIONS = ("c", "rust")


def build_jobs(
    options: SubmitOptions, workflow: str, granule_var: str, lasrc_version: str
) -> list[JobSpec]:
    """One `hls-workflows <workflow>` job per granule."""
    base = {
        **options.base_environment(DEFAULT_S30_INPUT_PREFIX),
        "LASRC_AUX_DIR": "/var/lasrc_aux",
        "LASRC_VERSION": lasrc_version,
    }
    return [
        JobSpec(
            name=job_name(workflow, *options.experiment_labels, l1_id),
            environment={**base, granule_var: l1_id},
            granule=l1_id,
        )
        for l1_id in options.read_granules()
    ]


def _lasrc_version_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--lasrc-version",
        type=click.Choice(LASRC_VERSIONS),
        default="c",
        show_default=True,
        help="LaSRC implementation the workflow runs (sets LASRC_VERSION).",
    )(func)


def _require_sensor(options: SubmitOptions, sensor: str, command: str) -> None:
    if options.sensor != sensor:
        raise click.UsageError(f"{command} jobs need --sensor {sensor}")


@click.command()
@submit_options
@_lasrc_version_option
def sentinel(options: SubmitOptions, lasrc_version: str) -> None:
    """Submit Sentinel-2 workflow jobs for the S30 granules in CSV_FILE.

    Jobs always run in debug mode (DEBUG_BUCKET is set):

    - no product, GIBS or VI uploads
    - the whole working directory, intermediates included, is uploaded to
      s3://<debug bucket>/<HLS granule ID>/
    """
    _require_sensor(options, "S30", "sentinel")
    jobs = build_jobs(options, "sentinel", "GRANULE_LIST", lasrc_version)
    submit_jobs(options, "hls-workflows sentinel", jobs)


@click.command("landsat-ac")
@submit_options
@_lasrc_version_option
def landsat_ac(options: SubmitOptions, lasrc_version: str) -> None:
    """Submit Landsat AC workflow jobs for the L30 granules in CSV_FILE.

    Jobs always run in debug mode (DEBUG_BUCKET is set):

    - no HDF or angle uploads
    - the whole granule directory, intermediates included, is uploaded to
      s3://<debug bucket>/<granule>_<timestamp>/
    """
    _require_sensor(options, "L30", "landsat-ac")
    jobs = build_jobs(options, "landsat-ac", "GRANULE", lasrc_version)
    submit_jobs(options, "hls-workflows landsat-ac", jobs)
