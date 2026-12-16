"""Submit full HLS workflow jobs (Sentinel-2, Landsat AC)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import click

from .common import (
    EXPERIMENT_PREFIX,
    JobSpec,
    SubmitOptions,
    job_name,
    submit_jobs,
    submit_options,
)

DEFAULT_S30_INPUT_PREFIX = "datasets/belmanip2/inputs/S30/"
LASRC_VERSIONS = ("c", "rust")


def build_jobs(
    options: SubmitOptions,
    workflow: str,
    granule_var: str,
    lasrc_version: str,
    environment: dict[str, str] | None = None,
    *,
    replace_existing: bool = False,
    output_prefix: str | None = None,
    twins: bool = False,
) -> list[JobSpec]:
    """One `hls-workflows <workflow>` job per granule.

    Jobs run in debug mode only when --debug-bucket is given, since the
    workflows switch on DEBUG_BUCKET being set.

    With ``twins``, a twin row gives one job with both granules in
    ``granule_var`` ("A,B"). Its job name uses the first granule plus "twin".
    """
    base = {
        **options.base_environment(DEFAULT_S30_INPUT_PREFIX),
        "LASRC_AUX_DIR": "/var/lasrc_aux",
        "LASRC_VERSION": lasrc_version,
        f"{EXPERIMENT_PREFIX}LASRC_VERSION": lasrc_version,
        **(environment or {}),
    }
    if options.debug_bucket is None:
        del base["DEBUG_BUCKET"]
    if replace_existing:
        base["REPLACE_EXISTING"] = "true"
    if output_prefix:
        base["OUTPUT_PREFIX"] = output_prefix
    jobs = []
    for granules in options.read_granules(twins=twins):
        first, *rest = granules.split(",")
        name = job_name(
            workflow,
            *options.experiment_labels,
            lasrc_version,
            first,
            "twin" if rest else None,
        )
        jobs.append(
            JobSpec(
                name=name,
                environment={**base, granule_var: granules},
                granule=granules,
            )
        )
    return jobs


def _lasrc_version_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--lasrc-version",
        type=click.Choice(LASRC_VERSIONS),
        default="c",
        show_default=True,
        help=(
            "LaSRC implementation the workflow runs (sets LASRC_VERSION). Each "
            f"job is tagged {EXPERIMENT_PREFIX}LASRC_VERSION=<version>."
        ),
    )(func)


def _output_prefix_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--output-prefix",
        default=None,
        help=(
            "Parent key of every output, upload claim and debug upload (sets "
            "OUTPUT_PREFIX). Default: the production key layout."
        ),
    )(func)


def _replace_existing_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--replace-existing",
        is_flag=True,
        default=False,
        help=(
            "Upload even if another job completed the upload claim (sets "
            "REPLACE_EXISTING=true). A job still waits for a claim another job "
            "holds as running."
        ),
    )(func)


@click.command()
@submit_options(sensor="S30")
@_lasrc_version_option
@_replace_existing_option
@_output_prefix_option
def sentinel(
    options: SubmitOptions,
    lasrc_version: str,
    replace_existing: bool,
    output_prefix: str | None,
) -> None:
    """Submit Sentinel-2 workflow jobs for the S30 granules in CSV_FILE.

    Products, GIBS and VI outputs are uploaded to --output-bucket. With
    --debug-bucket, the workflow runs in debug mode instead:

    - no product, GIBS or VI uploads
    - the whole working directory, intermediates included, is uploaded to
      s3://<debug bucket>/<HLS granule ID>/
    """
    jobs = build_jobs(
        options,
        "sentinel",
        "GRANULE_LIST",
        lasrc_version,
        {"GIBS_OUTPUT_BUCKET": options.output_bucket},
        replace_existing=replace_existing,
        output_prefix=output_prefix,
        twins=True,
    )
    submit_jobs(options, "hls-workflows sentinel", jobs)


@click.command("landsat-ac")
@submit_options(sensor="L30")
@_lasrc_version_option
@_replace_existing_option
@_output_prefix_option
def landsat_ac(
    options: SubmitOptions,
    lasrc_version: str,
    replace_existing: bool,
    output_prefix: str | None,
) -> None:
    """Submit Landsat AC workflow jobs for the L30 granules in CSV_FILE.

    The HDF and angle outputs are uploaded to --output-bucket. With
    --debug-bucket, the workflow runs in debug mode instead:

    - no HDF or angle uploads
    - the whole granule directory, intermediates included, is uploaded to
      s3://<debug bucket>/<granule>_<timestamp>/
    """
    jobs = build_jobs(
        options,
        "landsat-ac",
        "GRANULE",
        lasrc_version,
        replace_existing=replace_existing,
        output_prefix=output_prefix,
    )
    submit_jobs(options, "hls-workflows landsat-ac", jobs)
