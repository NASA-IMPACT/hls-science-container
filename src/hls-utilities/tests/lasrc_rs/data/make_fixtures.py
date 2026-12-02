#!/usr/bin/env python
"""
Copy C LaSRC ESPA XMLs as reference fixtures for the Rust LaSRC tests.

Writes these files into --out:

    landsat_c_lasrc.xml           ESPA XML after C LaSRC (Landsat)
    sentinel_c_lasrc.xml          ESPA XML after C LaSRC (Sentinel-2); only
                                  written when --c-sentinel-dir is given

Inputs are kept working directories:

    # C Landsat: granule dir holds <granule>.xml and ENVI .img files
    hls-workflows landsat-ac --granule <id> --no-cleanup-working-dir

    # C Sentinel-2: ESPA XML sits in the SAFE dir of the granule working dir
    hls-workflows sentinel --granule-list <id> --no-cleanup-working-dir

    pixi run -e debug python src/hls-utilities/tests/lasrc_rs/data/make_fixtures.py \\
        --c-landsat-dir <dir> --c-sentinel-dir <dir> \\
        --out src/hls-utilities/tests/lasrc_rs/data
"""

from __future__ import annotations

import shutil
from pathlib import Path

import click
from lxml import etree

ESPA_NS = {"e": "http://espa.cr.usgs.gov/v2"}


def is_lasrc_espa_xml(path: Path) -> bool:
    """True for an ESPA XML that C LaSRC appended its bands to.

    The HLS steps after LaSRC write derived ESPA XMLs alongside (``*_hls.xml``,
    ``sr_hdf.xml``) in which ``sr_aerosol_qa`` is already renamed to ``CLOUD``.
    """
    try:
        root = etree.parse(str(path)).getroot()
    except etree.XMLSyntaxError:
        return False
    if root.tag != f"{{{ESPA_NS['e']}}}espa_metadata":
        return False
    return root.find(".//e:band[@name='sr_aerosol_qa']", ESPA_NS) is not None


def find_espa_xml(directory: Path) -> Path:
    """Find the single post-LaSRC ESPA metadata XML under a kept working dir."""
    candidates = [p for p in sorted(directory.rglob("*.xml")) if is_lasrc_espa_xml(p)]
    if len(candidates) != 1:
        raise click.ClickException(
            f"Expected exactly one ESPA XML under {directory}, found {candidates}"
        )
    return candidates[0]


@click.command()
@click.option(
    "--c-landsat-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    required=True,
)
@click.option(
    "--c-sentinel-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=None,
    help="Kept C Sentinel-2 working dir; omit to skip the Sentinel-2 XML.",
)
@click.option(
    "--out",
    type=click.Path(file_okay=False, path_type=Path),
    required=True,
)
def main(
    c_landsat_dir: Path,
    c_sentinel_dir: Path | None,
    out: Path,
) -> None:
    """Cut LaSRC C reference fixtures."""
    out.mkdir(parents=True, exist_ok=True)

    ls_xml = find_espa_xml(c_landsat_dir)
    shutil.copyfile(ls_xml, out / "landsat_c_lasrc.xml")
    if c_sentinel_dir is not None:
        shutil.copyfile(find_espa_xml(c_sentinel_dir), out / "sentinel_c_lasrc.xml")

    for p in sorted(out.iterdir()):
        click.echo(f"{p} ({p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
