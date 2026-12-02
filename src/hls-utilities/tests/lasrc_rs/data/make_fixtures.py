#!/usr/bin/env python
"""
Cut small reference fixtures for the LaSRC C vs Rust toggle tests.

Writes these files into --out:

    landsat_c_lasrc.xml           ESPA XML after C LaSRC (Landsat)
    sentinel_c_lasrc.xml          ESPA XML after C LaSRC (Sentinel-2); only
                                  written when --c-sentinel-dir is given
    landsat_rust_sr_window.npz    256x256 window: sr_band4 from the Rust run

Inputs are kept working directories:

    # C Landsat: granule dir holds <granule>.xml and ENVI .img files
    hls-workflows landsat-ac --granule <id> --no-cleanup-working-dir

    # C Sentinel-2: ESPA XML sits in the SAFE dir of the granule working dir
    hls-workflows sentinel --granule-list <id> --no-cleanup-working-dir

    # Rust Landsat: output dir holds <product_id>_sr_band4.img
    hls-workflows lasrc --granule <id> --lasrc-version rust

    pixi run -e debug python src/hls-utilities/tests/lasrc_rs/data/make_fixtures.py \\
        --c-landsat-dir <dir> --c-sentinel-dir <dir> --rust-landsat-dir <dir> \\
        --row 4000 --col 0 --out src/hls-utilities/tests/lasrc_rs/data
"""

from __future__ import annotations

import shutil
from pathlib import Path

import click
import numpy as np
import rasterio
from lxml import etree
from rasterio.windows import Window

ESPA_NS = {"e": "http://espa.cr.usgs.gov/v2"}
SIZE = 256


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


def read_window(path: Path, row: int, col: int, dtype: str) -> np.ndarray:
    with rasterio.open(path) as src:
        data = src.read(1, window=Window(col, row, SIZE, SIZE), boundless=False)
    if data.shape != (SIZE, SIZE):
        raise click.ClickException(
            f"Window at row={row} col={col} runs off {path} (got {data.shape})"
        )
    out: np.ndarray = data.astype(dtype)
    return out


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
    "--rust-landsat-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    required=True,
)
@click.option(
    "--row", type=int, required=True, help="Window row offset into the Rust SR band."
)
@click.option(
    "--col", type=int, required=True, help="Window column offset into the Rust SR band."
)
@click.option(
    "--out",
    type=click.Path(file_okay=False, path_type=Path),
    required=True,
)
def main(
    c_landsat_dir: Path,
    c_sentinel_dir: Path | None,
    rust_landsat_dir: Path,
    row: int,
    col: int,
    out: Path,
) -> None:
    """Cut LaSRC C/Rust reference fixtures."""
    out.mkdir(parents=True, exist_ok=True)

    ls_xml = find_espa_xml(c_landsat_dir)
    shutil.copyfile(ls_xml, out / "landsat_c_lasrc.xml")
    if c_sentinel_dir is not None:
        shutil.copyfile(find_espa_xml(c_sentinel_dir), out / "sentinel_c_lasrc.xml")

    rust_imgs = sorted(rust_landsat_dir.rglob("*_sr_band4.img"))
    if len(rust_imgs) != 1:
        raise click.ClickException(
            f"Expected one *_sr_band4.img under {rust_landsat_dir}, found {rust_imgs}"
        )
    sr = read_window(rust_imgs[0], row, col, "uint16")
    np.savez_compressed(out / "landsat_rust_sr_window.npz", sr_band4=sr)

    for p in sorted(out.iterdir()):
        click.echo(f"{p} ({p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
