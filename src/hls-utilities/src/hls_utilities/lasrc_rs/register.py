"""Register LaSRC output bands in an ESPA XML.

Rust LaSRC writes ENVI ``.img`` outputs. These helpers append the ``<band>``
entries for them to the ESPA XML, field for field as C LaSRC
(espa-surface-reflectance v3.5.1.0) does.
"""

import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from espa import Metadata
from lxml import etree

from hls_utilities.lasrc_rs import encoding as enc

LANDSAT_SR_BANDS = tuple(f"sr_band{i}" for i in range(1, 8))
SENTINEL_SR_BANDS = (
    *(f"sr_band{i}" for i in range(1, 9)),
    "sr_band8a",
    *(f"sr_band{i}" for i in range(9, 13)),
)

AERO_BAND = "sr_aerosol"
AERO_QA_BAND = "sr_aerosol_qa"

_LANDSAT_AERO_QA_BITS = (
    "fill",
    "valid aerosol retrieval (center pixel of 3x3 window)",
    "water pixel (or water pixel was used in the fill-the-window interpolation)",
    "not used",
    "not used",
    "non-center window pixel for which aerosol was interpolated from "
    "surrounding 3x3 center pixels",
    "aerosol level",
    "aerosol level",
)
_SENTINEL_AERO_QA_BITS = (
    "fill",
    "valid aerosol retrieval (land and water)",
    "water",
    "failed aerosol retrieval",
    'aerosol retrieval value was interpolated or "fixed" from surrounding aerosols',
    "not used",
    "aerosol level",
    "aerosol level",
)


def _valid_range(
    min_valid: float, max_valid: float, scale: float, offset: float
) -> tuple[float, float]:
    # C computes (valid + band_offset) * mult_factor in double precision
    mult = 1.0 / scale
    return ((min_valid - offset) * mult, (max_valid - offset) * mult)


_REFL_RANGE = _valid_range(
    enc.MIN_VALID_REFL, enc.MAX_VALID_REFL, enc.SCALE_FACTOR_REFL, enc.OFFSET_REFL
)
_TH_RANGE = _valid_range(
    enc.MIN_VALID_TH, enc.MAX_VALID_TH, enc.SCALE_FACTOR_TH, enc.OFFSET_TH
)
_AERO_RANGE = _valid_range(
    enc.MIN_VALID_AERO, enc.MAX_VALID_AERO, enc.SCALE_FACTOR_AERO, 0.0
)


@dataclass(frozen=True)
class _BandSpec:
    """Fields that differ between the ``<band>`` entries LaSRC writes."""

    product: str
    category: str
    data_type: str
    fill_value: int
    scale_offset: tuple[float, float] | None
    short_suffix: str
    long_name: str
    data_units: str
    valid_range: tuple[float, float] | None
    source: str | None = None
    bits: Sequence[str] = ()
    level1_filename: str | None = None


@dataclass(frozen=True)
class _SceneFields:
    """Fields shared by every ``<band>`` appended to one ESPA XML."""

    ns: str
    product_id: str
    short_name_prefix: str
    nlines: str
    nsamps: str
    pixel_x: str
    pixel_y: str
    app_version: str
    production_date: str


def _image_band_spec(
    name: str, aux_source: str, level1_filename: str | None
) -> _BandSpec:
    """Spec for an ``sr_band*``, ``toa_band*`` or ``bt_band*`` output."""
    if name.startswith("sr_band"):
        return _BandSpec(
            product="sr_refl",
            source=aux_source,
            category="image",
            data_type="UINT16",
            fill_value=enc.SR_FILL_VALUE,
            scale_offset=(enc.SCALE_FACTOR_REFL, enc.OFFSET_REFL),
            short_suffix="SR",
            long_name=f"band {name.removeprefix('sr_band')} surface reflectance",
            data_units="reflectance",
            valid_range=_REFL_RANGE,
            level1_filename=level1_filename,
        )
    if name.startswith("toa_band"):
        number = name.removeprefix("toa_band")
        return _BandSpec(
            product="toa_refl",
            category="image",
            data_type="UINT16",
            fill_value=enc.SR_FILL_VALUE,
            scale_offset=(enc.SCALE_FACTOR_REFL, enc.OFFSET_REFL),
            short_suffix="TOA",
            long_name=f"band {number} top-of-atmosphere reflectance",
            data_units="reflectance",
            valid_range=_REFL_RANGE,
        )
    if name.startswith("bt_band"):
        number = name.removeprefix("bt_band")
        return _BandSpec(
            product="toa_bt",
            category="image",
            data_type="UINT16",
            fill_value=enc.BT_FILL_VALUE,
            scale_offset=(enc.SCALE_FACTOR_TH, enc.OFFSET_TH),
            short_suffix="BT",
            long_name=f"band {number} top-of-atmosphere brightness temperature",
            data_units="temperature (kelvin)",
            valid_range=_TH_RANGE,
        )
    raise ValueError(f"Unsupported LaSRC band name: {name}")


def _child(parent: etree._Element, tag: str, text: str | None = None) -> etree._Element:
    el = etree.SubElement(parent, etree.QName(etree.QName(parent).namespace, tag))
    el.text = text
    return el


def _band_element(name: str, spec: _BandSpec, scene: _SceneFields) -> etree._Element:
    """Build a ``<band>`` with C LaSRC's attribute and child order."""
    attrs = {"product": spec.product}
    if spec.source is not None:
        attrs["source"] = spec.source
    attrs.update(
        name=name,
        category=spec.category,
        data_type=spec.data_type,
        nlines=scene.nlines,
        nsamps=scene.nsamps,
        fill_value=str(spec.fill_value),
    )
    if spec.scale_offset is not None:
        attrs["scale_factor"] = f"{spec.scale_offset[0]:10.8f}"
        attrs["add_offset"] = f"{spec.scale_offset[1]:f}"
    # Built as plain elements; objectify elements do not allow setting text
    band = etree.Element(etree.QName(scene.ns, "band"), attrib=attrs)

    _child(band, "short_name", scene.short_name_prefix + spec.short_suffix)
    _child(band, "long_name", spec.long_name)
    _child(band, "file_name", f"{scene.product_id}_{name}.img")
    ps = _child(band, "pixel_size")
    ps.set("x", scene.pixel_x)
    ps.set("y", scene.pixel_y)
    ps.set("units", "meters")
    _child(band, "resample_method", "none")
    _child(band, "data_units", spec.data_units)
    if spec.valid_range is not None:
        vr = _child(band, "valid_range")
        vr.set("min", f"{spec.valid_range[0]:f}")
        vr.set("max", f"{spec.valid_range[1]:f}")
    if spec.bits:
        bd = _child(band, "bitmap_description")
        for num, text in enumerate(spec.bits):
            _child(bd, "bit", text).set("num", str(num))
    _child(band, "app_version", scene.app_version)
    if spec.level1_filename is not None:
        _child(band, "level1_filename", spec.level1_filename)
    _child(band, "production_date", scene.production_date)
    return band


def _find_band(bands: etree._Element, name: str, product_prefix: str) -> etree._Element:
    for band in bands.iterchildren():
        if band.get("name") == name and str(band.get("product")).startswith(
            product_prefix
        ):
            return band
    raise ValueError(f"Band {name} ({product_prefix}*) not found in ESPA XML")


def _short_name(band: etree._Element, ns: str, n_keep: int) -> str:
    return str(band.findtext(f"{{{ns}}}short_name"))[:n_keep]


def _read_global(espa_xml: Path, tag: str) -> str:
    ns = {"e": "http://espa.cr.usgs.gov/v2"}
    return str(
        etree.parse(str(espa_xml)).xpath(
            f"string(//e:global_metadata/e:{tag})", namespaces=ns
        )
    )


def read_product_id(espa_xml: Path) -> str:
    """Return ``global_metadata/product_id`` of an ESPA XML."""
    return _read_global(espa_xml, "product_id")


def landsat_bands(espa_xml: Path) -> tuple[str, ...]:
    """LaSRC output bands of a Landsat scene, in C's order.

    - ``toa_band9``
    - ``bt_band10`` and ``bt_band11`` when the instrument includes TIRS
    - ``sr_band1`` .. ``sr_band7``
    """
    instrument = _read_global(espa_xml, "instrument")
    thermal = ("bt_band10", "bt_band11") if "TIRS" in instrument else ()
    return ("toa_band9", *thermal, *LANDSAT_SR_BANDS)


def register_lasrc_bands(
    espa_xml: Path,
    bands: Sequence[str],
    *,
    app_version: str,
    aux_source: str,
) -> None:
    """Append LaSRC output bands to an ESPA XML in place.

    Appends one ``<band>`` per name in ``bands``, in the order given, then
    ``sr_aerosol`` and ``sr_aerosol_qa``. The XML band order is also the HDF SDS
    order, so pass names in C's order:

    - Landsat: ``landsat_bands(espa_xml)``
    - Sentinel-2: ``sr_band*``

    Parameters
    ----------
    espa_xml
        ESPA XML to update; the ``.img`` files sit next to it.
    bands
        LaSRC output band names, in output order.
    app_version
        ``LaSRC_<version>`` string.
    aux_source
        Base name of the auxiliary climate file, recorded as ``source`` on the
        ``sr_band*`` bands.

    Raises
    ------
    ValueError
        A band to add is already in the XML.
    FileNotFoundError
        A band's ``.img`` is missing next to the XML.

    Both checks run before the XML is changed.
    """
    espa_xml = Path(espa_xml).resolve()
    mm = Metadata(xml_filename=str(espa_xml))
    mm.parse()
    root = mm.xml_object
    bands_el = root.bands
    ns = etree.QName(bands_el).namespace or ""

    existing = {str(b.get("name")) for b in bands_el.iterchildren()}
    duplicates = sorted(existing & {*bands, AERO_BAND, AERO_QA_BAND})
    if duplicates:
        raise ValueError(f"Bands already in {espa_xml}: {', '.join(duplicates)}")

    product_id = str(root.global_metadata.product_id)
    missing = [
        f"{product_id}_{name}.img"
        for name in (*bands, AERO_BAND, AERO_QA_BAND)
        if not (espa_xml.parent / f"{product_id}_{name}.img").exists()
    ]
    if missing:
        raise FileNotFoundError(
            f"Missing LaSRC outputs in {espa_xml.parent}: {', '.join(missing)}"
        )

    if str(root.global_metadata.satellite).startswith("Sentinel"):
        # Size comes from band 2 (10 m); short_name and level1_filename from
        # band 1, as in LaSRC input.c and output.c
        geometry = _find_band(bands_el, "B02", "MSIL1C")
        naming = _find_band(bands_el, "B01", "MSIL1C")
        n_keep = 7
        aero_qa_bits = _SENTINEL_AERO_QA_BITS
        l1_filename = naming.findtext(f"{{{ns}}}level1_filename")
    else:
        geometry = naming = _find_band(bands_el, "b1", "L1")
        n_keep = 4
        aero_qa_bits = _LANDSAT_AERO_QA_BITS
        l1_filename = None

    pixel_size = geometry.find(f"{{{ns}}}pixel_size")
    if pixel_size is None:
        raise ValueError(f"Band {geometry.get('name')} has no pixel_size")
    scene = _SceneFields(
        ns=ns,
        product_id=product_id,
        short_name_prefix=_short_name(naming, ns, n_keep),
        nlines=str(geometry.get("nlines")),
        nsamps=str(geometry.get("nsamps")),
        pixel_x=str(pixel_size.get("x")),
        pixel_y=str(pixel_size.get("y")),
        app_version=app_version,
        production_date=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )

    specs = {name: _image_band_spec(name, aux_source, l1_filename) for name in bands}
    specs[AERO_BAND] = _BandSpec(
        product="sr_refl",
        category="image",
        data_type="INT16",
        fill_value=enc.AERO_FILL_VALUE,
        scale_offset=(enc.SCALE_FACTOR_AERO, 0.0),
        short_suffix="AERO",
        long_name="surface reflectance aerosol optical thickness",
        data_units="unitless",
        valid_range=_AERO_RANGE,
    )
    specs[AERO_QA_BAND] = _BandSpec(
        product="sr_refl",
        category="qa",
        data_type="UINT8",
        fill_value=1,
        scale_offset=None,
        short_suffix="AEROQA",
        long_name="surface reflectance aerosol quality assessment",
        data_units="quality/feature classification",
        valid_range=None,
        bits=aero_qa_bits,
    )
    for name, spec in specs.items():
        bands_el.append(_band_element(name, spec, scene))

    # Mirrors espa.Metadata.write, with the temp file beside the XML so the
    # replace stays on one filesystem whatever the cwd
    mm.validate()
    tmp = espa_xml.with_name(f"temp_ESPA_XML_{espa_xml.name}")
    with open(tmp, "wb") as fd:
        fd.write(b'<?xml version="1.0" encoding="utf-8"?>\n')
        fd.write(etree.tostring(mm.xml_object, encoding="utf-8", pretty_print=True))
    os.replace(tmp, espa_xml)
