from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from hls_workflows.base import Asset
from hls_workflows.common import Paths, S3Path
from hls_workflows.common.claim import Product
from hls_workflows.constants import PRODUCTS
from hls_workflows.granules import HlsGranule, Sentinel2Granule


@dataclass(frozen=True, kw_only=True)
class EnvConfig:
    """
    Configuration for the Sentinel-2 processing environment.
    """

    job_id: str
    granule_ids: list[str]
    input_bucket: str
    output_bucket: str
    gibs_bucket: str
    working_dir: Path
    ac_code: str
    cloud_masking_code: str
    debug_bucket: str | None = None
    replace_existing: bool = False
    #: When set, the parent key of every output, claim and debug upload.
    #: Default: per-product parents such as ``S30/data/<YYYYDDD>``.
    output_prefix: str | None = None

    @property
    def sentinel_granule(self) -> Sentinel2Granule:
        """Get the primary SentinelGranule object.

        For the twin granule scenario we still need a primary source of
        reference for things like the processing timestamp.
        """
        # FIXME: shouldn't this be deterministic? hls-sentinel script is NOT
        return Sentinel2Granule.from_str(self.granule_ids[0])

    def _product_output_key(self, product: PRODUCTS) -> str:
        """S3 key (no bucket) for an HLS product output directory.

        Ports
        -----
        outputname="HLS.S30.${granulecomponents[5]}.${year}${day_of_year}${hms}.${hlsversion}"
        bucket_key="s3://${bucket}/S30/data/${year}${day_of_year}/${outputname}${twinkey}"
        vi_outputname="HLS-VI.S30.${granulecomponents[5]}.${year}${day_of_year}${hms}.${hlsversion}"
        vi_bucket_key="s3://${bucket}/S30_VI/data/${year}${day_of_year}/${vi_outputname}${twinkey}"
        """
        parts = [
            self.output_prefix
            or self._data_key("S30_VI" if "VI" in product else "S30"),
            HlsGranule.from_sentinel2(product, self.sentinel_granule).to_str(),
        ]

        # Twin granules have an additional suffix to avoid clobbering previously generated granules
        if len(self.granule_ids) > 1:
            parts.append("twin")

        return "/".join(parts)

    def _data_key(self, collection: str) -> str:
        doy = self.sentinel_granule.acquisition_time.strftime("%Y%j")
        return f"{collection}/data/{doy}"

    def claim_path(self, product: Product) -> S3Path:
        """Upload claim object for one product of this run.

        Twin-granule runs get their own claims for every product. That
        includes ``gibs``, whose outputs are shared with the single-granule
        run, so a twin run overwrites the single-granule GIBS outputs.
        """
        name = HlsGranule.from_sentinel2("HLS", self.sentinel_granule).to_str()
        if len(self.granule_ids) > 1:
            name = f"{name}.twin"
        if self.output_prefix:
            parent = f"{self.output_prefix}/claims"
        else:
            doy = self.sentinel_granule.acquisition_time.strftime("%Y%j")
            parent = f"claims/S30/{doy}"
        # NB: suffix is `.claim` to avoid any object events for `.json` suffixes
        return S3Path(self.output_bucket, f"{parent}/{name}.{product}.json.claim")

    @property
    def output_path(self) -> S3Path:
        """Main HLS product output location."""
        return S3Path(self.output_bucket, self._product_output_key("HLS"))

    @property
    def vi_path(self) -> S3Path:
        """HLS Vegetation Index product output location."""
        return S3Path(self.output_bucket, self._product_output_key("HLS-VI"))

    @property
    def gibs_path(self) -> S3Path:
        """GIBS browse output location.

        Ports
        -----
        gibs_bucket_key="s3://${gibs_bucket}/S30/data/${year}${day_of_year}"
        """
        return S3Path(self.gibs_bucket, self.output_prefix or self._data_key("S30"))

    @property
    def debug_key(self) -> str:
        """Key under the debug bucket for this run's working directory."""
        name = HlsGranule.from_sentinel2("HLS", self.sentinel_granule).to_str()
        return f"{self.output_prefix}/{name}" if self.output_prefix else name


# ----- Asset definitions and factories
#  Assets
CONFIG = Asset("sentinel_config", EnvConfig)


# --- Per granule tasks
# These functions create unique Asset instances for each granule ID.
# This prevents collisions in the DAG when processing multiple granules.
def safe_dir_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"safe_dir_{granule_id}", Path)


def granule_dir_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"granule_dir_{granule_id}", Path)


def mtd_msil1c_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"MTD_MSIL1C_{granule_id}", Path)


def mtd_tl_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"MTD_TL_{granule_id}", Path)


def solar_valid_asset(granule_id: str) -> Asset[bool]:
    return Asset(f"solar_valid_flag_{granule_id}", bool)


def detfoo_file_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"detfoo_file_{granule_id}", Path)


def quality_mask_applied_asset(granule_id: str) -> Asset[bool]:
    return Asset(f"quality_mask_applied_{granule_id}", bool)


def angle_hdf_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"angle_hdf_{granule_id}", Path)


def fmask_bin_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"fmask_binary_{granule_id}", Path)


def masked_safe_zip_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"masked_safe_zip_{granule_id}", Path)


def espa_xml_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"espa_xml_{granule_id}", Path)


def rust_lasrc_dir_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"rust_lasrc_dir_{granule_id}", Path)


def lasrc_aerosol_qa_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"lasrc_aerosol_qa_{granule_id}", Path)


def split_hdf_parts_asset(granule_id: str) -> Asset[Paths]:
    return Asset(f"split_hdf_parts_{granule_id}", Paths)


def combined_sr_hdf_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"combined_sr_hdf_{granule_id}", Path)


def final_sr_hdf_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"final_sr_hdf_{granule_id}", Path)


def trimmed_hdf_asset(granule_id: str) -> Asset[Path]:
    return Asset(f"trimmed_hdf_{granule_id}", Path)


# --- Consolidated & Post-Processing Assets (sentinel.sh)

# These remain singletons as they occur after the merge.
CONSOLIDATED_ANGLE_HDF = Asset("consolidated_angle_hdf", Path)
CONSOLIDATED_SR_HDF = Asset("consolidated_sr_hdf", Path)
RESAMPLED_HDF = Asset("resampled_30m_hdf", Path)
NBAR_INPUT_HDF = Asset("nbar_input_hdf", Path)  # Moved/Copied from Resampled
NBAR_HDF = Asset("nbar_output_hdf", Path)
FINAL_OUTPUT_HDF = Asset("final_output_hdf", Path)  # After L8Like

# Post-Processing / Upload Assets
OUTPUT_BASE_NAME = Asset("output_base_name", str)  # e.g., HLS.S30.T123...
RENAMED_HDF = Asset("renamed_output_hdf", Path)
RENAMED_ANGLE_HDF = Asset("renamed_angle_hdf", Path)
COGS_CREATED = Asset("cogs_created", bool)
THUMBNAIL_FILE = Asset("thumbnail_file", Path)
CMR_XML = Asset("cmr_xml", Path)
STAC_JSON = Asset("stac_json", Path)
SR_MANIFEST_FILE = Asset("sr_manifest_file", Path)

# GIBS & VI Assets
GIBS_DIR = Asset("gibs_dir", Path)
GIBS_MANIFEST_FILES = Asset("gibs_manifest_files", Paths)
VI_DIR = Asset("vi_dir", Path)
VI_MANIFEST_FILE = Asset("vi_manifest_file", Path)
UPLOAD_COMPLETE = Asset("upload_complete", bool)
