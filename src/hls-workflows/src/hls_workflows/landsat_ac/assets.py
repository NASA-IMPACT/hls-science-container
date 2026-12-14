from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from hls_workflows.base import Asset
from hls_workflows.common import S3Path
from hls_workflows.granules import LandsatGranule


@dataclass(frozen=True)
class EnvConfig:
    """
    Configuration for the Landsat AC environment variables.
    Moved here to avoid circular imports and allow Asset typing.

    Attributes
    ----------
    job_id : str
        The AWS Batch job ID.
    granule : str
        The input Landsat granule ID.
    input_bucket : str
        S3 bucket containing input data.
    output_bucket : str
        S3 bucket for output data.
    ac_code : str
        Atmospheric correction code path/params.
    working_dir : Path
        Local processing directory
    granule_dir : Path
        Local, granule-specific processing directory
    debug_bucket : str | None
        Optional S3 bucket for debug outputs.
    replace_existing : bool
        Re-upload a scene whose upload claim another job completed.
    output_prefix : str | None
        When set, the parent key of every output, claim and debug upload.
        Default: the scene parent ``<YYYY-MM-DD>/<PPPRRR>``.
    """

    job_id: str
    granule: str
    input_bucket: str
    output_bucket: str
    ac_code: str
    cloud_masking_code: str
    working_dir: Path
    granule_dir: Path
    debug_bucket: str | None = None
    replace_existing: bool = False
    output_prefix: str | None = None

    def claim_path(self, meta: ProcessingMetadata) -> S3Path:
        """Upload claim object for the scene's outputs."""
        if self.output_prefix:
            key = f"{self.output_prefix}/claims/{meta.output_name}"
        else:
            key = f"claims/{meta.bucket_key}"
        # NB: suffix is `.claim` to avoid any object events for `.json` suffixes
        return S3Path(self.output_bucket, f"{key}.json.claim")

    @property
    def landsat_granule(self) -> LandsatGranule:
        """Get the parsed LandsatGranule object."""
        return LandsatGranule.from_str(self.granule)


@dataclass(frozen=True)
class ProcessingMetadata:
    """
    Metadata derived from parsing the granule, used for naming outputs.
    """

    output_name: str
    bucket_key: str


CONFIG = Asset("config_object", EnvConfig)
GRANULE_DIR = Asset("granule_directory", Path)
MTL_FILE = Asset("mtl_file", Path)
METADATA = Asset("metadata", ProcessingMetadata)
FMASK_BIN = Asset("fmask_binary", Path)
SCANLINE_DONE = Asset("scanline_converted_flag", bool)
ESPA_XML = Asset("espa_xml", Path)
LASRC_DONE = Asset("lasrc_done_flag", bool)
RUST_LASRC_DONE = Asset("rust_lasrc_done_flag", bool)
RENAMED_ANGLES = Asset("renamed_angles_flag", bool)
HLS_XML = Asset("hls_xml", Path)
SR_HDF = Asset("sr_hdf", Path)
FINAL_HDF = Asset("final_hdf", Path)
UPLOAD_COMPLETE = Asset("upload_complete_flag", bool)
SOLAR_VALID = Asset("solar_zenith_valid_flag", bool)
