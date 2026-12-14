import dataclasses
import datetime as dt
import json
from collections.abc import Generator
from pathlib import Path
from typing import TYPE_CHECKING

import boto3
import pytest

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

from hls_workflows.base import AssetBundle, TaskFailure
from hls_workflows.landsat_ac import tasks
from hls_workflows.landsat_ac.assets import (
    CONFIG,
    ESPA_XML,
    FINAL_HDF,
    FMASK_BIN,
    GRANULE_DIR,
    HLS_XML,
    LASRC_DONE,
    METADATA,
    MTL_FILE,
    RENAMED_ANGLES,
    SCANLINE_DONE,
    SOLAR_VALID,
    SR_HDF,
    UPLOAD_COMPLETE,
    EnvConfig,
    ProcessingMetadata,
)
from hls_workflows.landsat_ac.tasks import (
    AddFmaskSds,
    CheckSolarZenith,
    ConvertScanline,
    ConvertToEspa,
    ConvertToHdf,
    CreateHlsXml,
    DownloadGranule,
    EnvSource,
    ParseMetadata,
    RenameAngleBands,
    RunFmaskV5,
    RunLaSRC,
    UploadResults,
)

# Constants
JOB_ID = "job-456"
GRANULE = "LC08_L1TP_025030_20200101_20200114_01_T1"
BUCKET_IN = "in-bucket"
BUCKET_OUT = "out-bucket"


@pytest.fixture
def mock_config(tmp_path: Path) -> Generator[EnvConfig, None, None]:
    config = EnvConfig(
        job_id=JOB_ID,
        granule=GRANULE,
        input_bucket=BUCKET_IN,
        output_bucket=BUCKET_OUT,
        ac_code="LaSRC",
        cloud_masking_code="Fmask v5.0.1",
        working_dir=tmp_path / "jo-id",
        granule_dir=tmp_path / "jo-id" / "granule",
    )
    if not config.granule_dir.exists():
        config.granule_dir.mkdir(parents=True)
    yield config


def test_env_source(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Test environment variable parsing."""
    monkeypatch.setenv("AWS_BATCH_JOB_ID", JOB_ID)
    monkeypatch.setenv("INPUT_BUCKET", BUCKET_IN)
    monkeypatch.setenv("OUTPUT_BUCKET", BUCKET_OUT)
    monkeypatch.setenv("ACCODE", "LaSRC")

    source = EnvSource("test_source", granule_id=GRANULE, scratch_dir=tmp_path)
    result = source.fetch()

    assert CONFIG in result
    cfg = result[CONFIG]
    assert cfg.job_id == JOB_ID
    assert cfg.granule == GRANULE
    assert cfg.granule_dir.exists()
    assert cfg.replace_existing is False


def test_download_granule(
    mock_binaries: Path, mock_config: EnvConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GRANULE", GRANULE)
    task = DownloadGranule("test_dl")
    outputs = task.run({CONFIG: mock_config})
    assert outputs[MTL_FILE].exists()


def test_download_granule_key_prefix_defaults_to_usgs_layout(
    mock_config: EnvConfig, mock_binaries: Path
) -> None:
    task = DownloadGranule("test_dl")
    assert (
        task.granule_key_prefix(mock_config)
        == mock_config.landsat_granule.usgs_c2_key_prefix
    )


@pytest.mark.parametrize("prefix", ["inputs/lasrc-rs/L30", "/inputs/lasrc-rs/L30/"])
def test_download_granule_input_prefix(
    mock_config: EnvConfig, mock_binaries: Path, prefix: str
) -> None:
    task = DownloadGranule("test_dl", input_prefix=prefix)
    assert task.granule_key_prefix(mock_config) == f"inputs/lasrc-rs/L30/{GRANULE}/"


def test_parse_metadata(mock_config: EnvConfig) -> None:
    task = ParseMetadata("test_meta")
    outputs = task.run({CONFIG: mock_config})
    assert outputs[METADATA].output_name == "2020-01-01_025030"


def test_parse_metadata_output_prefix(mock_config: EnvConfig) -> None:
    config = dataclasses.replace(mock_config, output_prefix="lasrc/rust")
    outputs = ParseMetadata("test_meta").run({CONFIG: config})
    assert outputs[METADATA].bucket_key == "lasrc/rust"


def test_check_solar_zenith(mock_binaries: Path, mock_config: EnvConfig) -> None:
    (mock_config.granule_dir / f"{GRANULE}_MTL.txt").touch()
    task = CheckSolarZenith("test_solar")
    outputs = task.run({MTL_FILE: mock_config.granule_dir / f"{GRANULE}_MTL.txt"})
    assert outputs[SOLAR_VALID] is True


def test_check_solar_zenith_invalid(
    mock_config: EnvConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tasks, "solar_zenith_is_valid", lambda mtl: False)
    mtl = mock_config.granule_dir / f"{GRANULE}_MTL.txt"
    mtl.touch()

    task = CheckSolarZenith("test_solar")
    with pytest.raises(TaskFailure) as exc_info:
        task.run({MTL_FILE: mtl})
    assert exc_info.value.exit_code == 3


def test_check_solar_zenith_crash(mock_config: EnvConfig) -> None:
    mtl = mock_config.granule_dir / f"{GRANULE}_MTL.txt"
    mtl.touch()

    task = CheckSolarZenith("test_solar")
    with pytest.raises(KeyError):
        task.run({MTL_FILE: mtl})


def test_run_fmask_v5(mock_binaries: Path, mock_config: EnvConfig) -> None:
    task = RunFmaskV5("test_fmask_v5")
    outputs = task.run({CONFIG: mock_config, GRANULE_DIR: mock_config.granule_dir})
    assert outputs[FMASK_BIN].exists()
    assert outputs[FMASK_BIN].name == "fmask.bin"


def test_convert_scanline(mock_binaries: Path, mock_config: EnvConfig) -> None:
    # Create dummy TIF to convert
    tif = mock_config.granule_dir / "test.TIF"
    tif.touch()

    task = ConvertScanline("test_scanline")
    outputs = task.run({GRANULE_DIR: mock_config.granule_dir})

    assert outputs[SCANLINE_DONE] is True
    # Verify file was replaced/touched by mock gdal_translate
    assert tif.exists()


def test_convert_to_espa(
    mock_binaries: Path, mock_config: EnvConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Ensure subprocess can find the right granule name
    monkeypatch.setenv("GRANULE", GRANULE)

    mtl = mock_config.granule_dir / f"{GRANULE}_MTL.txt"
    mtl.touch()

    task = ConvertToEspa("test_espa")
    outputs = task.run(
        {
            SCANLINE_DONE: True,
            CONFIG: mock_config,
            MTL_FILE: mtl,
            GRANULE_DIR: mock_config.granule_dir,
        }
    )

    assert outputs[ESPA_XML].exists()
    assert outputs[ESPA_XML].name == f"{GRANULE}.xml"


def test_run_lasrc(mock_binaries: Path, mock_config: EnvConfig) -> None:
    xml = mock_config.granule_dir / f"{GRANULE}.xml"
    xml.touch()

    task = RunLaSRC("test_lasrc")
    outputs = task.run({SOLAR_VALID: True, ESPA_XML: xml})

    assert outputs[LASRC_DONE] is True


def test_rename_angle_bands(mock_config: EnvConfig) -> None:
    # Create dummy angle bands
    suffixes = [
        "_VAA.img",
        "_VAA.hdr",
        "_VZA.img",
        "_VZA.hdr",
        "_SAA.img",
        "_SAA.hdr",
        "_SZA.img",
        "_SZA.hdr",
    ]
    for s in suffixes:
        (mock_config.granule_dir / f"{GRANULE}{s}").touch()

    meta = ProcessingMetadata(output_name="NEW_NAME", bucket_key="foo")

    task = RenameAngleBands("test_rename")
    outputs = task.run(
        {
            LASRC_DONE: True,
            CONFIG: mock_config,
            METADATA: meta,
            GRANULE_DIR: mock_config.granule_dir,
        }
    )

    assert outputs[RENAMED_ANGLES] is True
    assert (mock_config.granule_dir / "NEW_NAME_VAA.img").exists()
    assert not (mock_config.granule_dir / f"{GRANULE}_VAA.img").exists()


def test_create_hls_xml(mock_binaries: Path, mock_config: EnvConfig) -> None:
    espa_xml = mock_config.granule_dir / f"{GRANULE}.xml"
    espa_xml.touch()

    task = CreateHlsXml("test_hls_xml")
    outputs = task.run({RENAMED_ANGLES: True, CONFIG: mock_config, ESPA_XML: espa_xml})

    assert outputs[HLS_XML].exists()
    assert outputs[HLS_XML].name == f"{GRANULE}_hls.xml"


def test_convert_to_hdf(mock_binaries: Path, mock_config: EnvConfig) -> None:
    hls_xml = mock_config.granule_dir / f"{GRANULE}_hls.xml"
    hls_xml.touch()

    task = ConvertToHdf("test_hdf")
    outputs = task.run({HLS_XML: hls_xml})

    assert outputs[SR_HDF].exists()
    assert outputs[SR_HDF].name == "sr.hdf"


def test_add_fmask_sds(mock_binaries: Path, mock_config: EnvConfig) -> None:
    # Setup dependencies
    sr_hdf = mock_config.granule_dir / "sr.hdf"
    sr_hdf.touch()
    fmask_bin = mock_config.granule_dir / "fmask.bin"
    fmask_bin.touch()
    mtl = mock_config.granule_dir / "MTL.txt"
    mtl.touch()

    meta = ProcessingMetadata(output_name="OUTPUT_GRANULE", bucket_key="foo")

    task = AddFmaskSds("test_add_fmask")
    outputs = task.run(
        {
            CONFIG: mock_config,
            METADATA: meta,
            SR_HDF: sr_hdf,
            FMASK_BIN: fmask_bin,
            MTL_FILE: mtl,
        }
    )

    assert outputs[FINAL_HDF].exists()
    assert outputs[FINAL_HDF].name == "OUTPUT_GRANULE.hdf"


@pytest.fixture
def upload_inputs(mocked_aws: None, mock_config: EnvConfig) -> AssetBundle:
    s3: S3Client = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET_OUT)

    final_hdf = mock_config.granule_dir / "output.hdf"
    final_hdf.touch()

    return {
        CONFIG: mock_config,
        METADATA: ProcessingMetadata(output_name="output", bucket_key="2020/001"),
        FINAL_HDF: final_hdf,
        GRANULE_DIR: mock_config.granule_dir,
    }


def _put_claim(s3: "S3Client", status: str) -> None:
    updated_at = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    body = {"job_id": "other-job", "status": status, "updated_at": updated_at}
    s3.put_object(
        Bucket=BUCKET_OUT,
        Key="claims/2020/001.json.claim",
        Body=json.dumps(body).encode(),
    )


def _keys(s3: "S3Client") -> list[str]:
    return [o["Key"] for o in s3.list_objects(Bucket=BUCKET_OUT).get("Contents", [])]


def test_upload_results(upload_inputs: AssetBundle) -> None:
    s3: S3Client = boto3.client("s3", region_name="us-east-1")

    outputs = UploadResults("test_upload").run(upload_inputs)

    assert outputs[UPLOAD_COMPLETE] is True
    assert "2020/001/output.hdf" in _keys(s3)
    claim = s3.get_object(Bucket=BUCKET_OUT, Key="claims/2020/001.json.claim")
    assert json.loads(claim["Body"].read())["status"] == "complete"


def test_upload_results_skips_scene_already_uploaded(
    upload_inputs: AssetBundle,
) -> None:
    s3: S3Client = boto3.client("s3", region_name="us-east-1")
    _put_claim(s3, "complete")

    outputs = UploadResults("test_upload").run(upload_inputs)

    assert outputs[UPLOAD_COMPLETE] is True
    assert _keys(s3) == ["claims/2020/001.json.claim"]


def test_upload_results_exits_1_when_other_upload_outlasts_wait(
    upload_inputs: AssetBundle,
) -> None:
    s3: S3Client = boto3.client("s3", region_name="us-east-1")
    _put_claim(s3, "running")

    task = UploadResults(
        "test_upload", claim_wait_seconds=0.05, claim_poll_seconds=0.01
    )
    with pytest.raises(TaskFailure) as e:
        task.run(upload_inputs)

    assert e.value.exit_code == 1
    assert _keys(s3) == ["claims/2020/001.json.claim"]


def test_env_source_rust_ac_code_from_algorithm_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    lasrc = pytest.importorskip("lasrc")
    monkeypatch.setenv("INPUT_BUCKET", BUCKET_IN)
    monkeypatch.setenv("OUTPUT_BUCKET", BUCKET_OUT)
    monkeypatch.delenv("ACCODE", raising=False)

    source = EnvSource(
        "test_source", granule_id=GRANULE, scratch_dir=tmp_path, lasrc_version="rust"
    )
    cfg = source.fetch()[CONFIG]

    assert cfg.ac_code == f"LaSRC v{lasrc.ALGORITHM_VERSION}"
    assert cfg.ac_code == "LaSRC v3.5.1.0"


def test_upload_results_output_prefix(upload_inputs: AssetBundle) -> None:
    s3: S3Client = boto3.client("s3", region_name="us-east-1")
    config = dataclasses.replace(upload_inputs[CONFIG], output_prefix="lasrc/rust")
    meta = ProcessingMetadata(output_name="output", bucket_key="lasrc/rust")

    UploadResults("test_upload").run({**upload_inputs, CONFIG: config, METADATA: meta})

    assert sorted(_keys(s3)) == [
        "lasrc/rust/claims/output.json.claim",
        "lasrc/rust/output.hdf",
    ]
