from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from botocore.stub import Stubber

from hls_workflows.base import TaskFailure
from hls_workflows.common.assets import S3Path
from hls_workflows.common.claim import (
    LEASE_SECONDS,
    MAX_ATTEMPTS,
    ClaimContention,
    ClaimHeld,
    ClaimLost,
    ClaimRecord,
    ClaimStatus,
    acquire_claim,
    complete_claim,
    fail_claim,
    upload_once,
    wait_for_claim,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

BUCKET = "output-bucket"
PATH = S3Path(
    BUCKET, "claims/L30/2026334/HLS.L30.T14RMV.2026334T170853.v2.0.json.claim"
)
T0 = dt.datetime(2026, 12, 2, 1, 20, tzinfo=dt.UTC)


def at(when: dt.datetime) -> Callable[[], dt.datetime]:
    return lambda: when


def body(s3: S3Client) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        s3.get_object(Bucket=BUCKET, Key=PATH.key)["Body"].read()
    )
    return data


def put_claim(
    s3: S3Client, status: str, job_id: str = "job-a", updated_at: dt.datetime = T0
) -> None:
    s3.put_object(
        Bucket=BUCKET,
        Key=PATH.key,
        Body=json.dumps(
            {
                "job_id": job_id,
                "status": status,
                "updated_at": updated_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        ).encode(),
    )


class FakeClock:
    def __init__(self, start: dt.datetime) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def __call__(self) -> dt.datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += dt.timedelta(seconds=seconds)


@pytest.fixture
def s3(s3_client: S3Client) -> S3Client:
    s3_client.create_bucket(Bucket=BUCKET)
    return s3_client


def test_second_if_none_match_put_is_rejected(s3: S3Client) -> None:
    # Guards the test backend itself: moto must enforce conditional writes.
    s3.put_object(Bucket=BUCKET, Key="k", Body=b"a", IfNoneMatch="*")
    with pytest.raises(ClientError) as e:
        s3.put_object(Bucket=BUCKET, Key="k", Body=b"b", IfNoneMatch="*")
    assert e.value.response["Error"]["Code"] == "PreconditionFailed"


def test_claim_record_round_trips() -> None:
    record = ClaimRecord(job_id="job-a", status=ClaimStatus.FAILED, updated_at=T0)
    assert ClaimRecord.parse(record.to_json()) == record


@pytest.mark.parametrize(
    "content", [b"not json", b"[]", b'{"status": "running"}', b'{"status": "bogus"}']
)
def test_claim_record_parse_rejects_invalid(content: bytes) -> None:
    with pytest.raises(ValueError):
        ClaimRecord.parse(content)


def test_acquire_when_absent_creates_running_claim(s3: S3Client) -> None:
    claim = acquire_claim(s3, PATH, "job-a", now=at(T0))
    assert claim.job_id == "job-a" and claim.path == PATH
    assert body(s3) == {
        "job_id": "job-a",
        "status": "running",
        "updated_at": "2026-12-02T01:20:00Z",
    }


def test_acquire_while_fresh_running_raises_held(s3: S3Client) -> None:
    acquire_claim(s3, PATH, "job-a", now=at(T0))
    with pytest.raises(ClaimHeld) as e:
        acquire_claim(
            s3, PATH, "job-b", now=at(T0 + dt.timedelta(seconds=LEASE_SECONDS - 1))
        )
    assert e.value.status is ClaimStatus.RUNNING and e.value.job_id == "job-a"


def test_acquire_takes_over_stale_running_claim(s3: S3Client) -> None:
    acquire_claim(s3, PATH, "job-a", now=at(T0))
    claim = acquire_claim(
        s3, PATH, "job-b", now=at(T0 + dt.timedelta(seconds=LEASE_SECONDS))
    )
    assert claim.job_id == "job-b" and body(s3)["job_id"] == "job-b"


def test_acquire_complete_claim_raises_held(s3: S3Client) -> None:
    complete_claim(s3, acquire_claim(s3, PATH, "job-a", now=at(T0)), now=at(T0))
    with pytest.raises(ClaimHeld) as e:
        acquire_claim(s3, PATH, "job-b", now=at(T0 + dt.timedelta(days=30)))
    assert e.value.status is ClaimStatus.COMPLETE


def test_acquire_replaces_complete_claim_when_asked(s3: S3Client) -> None:
    complete_claim(s3, acquire_claim(s3, PATH, "job-a", now=at(T0)), now=at(T0))
    claim = acquire_claim(s3, PATH, "job-b", replace_complete=True, now=at(T0))
    assert claim.job_id == "job-b" and body(s3)["status"] == "running"


def test_replace_complete_still_respects_fresh_running_claim(s3: S3Client) -> None:
    acquire_claim(s3, PATH, "job-a", now=at(T0))
    with pytest.raises(ClaimHeld):
        acquire_claim(s3, PATH, "job-b", replace_complete=True, now=at(T0))


def test_acquire_takes_over_failed_claim(s3: S3Client) -> None:
    fail_claim(s3, acquire_claim(s3, PATH, "job-a", now=at(T0)), now=at(T0))
    assert body(s3)["status"] == "failed"
    assert acquire_claim(s3, PATH, "job-b", now=at(T0)).job_id == "job-b"


@pytest.mark.parametrize(
    "content", [b"not json", b'{"status": "running"}', b'{"status": "bogus"}']
)
def test_acquire_takes_over_unparseable_claim(s3: S3Client, content: bytes) -> None:
    s3.put_object(Bucket=BUCKET, Key=PATH.key, Body=content)
    assert acquire_claim(s3, PATH, "job-b", now=at(T0)).job_id == "job-b"


def test_acquire_after_lost_race_raises_held(
    s3: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # job-a's put lands between job-b's read (absent) and job-b's IfNoneMatch put.
    real_put = s3.put_object
    calls: list[dict[str, Any]] = []

    def racing_put(**kw: Any) -> Any:
        calls.append(kw)
        if len(calls) == 1:
            put_claim(s3, "running", job_id="job-a")
        return real_put(**kw)

    monkeypatch.setattr(s3, "put_object", racing_put)
    with pytest.raises(ClaimHeld) as e:
        acquire_claim(s3, PATH, "job-b", now=at(T0))
    assert e.value.job_id == "job-a"


def test_acquire_raises_contention_after_max_attempts() -> None:
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )
    with Stubber(s3) as stub:
        for _ in range(MAX_ATTEMPTS):
            stub.add_client_error(
                "put_object",
                service_error_code="ConditionalRequestConflict",
                http_status_code=409,
            )
            stub.add_client_error(
                "get_object", service_error_code="NoSuchKey", http_status_code=404
            )
        with pytest.raises(ClaimContention):
            acquire_claim(s3, PATH, "job-a", now=at(T0))


def test_acquire_propagates_other_errors() -> None:
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )
    with Stubber(s3) as stub:
        stub.add_client_error(
            "put_object", service_error_code="AccessDenied", http_status_code=403
        )
        with pytest.raises(ClientError, match="AccessDenied"):
            acquire_claim(s3, PATH, "job-a", now=at(T0))


def test_acquire_absent_claim_does_not_read() -> None:
    # Reading a missing key needs s3:ListBucket to get 404 rather than 403.
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )
    with Stubber(s3) as stub:
        stub.add_response("put_object", {"ETag": '"abc"'})
        claim = acquire_claim(s3, PATH, "job-a", now=at(T0))
        stub.assert_no_pending_responses()
    assert claim.etag == '"abc"'


@pytest.mark.parametrize("status", ["running", "failed"])
def test_acquire_takes_over_own_claim(s3: S3Client, status: str) -> None:
    put_claim(s3, status, job_id="job-a", updated_at=T0)
    claim = acquire_claim(s3, PATH, "job-a", now=at(T0))
    assert claim.job_id == "job-a" and body(s3)["status"] == "running"


def test_acquire_own_complete_claim_raises_held(s3: S3Client) -> None:
    put_claim(s3, "complete", job_id="job-a", updated_at=T0)
    with pytest.raises(ClaimHeld):
        acquire_claim(s3, PATH, "job-a", now=at(T0))


def test_complete_is_idempotent(s3: S3Client) -> None:
    claim = acquire_claim(s3, PATH, "job-a", now=at(T0))
    complete_claim(s3, claim, now=at(T0))
    complete_claim(s3, claim, now=at(T0))
    assert body(s3)["status"] == "complete"


def test_fail_claim_swallows_network_errors(
    s3: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    claim = acquire_claim(s3, PATH, "job-a", now=at(T0))

    def unreachable(**kw: Any) -> None:
        raise EndpointConnectionError(endpoint_url="https://s3.amazonaws.com")

    monkeypatch.setattr(s3, "put_object", unreachable)
    fail_claim(s3, claim, now=at(T0))


def test_complete_after_takeover_raises_lost(s3: S3Client) -> None:
    claim_a = acquire_claim(s3, PATH, "job-a", now=at(T0))
    acquire_claim(s3, PATH, "job-b", now=at(T0 + dt.timedelta(seconds=LEASE_SECONDS)))
    with pytest.raises(ClaimLost):
        complete_claim(s3, claim_a, now=at(T0))
    assert body(s3)["job_id"] == "job-b"


def test_fail_after_takeover_does_not_raise_or_overwrite(s3: S3Client) -> None:
    claim_a = acquire_claim(s3, PATH, "job-a", now=at(T0))
    acquire_claim(s3, PATH, "job-b", now=at(T0 + dt.timedelta(seconds=LEASE_SECONDS)))
    fail_claim(s3, claim_a, now=at(T0))
    assert body(s3) == {
        "job_id": "job-b",
        "status": "running",
        "updated_at": "2026-12-02T03:20:00Z",
    }


def test_wait_returns_held_complete_once_owner_completes(s3: S3Client) -> None:
    clock = FakeClock(T0)
    claim_a = acquire_claim(s3, PATH, "job-a", now=clock)

    def sleep(seconds: float) -> None:
        clock.sleep(seconds)
        if len(clock.sleeps) == 2:
            complete_claim(s3, claim_a, now=clock)

    with pytest.raises(ClaimHeld) as e:
        wait_for_claim(
            s3,
            PATH,
            "job-b",
            wait_seconds=600,
            poll_seconds=15,
            replace_complete=True,
            now=clock,
            sleep=sleep,
        )
    assert e.value.status is ClaimStatus.COMPLETE
    assert clock.sleeps == [15, 15]


def test_wait_takes_over_when_owner_fails(s3: S3Client) -> None:
    clock = FakeClock(T0)
    claim_a = acquire_claim(s3, PATH, "job-a", now=clock)

    def sleep(seconds: float) -> None:
        clock.sleep(seconds)
        fail_claim(s3, claim_a, now=clock)

    claim = wait_for_claim(s3, PATH, "job-b", wait_seconds=600, now=clock, sleep=sleep)
    assert claim.job_id == "job-b" and body(s3)["job_id"] == "job-b"


def test_wait_gives_up_after_wait_seconds(s3: S3Client) -> None:
    clock = FakeClock(T0)
    acquire_claim(s3, PATH, "job-a", now=clock)
    with pytest.raises(ClaimHeld) as e:
        wait_for_claim(
            s3,
            PATH,
            "job-b",
            wait_seconds=60,
            poll_seconds=15,
            now=clock,
            sleep=clock.sleep,
        )
    assert e.value.status is ClaimStatus.RUNNING
    assert sum(clock.sleeps) == 60


def test_upload_once_completes_claim(s3: S3Client) -> None:
    statuses: list[str] = []
    assert upload_once(s3, PATH, "job-a", lambda: statuses.append(body(s3)["status"]))
    assert statuses == ["running"]
    assert body(s3)["job_id"] == "job-a" and body(s3)["status"] == "complete"


@pytest.mark.parametrize("error", [RuntimeError("boom"), SystemExit(143)])
def test_upload_once_marks_failed_and_reraises(
    s3: S3Client, error: BaseException
) -> None:
    def upload() -> None:
        raise error

    with pytest.raises(type(error)):
        upload_once(s3, PATH, "job-a", upload)
    assert body(s3)["status"] == "failed"


def test_upload_once_skips_complete_claim(s3: S3Client) -> None:
    put_claim(s3, "complete")
    assert not upload_once(s3, PATH, "job-b", lambda: pytest.fail("must not run"))
    assert body(s3)["job_id"] == "job-a"


def test_upload_once_exits_1_when_claim_stays_running(s3: S3Client) -> None:
    put_claim(s3, "running", updated_at=dt.datetime.now(dt.UTC))
    with pytest.raises(TaskFailure) as e:
        upload_once(
            s3,
            PATH,
            "job-b",
            lambda: pytest.fail("must not run"),
            wait_seconds=0.05,
            poll_seconds=0.01,
        )
    assert e.value.exit_code == 1
    assert body(s3)["job_id"] == "job-a"


def test_upload_once_exits_1_when_claim_lost(s3: S3Client) -> None:
    with pytest.raises(TaskFailure) as e:
        upload_once(s3, PATH, "job-a", lambda: put_claim(s3, "running", "job-b"))
    assert e.value.exit_code == 1
    assert body(s3)["job_id"] == "job-b"
