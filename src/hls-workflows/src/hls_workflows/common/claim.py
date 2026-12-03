"""Single-writer claims on S3 outputs using conditional writes.

A claim is a small JSON object stored next to (but outside of) a product's
outputs::

    {"job_id": "<AWS_BATCH_JOB_ID>", "status": "running", "updated_at": "..."}

A job acquires the claim before uploading anything and marks it ``complete``
after its last upload, or ``failed`` if an upload raises. Every write is a
``PutObject`` with ``IfNoneMatch="*"`` (create) or ``IfMatch=<etag>`` (update),
so of several jobs racing for the same claim exactly one wins, and a job whose
claim was taken over cannot overwrite the new owner's state.

How a job treats the current claim when acquiring it:

- absent: create it as ``running``
- ``running`` and younger than the lease: held by another job
- ``running`` and as old as the lease or older: take it over
- ``failed``: take it over
- ``complete``: held, unless ``replace_complete`` is set
- not parseable: take it over
"""

from __future__ import annotations

import datetime as dt
import enum
import json
import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from botocore.exceptions import ClientError

from hls_workflows.base import TaskFailure
from hls_workflows.common.assets import S3Path

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

logger = logging.getLogger(__name__)

#: Age after which a ``running`` claim is presumed abandoned. Must exceed the
#: longest time a job can hold a claim (from the start of its uploads to the
#: end of its Batch job timeout), so a live owner is never taken over.
LEASE_SECONDS: int = 7200
#: Reads of the claim before giving up on a write that keeps losing races.
MAX_ATTEMPTS: int = 3
#: Interval between polls while waiting for another job's claim.
POLL_SECONDS: int = 15

_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
# Errors a conditional put returns when another writer changed (or deleted)
# the claim between our read and our write.
_CONFLICT_CODES = frozenset(
    {"PreconditionFailed", "ConditionalRequestConflict", "NoSuchKey"}
)


class ClaimStatus(enum.StrEnum):
    RUNNING = "running"
    COMPLETE = "complete"
    FAILED = "failed"


@dataclass(frozen=True)
class Claim:
    """A claim owned by this job, as of its last write.

    Attributes
    ----------
    path : S3Path
        Location of the claim object.
    etag : str
        ETag returned by this job's last write of the claim.
    job_id : str
        This job's ID, as recorded in the claim.
    """

    path: S3Path
    etag: str
    job_id: str


class ClaimHeld(Exception):
    """Another job holds the claim (``running`` within its lease, or ``complete``)."""

    def __init__(self, path: S3Path, status: ClaimStatus, job_id: str):
        super().__init__(f"{path.uri} is {status} by job {job_id}")
        self.path = path
        self.status = status
        self.job_id = job_id


class ClaimLost(Exception):
    """The claim was changed by another job after this job acquired it."""


class ClaimContention(RuntimeError):
    """Conditional writes of the claim kept losing races."""


@dataclass(frozen=True)
class _Record:
    status: ClaimStatus
    job_id: str
    updated_at: dt.datetime


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _error_code(error: ClientError) -> str:
    return str(error.response.get("Error", {}).get("Code", ""))


def _parse(body: bytes) -> _Record | None:
    try:
        data = json.loads(body)
        return _Record(
            status=ClaimStatus(data["status"]),
            job_id=str(data["job_id"]),
            updated_at=dt.datetime.strptime(data["updated_at"], _TIME_FORMAT).replace(
                tzinfo=dt.UTC
            ),
        )
    except (ValueError, KeyError, TypeError):
        return None


def _read(s3: S3Client, path: S3Path) -> tuple[str, _Record | None] | None:
    """Return the claim's ETag and parsed record (None if unparseable), or None if absent."""
    try:
        response = s3.get_object(Bucket=path.bucket, Key=path.key)
    except ClientError as e:
        if _error_code(e) in ("NoSuchKey", "404"):
            return None
        raise
    return response["ETag"], _parse(response["Body"].read())


def _write(
    s3: S3Client,
    path: S3Path,
    job_id: str,
    status: ClaimStatus,
    now: Callable[[], dt.datetime],
    condition: dict[str, str],
) -> str:
    body = {
        "job_id": job_id,
        "status": str(status),
        "updated_at": now().astimezone(dt.UTC).strftime(_TIME_FORMAT),
    }
    response = s3.put_object(
        Bucket=path.bucket,
        Key=path.key,
        Body=json.dumps(body, sort_keys=True).encode(),
        ContentType="application/json",
        **condition,  # type: ignore[arg-type]
    )
    return response["ETag"]


def acquire_claim(
    s3: S3Client,
    path: S3Path,
    job_id: str,
    *,
    replace_complete: bool = False,
    lease_seconds: int = LEASE_SECONDS,
    now: Callable[[], dt.datetime] = _utcnow,
) -> Claim:
    """Acquire the claim at ``path`` for ``job_id``.

    Parameters
    ----------
    s3 : S3Client
        S3 client.
    path : S3Path
        Location of the claim object.
    job_id : str
        ID of the job acquiring the claim.
    replace_complete : bool
        Take over a ``complete`` claim instead of treating it as held.
    lease_seconds : int
        Age after which a ``running`` claim may be taken over.
    now : Callable[[], datetime]
        Clock returning an aware datetime.

    Returns
    -------
    Claim
        The acquired claim.

    Raises
    ------
    ClaimHeld
        Another job holds the claim.
    ClaimContention
        Every write in ``MAX_ATTEMPTS`` attempts lost a race with another writer.
    """
    for attempt in range(1, MAX_ATTEMPTS + 1):
        current = _read(s3, path)
        if current is None:
            condition = {"IfNoneMatch": "*"}
        else:
            etag, record = current
            if record is None:
                logger.warning(f"Claim {path.uri} is unparseable; taking it over")
            elif record.status is ClaimStatus.RUNNING:
                age = (now() - record.updated_at).total_seconds()
                if age < lease_seconds:
                    raise ClaimHeld(path, record.status, record.job_id)
                logger.warning(
                    f"Claim {path.uri} held by job {record.job_id} is stale "
                    f"({age:.0f}s old); taking it over"
                )
            elif record.status is ClaimStatus.COMPLETE:
                if not replace_complete:
                    raise ClaimHeld(path, record.status, record.job_id)
                logger.info(
                    f"Claim {path.uri} completed by job {record.job_id}; replacing it"
                )
            condition = {"IfMatch": etag}

        try:
            new_etag = _write(s3, path, job_id, ClaimStatus.RUNNING, now, condition)
        except ClientError as e:
            if _error_code(e) not in _CONFLICT_CODES:
                raise
            logger.info(
                f"Claim {path.uri} changed during acquire (attempt {attempt}); re-reading"
            )
            continue

        logger.info(f"Acquired claim {path.uri} for job {job_id}")
        return Claim(path=path, etag=new_etag, job_id=job_id)

    raise ClaimContention(
        f"Could not acquire claim {path.uri} after {MAX_ATTEMPTS} attempts"
    )


def wait_for_claim(
    s3: S3Client,
    path: S3Path,
    job_id: str,
    *,
    wait_seconds: float,
    poll_seconds: float = POLL_SECONDS,
    replace_complete: bool = False,
    lease_seconds: int = LEASE_SECONDS,
    now: Callable[[], dt.datetime] = _utcnow,
    sleep: Callable[[float], None] = time.sleep,
) -> Claim:
    """Acquire the claim at ``path``, waiting while another job has it ``running``.

    A claim that another job completes while this job waits is never replaced,
    even with ``replace_complete``: that job already wrote the outputs this job
    would have written.

    Parameters
    ----------
    wait_seconds : float
        How long to keep polling a ``running`` claim before giving up.
    poll_seconds : float
        Interval between polls.
    sleep : Callable[[float], None]
        Sleep function.

    Other parameters are as for :func:`acquire_claim`.

    Returns
    -------
    Claim
        The acquired claim.

    Raises
    ------
    ClaimHeld
        The claim is ``complete``, or still ``running`` after ``wait_seconds``.
    ClaimContention
        As for :func:`acquire_claim`.
    """
    deadline = now() + dt.timedelta(seconds=wait_seconds)
    while True:
        try:
            return acquire_claim(
                s3,
                path,
                job_id,
                replace_complete=replace_complete,
                lease_seconds=lease_seconds,
                now=now,
            )
        except ClaimHeld as e:
            if e.status is ClaimStatus.COMPLETE or now() >= deadline:
                raise
            replace_complete = False
            logger.info(f"{e}; waiting {poll_seconds}s")
            sleep(poll_seconds)


def complete_claim(
    s3: S3Client, claim: Claim, *, now: Callable[[], dt.datetime] = _utcnow
) -> None:
    """Mark ``claim`` complete.

    Raises
    ------
    ClaimLost
        Another job changed the claim since ``claim`` was written.
    """
    try:
        _write(
            s3,
            claim.path,
            claim.job_id,
            ClaimStatus.COMPLETE,
            now,
            {"IfMatch": claim.etag},
        )
    except ClientError as e:
        if _error_code(e) in _CONFLICT_CODES:
            raise ClaimLost(f"Claim {claim.path.uri} was changed by another job") from e
        raise
    logger.info(f"Completed claim {claim.path.uri}")


def fail_claim(
    s3: S3Client, claim: Claim, *, now: Callable[[], dt.datetime] = _utcnow
) -> None:
    """Mark ``claim`` failed so another job can take it over without waiting for the lease.

    Never raises: this runs while another exception is propagating, and a
    claim left ``running`` is still taken over once its lease expires.
    """
    try:
        _write(
            s3,
            claim.path,
            claim.job_id,
            ClaimStatus.FAILED,
            now,
            {"IfMatch": claim.etag},
        )
    except ClientError as e:
        logger.warning(f"Could not mark claim {claim.path.uri} failed: {e}")
    else:
        logger.info(f"Marked claim {claim.path.uri} failed")


@contextmanager
def claimed_upload(
    s3: S3Client,
    path: S3Path,
    job_id: str,
    *,
    replace_complete: bool = False,
    wait_seconds: float = 0,
    poll_seconds: float = POLL_SECONDS,
) -> Iterator[Claim]:
    """Run the body as the claim's sole writer, or stop the pipeline.

    The claim is marked ``failed`` if the body raises and ``complete`` if it
    returns.

    Parameters
    ----------
    s3 : S3Client
        S3 client.
    path : S3Path
        Location of the claim object.
    job_id : str
        ID of this job.
    replace_complete : bool
        Take over a claim that a job before this one completed.
    wait_seconds : float
        How long to wait for another job's ``running`` claim. With 0, a
        ``running`` claim stops the pipeline at once.
    poll_seconds : float
        Interval between polls while waiting.

    Raises
    ------
    TaskFailure
        With exit code 0 if another job holds the claim and this job need not
        upload: the claim is ``complete``, or ``running`` and ``wait_seconds``
        is 0. With exit code 1 if another job still holds a ``running`` claim
        after ``wait_seconds``, or this job's claim was taken over before it
        completed.
    """
    try:
        claim = wait_for_claim(
            s3,
            path,
            job_id,
            wait_seconds=wait_seconds,
            poll_seconds=poll_seconds,
            replace_complete=replace_complete,
        )
    except ClaimHeld as e:
        timed_out = wait_seconds > 0 and e.status is ClaimStatus.RUNNING
        raise TaskFailure(
            f"{e}; skipping upload", exit_code=1 if timed_out else 0
        ) from e

    try:
        yield claim
    except BaseException:
        fail_claim(s3, claim)
        raise

    try:
        complete_claim(s3, claim)
    except ClaimLost as e:
        logger.error(f"{e} before this job completed it; outputs may be mixed")
        raise TaskFailure(str(e), exit_code=1) from e
