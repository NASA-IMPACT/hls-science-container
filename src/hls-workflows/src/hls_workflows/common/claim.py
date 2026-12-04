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
- ``running`` or ``failed`` with this job's ID: take it over (a retry of this
  job, or an automatic retry of a write that succeeded)
- ``running`` and younger than the lease: held by another job
- ``running`` and as old as the lease or older: take it over
- ``failed``: take it over
- ``complete``: held, unless ``replace_complete`` is set
- not parseable: take it over

Acquiring always attempts the create first, so a missing claim is never read:
without ``s3:ListBucket``, S3 answers a read of a missing key with 403
rather than 404.
"""

from __future__ import annotations

import datetime as dt
import enum
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from botocore.exceptions import ClientError

from hls_workflows.base import TaskFailure
from hls_workflows.common.assets import S3Path

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

logger = logging.getLogger(__name__)

#: Separately published products of one granule, each with its own claim:
#: once a product's manifest is published, its files must not change, even if
#: a later product fails.
Product = Literal["hls", "vi", "gibs"]

#: Age after which a ``running`` claim is presumed abandoned. Must exceed the
#: longest time a job can hold a claim (from the start of its uploads to the
#: end of its Batch job timeout), so a live owner is never taken over.
LEASE_SECONDS: int = 7200
#: Write attempts before giving up when every write loses a race.
MAX_ATTEMPTS: int = 3
#: How long to wait for another job's ``running`` claim before giving up.
WAIT_SECONDS: int = 900
#: Interval between polls while waiting for another job's claim.
POLL_SECONDS: int = 15

_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
# Errors a conditional put returns when another writer created, changed or
# deleted the claim since this job last saw it.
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


class ClaimConflict(Exception):
    """A conditional write of a claim lost to another writer."""


@dataclass(frozen=True)
class ClaimRecord:
    """Contents of a claim object.

    Attributes
    ----------
    job_id : str
        ID of the job that last wrote the claim.
    status : ClaimStatus
        Status of that job's upload.
    updated_at : datetime
        When the claim was last written (aware, UTC).
    """

    job_id: str
    status: ClaimStatus
    updated_at: dt.datetime

    @classmethod
    def parse(cls, body: bytes) -> ClaimRecord:
        """Parse a claim object's body.

        Raises
        ------
        ValueError
            ``body`` is not a valid claim record.
        """
        try:
            data = json.loads(body)
            return cls(
                job_id=str(data["job_id"]),
                status=ClaimStatus(data["status"]),
                updated_at=dt.datetime.strptime(
                    data["updated_at"], _TIME_FORMAT
                ).replace(tzinfo=dt.UTC),
            )
        except (ValueError, KeyError, TypeError) as e:
            raise ValueError(f"Invalid claim record: {body[:200]!r}") from e

    def to_json(self) -> bytes:
        """Serialize to a claim object's body."""
        data = {
            "job_id": self.job_id,
            "status": str(self.status),
            "updated_at": self.updated_at.astimezone(dt.UTC).strftime(_TIME_FORMAT),
        }
        return json.dumps(data, sort_keys=True).encode()


@dataclass(frozen=True)
class StoredClaimRecord:
    """A claim object as read from S3.

    Attributes
    ----------
    etag : str
        ETag of the object, for a conditional replace.
    record : ClaimRecord | None
        Parsed contents, or None if the body is not a valid claim record.
    """

    etag: str
    record: ClaimRecord | None


@dataclass(frozen=True)
class ClaimRecordStore:
    """Reads and conditionally writes claim objects in S3."""

    s3: S3Client

    def read(self, path: S3Path) -> StoredClaimRecord | None:
        """Read the claim at ``path``, or return None if there is none."""
        try:
            response = self.s3.get_object(Bucket=path.bucket, Key=path.key)
        except ClientError as e:
            if _error_code(e) in ("NoSuchKey", "404"):
                return None
            raise
        body = response["Body"].read()
        try:
            record: ClaimRecord | None = ClaimRecord.parse(body)
        except ValueError:
            record = None
        return StoredClaimRecord(etag=response["ETag"], record=record)

    def create(self, path: S3Path, record: ClaimRecord) -> str:
        """Write ``record`` if no claim exists at ``path``; return the new ETag.

        Raises
        ------
        ClaimConflict
            A claim already exists.
        """
        return self._put(path, record, IfNoneMatch="*")

    def replace(self, path: S3Path, record: ClaimRecord, etag: str) -> str:
        """Overwrite the claim at ``path`` if its ETag is ``etag``; return the new ETag.

        Raises
        ------
        ClaimConflict
            The claim was changed or deleted since ``etag`` was read.
        """
        return self._put(path, record, IfMatch=etag)

    def _put(self, path: S3Path, record: ClaimRecord, **condition: str) -> str:
        try:
            response = self.s3.put_object(
                Bucket=path.bucket,
                Key=path.key,
                Body=record.to_json(),
                ContentType="application/json",
                **condition,  # type: ignore[arg-type]
            )
        except ClientError as e:
            if _error_code(e) in _CONFLICT_CODES:
                raise ClaimConflict(f"Claim {path.uri} changed: {e}") from e
            raise
        return response["ETag"]


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _error_code(error: ClientError) -> str:
    return str(error.response.get("Error", {}).get("Code", ""))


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
    store = ClaimRecordStore(s3)
    for attempt in range(1, MAX_ATTEMPTS + 1):
        mine = ClaimRecord(job_id=job_id, status=ClaimStatus.RUNNING, updated_at=now())
        try:
            etag = store.create(path, mine)
        except ClaimConflict:
            current = store.read(path)
        else:
            logger.info(f"Acquired claim {path.uri} for job {job_id}")
            return Claim(path=path, etag=etag, job_id=job_id)

        if current is None:
            logger.info(
                f"Claim {path.uri} deleted during acquire (attempt {attempt}); retrying"
            )
            continue

        record = current.record
        if record is None:
            logger.warning(f"Claim {path.uri} is unparseable; taking it over")
        elif record.job_id == job_id and record.status is not ClaimStatus.COMPLETE:
            logger.info(f"Claim {path.uri} already held by this job; taking it over")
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

        try:
            etag = store.replace(path, mine, current.etag)
        except ClaimConflict:
            logger.info(
                f"Claim {path.uri} changed during acquire (attempt {attempt}); retrying"
            )
            continue

        logger.info(f"Acquired claim {path.uri} for job {job_id}")
        return Claim(path=path, etag=etag, job_id=job_id)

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
    store = ClaimRecordStore(s3)
    record = ClaimRecord(
        job_id=claim.job_id, status=ClaimStatus.COMPLETE, updated_at=now()
    )
    try:
        store.replace(claim.path, record, claim.etag)
    except ClaimConflict as e:
        # An automatic retry of a write that succeeded conflicts with itself.
        current = store.read(claim.path)
        if not (
            current is not None
            and current.record is not None
            and current.record.job_id == claim.job_id
            and current.record.status is ClaimStatus.COMPLETE
        ):
            raise ClaimLost(f"Claim {claim.path.uri} was changed by another job") from e
    logger.info(f"Completed claim {claim.path.uri}")


def fail_claim(
    s3: S3Client, claim: Claim, *, now: Callable[[], dt.datetime] = _utcnow
) -> None:
    """Mark ``claim`` failed so another job can take it over without waiting for the lease.

    Never raises: this runs while another exception is propagating, and a
    claim left ``running`` is still taken over once its lease expires.
    """
    record = ClaimRecord(
        job_id=claim.job_id, status=ClaimStatus.FAILED, updated_at=now()
    )
    try:
        ClaimRecordStore(s3).replace(claim.path, record, claim.etag)
    except Exception as e:
        logger.warning(f"Could not mark claim {claim.path.uri} failed: {e}")
    else:
        logger.info(f"Marked claim {claim.path.uri} failed")


def upload_once(
    s3: S3Client,
    path: S3Path,
    job_id: str,
    upload: Callable[[], None],
    *,
    replace_complete: bool = False,
    wait_seconds: float = WAIT_SECONDS,
    poll_seconds: float = POLL_SECONDS,
) -> bool:
    """Run ``upload`` as the sole writer of the outputs the claim at ``path`` covers.

    The claim is marked ``failed`` if ``upload`` raises and ``complete`` if it
    returns.

    Parameters
    ----------
    s3 : S3Client
        S3 client.
    path : S3Path
        Location of the claim object.
    job_id : str
        ID of this job.
    upload : Callable[[], None]
        Uploads the outputs.
    replace_complete : bool
        Take over a claim that a job before this one completed.
    wait_seconds : float
        How long to wait for another job's ``running`` claim.
    poll_seconds : float
        Interval between polls while waiting.

    Returns
    -------
    bool
        True if this job ran ``upload``; False if another job completed the
        claim, so the outputs are already uploaded.

    Raises
    ------
    TaskFailure
        With exit code 1 if another job still holds a ``running`` claim after
        ``wait_seconds``, or this job's claim was taken over before it
        completed.
    """
    claim: Claim | None = None
    try:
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
            if e.status is ClaimStatus.COMPLETE:
                logger.info(f"{e}; skipping upload")
                return False
            raise TaskFailure(f"{e}; giving up", exit_code=1) from e
        upload()
    except BaseException:
        if claim is not None:
            fail_claim(s3, claim)
        raise

    try:
        complete_claim(s3, claim)
    except ClaimLost as e:
        logger.error(f"{e} before this job completed it; outputs may be mixed")
        raise TaskFailure(str(e), exit_code=1) from e
    return True
