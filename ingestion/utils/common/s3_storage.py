import base64
import logging
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)


def upload_parquet(
    s3,
    *,
    bucket: str,
    key: str,
    path: Path,
    sha256: str,
) -> dict[str, str | None]:
    """Conditionally upload a validated Parquet file to S3."""
    digest = bytes.fromhex(sha256)

    if len(digest) != 32:
        raise ValueError("Invalid SHA-256 digest")

    checksum = base64.b64encode(digest).decode("ascii")

    try:
        with Path(path).open("rb") as file:
            response = s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=file,
                ContentType="application/octet-stream",
                ChecksumSHA256=checksum,
                IfNoneMatch="*",
            )

    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")

        if status == 412:
            raise FileExistsError("S3 object already exists") from None

        if status == 409:
            raise RuntimeError("S3 conditional write conflict") from None

        raise RuntimeError("S3 upload failed; reconcile object state") from None

    except BotoCoreError:
        raise RuntimeError("S3 request failed; reconcile object state") from None

    logger.info("S3 upload acknowledged: %s", key)

    return {
        "key": key,
        "version_id": response.get("VersionId"),
        "checksum_sha256": response.get("ChecksumSHA256"),
    }


def verify_uploaded_parquet(
    s3,
    *,
    bucket: str,
    key: str,
    version_id: str,
    size_bytes: int,
    sha256: str,
) -> None:
    """Verify stored metadata for the exact uploaded S3 object version."""
    if not version_id or version_id == "null":
        raise ValueError("A valid S3 object version ID is required")

    digest = bytes.fromhex(sha256)

    if len(digest) != 32 or size_bytes <= 0:
        raise ValueError("Invalid expected file metadata")

    expected_checksum = base64.b64encode(digest).decode("ascii")

    try:
        remote = s3.head_object(
            Bucket=bucket,
            Key=key,
            VersionId=version_id,
            ChecksumMode="ENABLED",
        )

    except (ClientError, BotoCoreError):
        raise RuntimeError(
            "S3 object verification request failed"
        ) from None

    if remote.get("VersionId") != version_id:
        raise ValueError("S3 object version mismatch")

    if remote.get("ContentLength") != size_bytes:
        raise ValueError("S3 object size mismatch")

    if remote.get("ChecksumType") == "COMPOSITE":
        raise ValueError("Expected a full-object S3 checksum")

    if remote.get("ChecksumSHA256") != expected_checksum:
        raise ValueError("S3 object checksum mismatch or missing")

    logger.info("S3 object integrity verified: %s", key)



def reconcile_parquet(
    s3,
    *,
    bucket: str,
    key: str,
    size_bytes: int,
    sha256: str,
) -> dict[str, str]:
    """Recover a matching previously uploaded Parquet object."""
    digest = bytes.fromhex(sha256)

    if len(digest) != 32 or size_bytes <= 0:
        raise ValueError("Invalid expected file metadata")

    try:
        remote = s3.head_object(Bucket=bucket, Key=key)

    except (ClientError, BotoCoreError):
        raise RuntimeError("Parquet recovery unresolved") from None

    version = remote.get("VersionId")

    if not version or version == "null":
        raise ValueError("Recovered object version missing")

    verify_uploaded_parquet(
        s3,
        bucket=bucket,
        key=key,
        version_id=version,
        size_bytes=size_bytes,
        sha256=sha256,
    )

    logger.info("Existing Parquet object recovered: %s", key)

    return {
        "key": key,
        "version_id": version,
        "checksum_sha256": base64.b64encode(digest).decode("ascii"),
    }
