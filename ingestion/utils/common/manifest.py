import base64
import hashlib
import json
from contextlib import closing
from datetime import datetime, timezone
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError

from ingestion.extractors.postgres import INCREMENTAL_TABLES
from ingestion.utils.postgres.schemas import POSTGRES_SCHEMAS
from ingestion.utils.common.s3_storage import verify_uploaded_parquet
from ingestion.utils.common.storage_paths import build_postgres_batch_keys, build_s3_batch_keys


def build_postgres_manifest(
    *,
    table_name: str,
    batch_id: str,
    ingested_at: datetime,
    bucket: str,
    file_info: dict[str, str | int],
    upload_result: dict[str, str | None],
    extraction_type: str = "full",
    lower: datetime | None = None,
    upper: datetime | None = None,
) -> dict:
    """Build a candidate manifest for a verified PostgreSQL batch."""
    if extraction_type not in {"full", "incremental"}:
        raise ValueError("Unsupported extraction type")

    for bound in (lower, upper):
        if bound is not None and bound.utcoffset() is None:
            raise ValueError("Bounds must be timezone-aware")

    if extraction_type == "incremental":
        if table_name not in INCREMENTAL_TABLES:
            raise ValueError("Unsupported incremental dataset")

        if lower is None or upper is None or lower >= upper:
            raise ValueError("Invalid incremental bounds")

    elif lower is not None or (
        upper is not None and table_name not in INCREMENTAL_TABLES
    ):
        raise ValueError("Invalid full extraction bounds")

    keys = build_postgres_batch_keys(table_name, batch_id, ingested_at)

    if not bucket.strip():
        raise ValueError("Destination bucket is required")

    version = upload_result.get("version_id")
    if not version or version == "null":
        raise ValueError("Valid object version required")

    if upload_result.get("key") != keys["data_key"]:
        raise ValueError("Unexpected batch object key")

    if file_info["file_name"] != "part-000.parquet":
        raise ValueError("Unexpected batch file name")

    if file_info["row_count"] < 0 or file_info["size_bytes"] <= 0:
        raise ValueError("Invalid file counts or size")

    if file_info["column_count"] != len(POSTGRES_SCHEMAS[table_name]) + 5:
        raise ValueError("Unexpected raw column count")

    sha256 = file_info["sha256"]
    if not isinstance(sha256, str) or len(bytes.fromhex(sha256)) != 32:
        raise ValueError("Invalid file checksum")

    return {
        "manifest_version": 1,
        "status": "committed",
        "source_system": "postgresql",
        "source_schema": "cde_capstone_project",
        "source_table": table_name,
        "batch_id": str(UUID(batch_id)),
        "ingested_at": ingested_at.astimezone(timezone.utc).isoformat(),
        "extraction_type": extraction_type,
        "watermark": {
            "lower": lower.astimezone(timezone.utc).isoformat()
            if lower is not None else None,
            "upper": upper.astimezone(timezone.utc).isoformat()
            if upper is not None else None,
        },
        "row_count": file_info["row_count"],
        "file_count": 1,
        "files": [{
            "bucket": bucket,
            "key": keys["data_key"],
            "version_id": version,
            "row_count": file_info["row_count"],
            "column_count": file_info["column_count"],
            "size_bytes": file_info["size_bytes"],
            "sha256": sha256,
        }],
    }

build_full_postgres_manifest = build_postgres_manifest


def _manifest_batch_keys(manifest: dict) -> dict[str, str]:
    ingested_at = datetime.fromisoformat(manifest["ingested_at"])
    if manifest["source_system"] == "postgresql":
        return build_postgres_batch_keys(
            manifest["source_table"], manifest["batch_id"], ingested_at
        )
    if manifest["source_system"] == "google_sheets":
        from ingestion.utils.common.storage_paths import build_google_sheets_batch_keys

        return build_google_sheets_batch_keys(
            manifest["source_table"], manifest["batch_id"], ingested_at
        )
    if manifest["source_system"] == "s3":
        return build_s3_batch_keys(
            manifest["source_table"], manifest["batch_id"], ingested_at,
            manifest["source_object"]["partition_date"],
        )
    raise ValueError("Unsupported manifest source system")


def publish_manifest(s3, *, bucket: str, manifest: dict) -> dict[str, str]:
    """Conditionally publish and read back a validated batch manifest."""
    if manifest.get("status") != "committed":
        raise ValueError("Manifest must describe a committed batch")

    keys = _manifest_batch_keys(manifest)
    key = keys["manifest_key"]

    payload = json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    digest = hashlib.sha256(payload)
    checksum = base64.b64encode(digest.digest()).decode("ascii")

    try:
        result = s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload,
            ContentType="application/json",
            ChecksumSHA256=checksum,
            IfNoneMatch="*",
        )
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status == 412:
            raise FileExistsError("Manifest exists; reconcile batch") from None
        raise RuntimeError("Manifest publication uncertain; reconcile batch") from None
    except BotoCoreError:
        raise RuntimeError("Manifest publication uncertain; reconcile batch") from None

    version = result.get("VersionId")
    if not version or version == "null":
        raise RuntimeError("Manifest version missing; reconcile batch")

    try:
        response = s3.get_object(Bucket=bucket, Key=key, VersionId=version)
        with closing(response["Body"]) as body:
            stored = body.read()
    except (ClientError, BotoCoreError):
        raise RuntimeError("Manifest read-back failed; reconcile batch") from None

    if response.get("VersionId") != version or stored != payload:
        raise RuntimeError("Manifest read-back mismatch; reconcile batch")

    return {"key": key, "version_id": version, "sha256": digest.hexdigest()}

def reconcile_manifest(s3, *, bucket: str, manifest: dict) -> dict[str, str]:
    """Recover a matching previously published full or incremental batch."""
    if manifest.get("status") != "committed":
        raise ValueError("Expected a committed manifest")

    keys = _manifest_batch_keys(manifest)
    key = keys["manifest_key"]
    payload = json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")

    if manifest["file_count"] != 1 or len(manifest["files"]) != 1:
        raise ValueError("Expected exactly one batch file")

    file = manifest["files"][0]
    if file["bucket"] != bucket or file["key"] != keys["data_key"]:
        raise ValueError("Unexpected batch file location")

    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        with closing(response["Body"]) as body:
            stored = body.read()
    except (ClientError, BotoCoreError):
        raise RuntimeError("Manifest recovery unresolved") from None

    version = response.get("VersionId")
    if not version or version == "null":
        raise RuntimeError("Recovered manifest version missing")

    if stored != payload:
        raise ValueError("Existing manifest conflicts with expected batch")

    verify_uploaded_parquet(
        s3,
        bucket=bucket,
        key=file["key"],
        version_id=file["version_id"],
        size_bytes=file["size_bytes"],
        sha256=file["sha256"],
    )

    return {
        "key": key,
        "version_id": version,
        "sha256": hashlib.sha256(payload).hexdigest(),
    }
