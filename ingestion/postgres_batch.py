from datetime import datetime
from pathlib import Path

from ingestion.utils.common.manifest import build_postgres_manifest, publish_manifest, reconcile_manifest
from ingestion.utils.common.s3_storage import reconcile_parquet, upload_parquet, verify_uploaded_parquet
from ingestion.utils.common.storage_paths import build_postgres_batch_keys


def publish_postgres_batch(
    s3,
    *,
    bucket: str,
    table_name: str,
    batch_id: str,
    ingested_at: datetime,
    path: Path,
    file_info: dict[str, str | int],
    extraction_type: str = "full",
    lower: datetime | None = None,
    upper: datetime | None = None,
) -> dict:
    """Publish a prepared PostgreSQL batch and recover matching prior writes."""

    keys = build_postgres_batch_keys(table_name, batch_id, ingested_at)

    try:
        uploaded = upload_parquet(
            s3, bucket=bucket, key=keys["data_key"],
            path=path, sha256=file_info["sha256"],
        )

    except (FileExistsError, RuntimeError):
        uploaded = reconcile_parquet(
            s3, bucket=bucket, key=keys["data_key"],
            size_bytes=file_info["size_bytes"],
            sha256=file_info["sha256"],
        )

    else:
        verify_uploaded_parquet(
            s3, bucket=bucket, key=keys["data_key"],
            version_id=uploaded["version_id"],
            size_bytes=file_info["size_bytes"],
            sha256=file_info["sha256"],
        )

    manifest = build_postgres_manifest(
        table_name=table_name, batch_id=batch_id,
        ingested_at=ingested_at, bucket=bucket,
        file_info=file_info, upload_result=uploaded,
        extraction_type=extraction_type,
        lower=lower,
        upper=upper,
    )

    try:
        receipt = publish_manifest(s3, bucket=bucket, manifest=manifest)

    except (FileExistsError, RuntimeError):
        receipt = reconcile_manifest(s3, bucket=bucket, manifest=manifest)

    return {"manifest": manifest, "publication": receipt}


publish_full_batch = publish_postgres_batch
