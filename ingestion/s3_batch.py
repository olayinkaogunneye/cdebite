from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from ingestion.extractors.s3 import S3_SCHEMAS, SOURCE_BUCKET, _partition_date
from ingestion.utils.common.manifest import publish_manifest, reconcile_manifest
from ingestion.utils.common.s3_storage import reconcile_parquet, upload_parquet, verify_uploaded_parquet
from ingestion.utils.common.storage_paths import build_s3_batch_keys


def publish_s3_batch(
    s3, *, bucket: str, dataset: str, batch_id: str,
    ingested_at: datetime, path: Path, file_info: dict,
    source: dict, extraction_type: str,
) -> dict:
    """Commit one validated source object as an immutable raw batch."""
    if extraction_type not in {"full", "incremental"}:
        raise ValueError("Unsupported extraction type")
    if dataset not in S3_SCHEMAS or not bucket.strip() or bucket == SOURCE_BUCKET:
        raise ValueError("Invalid dataset or destination bucket")
    if (
        source["bucket"] != SOURCE_BUCKET
        or _partition_date(dataset, source["key"]) != source["partition_date"]
        or not source["etag"] or source["size_bytes"] <= 0
        or datetime.fromisoformat(source["last_modified"]).utcoffset() is None
        or len(bytes.fromhex(source["sha256"])) != 32
    ):
        raise ValueError("Invalid source object provenance")
    if (
        file_info["file_name"] != "part-000.parquet"
        or file_info["row_count"] != source["row_count"]
        or file_info["row_count"] < 0
        or file_info["column_count"] != len(S3_SCHEMAS[dataset]) + 5
        or file_info["size_bytes"] <= 0
        or len(bytes.fromhex(file_info["sha256"])) != 32
    ):
        raise ValueError("Invalid prepared S3 batch file")

    keys = build_s3_batch_keys(
        dataset, batch_id, ingested_at, source["partition_date"]
    )
    try:
        uploaded = upload_parquet(
            s3, bucket=bucket, key=keys["data_key"], path=path,
            sha256=file_info["sha256"],
        )
    except (FileExistsError, RuntimeError):
        uploaded = reconcile_parquet(
            s3, bucket=bucket, key=keys["data_key"],
            size_bytes=file_info["size_bytes"], sha256=file_info["sha256"],
        )
    else:
        verify_uploaded_parquet(
            s3, bucket=bucket, key=keys["data_key"],
            version_id=uploaded["version_id"],
            size_bytes=file_info["size_bytes"], sha256=file_info["sha256"],
        )
    if uploaded["key"] != keys["data_key"]:
        raise ValueError("Unexpected destination object key")

    manifest = {
        "manifest_version": 1,
        "status": "committed",
        "source_system": "s3",
        "source_table": dataset,
        "batch_id": str(UUID(batch_id)),
        "ingested_at": ingested_at.astimezone(timezone.utc).isoformat(),
        "extraction_type": extraction_type,
        "watermark": {"lower": None, "upper": None},
        "source_object": dict(source),
        "row_count": file_info["row_count"],
        "file_count": 1,
        "files": [{
            "bucket": bucket,
            "key": keys["data_key"],
            "version_id": uploaded["version_id"],
            "row_count": file_info["row_count"],
            "column_count": file_info["column_count"],
            "size_bytes": file_info["size_bytes"],
            "sha256": file_info["sha256"],
        }],
    }
    try:
        receipt = publish_manifest(s3, bucket=bucket, manifest=manifest)
    except (FileExistsError, RuntimeError):
        receipt = reconcile_manifest(s3, bucket=bucket, manifest=manifest)
    return {"manifest": manifest, "publication": receipt}
