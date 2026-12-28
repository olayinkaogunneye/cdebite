"""Publish a prepared Google Sheets snapshot using shared S3 safeguards."""
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from ingestion.utils.common.manifest import publish_manifest, reconcile_manifest
from ingestion.utils.common.s3_storage import (
    reconcile_parquet, upload_parquet, verify_uploaded_parquet,
)
from ingestion.utils.common.storage_paths import build_google_sheets_batch_keys
from ingestion.utils.google_sheets.schemas import SHEET_SCHEMAS


def publish_google_sheets_batch(
    s3, *, bucket: str, dataset: str, batch_id: str, ingested_at: datetime,
    path: Path, file_info: dict, source: dict,
) -> dict:
    """Verify one full snapshot before committing its manifest."""
    keys = build_google_sheets_batch_keys(dataset, batch_id, ingested_at)
    width = len(SHEET_SCHEMAS[dataset])
    if (
        not bucket.strip()
        or source["spreadsheet_title"] != dataset
        or source["worksheet"] != "Sheet1"
        or source["timezone"] != "Africa/Lagos"
        or source["value_render_option"] != "UNFORMATTED_VALUE"
        or source["date_time_render_option"] != "SERIAL_NUMBER"
        or source["column_count"] != width
        or source["row_count"] != file_info["row_count"]
        or source["row_count"] < 0
        or file_info["column_count"] != width + 5
        or file_info["file_name"] != "part-000.parquet"
        or path.name != file_info["file_name"]
        or path.stat().st_size != file_info["size_bytes"]
        or file_info["size_bytes"] <= 0
        or len(bytes.fromhex(file_info["sha256"])) != 32
    ):
        raise ValueError("Invalid Google Sheets snapshot or source metadata")
    provenance = {name: source[name] for name in (
        "spreadsheet_title", "worksheet", "timezone", "locale",
        "value_render_option", "date_time_render_option", "row_count",
        "column_count", "blank_rows_skipped",
    )}
    location = {"bucket": bucket, "key": keys["data_key"]}
    integrity = {"size_bytes": file_info["size_bytes"], "sha256": file_info["sha256"]}
    try:
        uploaded = upload_parquet(s3, **location, path=path, sha256=file_info["sha256"])
    except (FileExistsError, RuntimeError):
        uploaded = reconcile_parquet(s3, **location, **integrity)
    else:
        verify_uploaded_parquet(s3, **location, **integrity, version_id=uploaded["version_id"])
    if uploaded["key"] != keys["data_key"] or uploaded["version_id"] in (None, "", "null"):
        raise ValueError("Invalid Google Sheets upload receipt")

    manifest = {
        "manifest_version": 1, "status": "committed",
        "source_system": "google_sheets", "source_table": dataset,
        "source_sheet": provenance,
        "batch_id": str(UUID(batch_id)),
        "ingested_at": ingested_at.astimezone(timezone.utc).isoformat(),
        "extraction_type": "full", "watermark": {"lower": None, "upper": None},
        "row_count": file_info["row_count"], "file_count": 1,
        "files": [{
            **location, **integrity, "version_id": uploaded["version_id"],
            "row_count": file_info["row_count"], "column_count": file_info["column_count"],
        }],
    }
    try:
        receipt = publish_manifest(s3, bucket=bucket, manifest=manifest)
    except (FileExistsError, RuntimeError):
        receipt = reconcile_manifest(s3, bucket=bucket, manifest=manifest)
    return {"manifest": manifest, "publication": receipt}
