from datetime import datetime, timezone
from uuid import UUID

from ingestion.extractors.postgres import ALLOWED_TABLES


def build_postgres_batch_keys(
    table_name: str,
    batch_id: str,
    ingested_at: datetime,
) -> dict[str, str]:
    """Build raw data and manifest object keys for a PostgreSQL batch."""
    if table_name not in ALLOWED_TABLES:
        raise ValueError("Unsupported PostgreSQL source table")

    if ingested_at.utcoffset() is None:
        raise ValueError("Ingestion timestamp must be timezone-aware")

    batch_id = str(UUID(batch_id))
    ingest_date = ingested_at.astimezone(timezone.utc).date().isoformat()
    prefix = f"postgresql/{table_name}/ingest_date={ingest_date}"

    return {
        "data_key": f"{prefix}/batch_id={batch_id}/part-000.parquet",
        "manifest_key": f"manifests/{prefix}/batch_id={batch_id}.json",
    }


def build_google_sheets_batch_keys(
    dataset: str, batch_id: str, ingested_at: datetime,
) -> dict[str, str]:
    """Use one UTC ingestion partition per Google Sheets snapshot."""
    from ingestion.utils.google_sheets.connection import DATASETS

    if dataset not in DATASETS or ingested_at.utcoffset() is None:
        raise ValueError("Invalid Google Sheets dataset or ingestion time")
    batch_id = str(UUID(batch_id))
    day = ingested_at.astimezone(timezone.utc).date().isoformat()
    prefix = f"google_sheets/{dataset}/ingest_date={day}"
    return {
        "data_key": f"{prefix}/batch_id={batch_id}/part-000.parquet",
        "manifest_key": f"manifests/{prefix}/batch_id={batch_id}.json",
    }


def build_s3_batch_keys(
    dataset: str, batch_id: str, ingested_at: datetime, partition_date: str
) -> dict[str, str]:
    """Preserve the source partition and distinguish separate ingestion batches."""
    from datetime import date

    if dataset not in {"app_events", "driver_gps_pings"}:
        raise ValueError("Unsupported S3 source dataset")
    if ingested_at.utcoffset() is None:
        raise ValueError("Ingestion timestamp must be timezone-aware")
    partition = date.fromisoformat(partition_date)
    if partition.isoformat() != partition_date:
        raise ValueError("Expected ISO partition date")
    batch_id = str(UUID(batch_id))
    ingest_date = ingested_at.astimezone(timezone.utc).date().isoformat()
    prefix = (
        f"s3/{dataset}/year={partition.year:04d}/month={partition.month:02d}/"
        f"day={partition.day:02d}/ingest_date={ingest_date}"
    )
    return {
        "data_key": f"{prefix}/batch_id={batch_id}/part-000.parquet",
        "manifest_key": f"manifests/{prefix}/batch_id={batch_id}.json",
    }
