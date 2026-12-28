import hashlib
import logging
import re
from contextlib import closing
from datetime import date, timezone

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)
SOURCE_BUCKET = "cde-capstone-project"

APP_EVENTS_SCHEMA = pa.schema([
    ("event_id", pa.large_string()),
    ("session_id", pa.large_string()),
    ("user_id", pa.large_string()),
    ("order_id", pa.large_string()),
    ("restaurant_id", pa.large_string()),
    ("event_name", pa.large_string()),
    ("event_timestamp", pa.timestamp("us", tz="UTC")),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
    ("promo_code", pa.large_string()),
    ("device_platform", pa.large_string()),
    ("app_version", pa.large_string()),
    ("city", pa.large_string()),
    ("event_properties", pa.large_string()),
])

DRIVER_GPS_PINGS_SCHEMA = pa.schema([
    ("ping_id", pa.large_string()),
    ("courier_id", pa.large_string()),
    ("order_id", pa.large_string()),
    ("ping_timestamp", pa.timestamp("us", tz="UTC")),
    ("received_at", pa.timestamp("us", tz="UTC")),
    ("latitude", pa.float64()),
    ("longitude", pa.float64()),
    ("speed_kmh", pa.float64()),
    ("heading_deg", pa.float64()),
    ("accuracy_m", pa.float64()),
    ("courier_status", pa.large_string()),
    ("battery_pct", pa.int64()),
])

S3_SCHEMAS = {
    "app_events": APP_EVENTS_SCHEMA,
    "driver_gps_pings": DRIVER_GPS_PINGS_SCHEMA,
}


def _partition_date(dataset: str, key: str) -> str:
    if dataset not in S3_SCHEMAS:
        raise ValueError("Unsupported S3 source dataset")

    match = re.fullmatch(
        rf"cdebite/{re.escape(dataset)}/year=(\d{{4}})/month=(\d{{2}})/day=(\d{{2}})/[^/]+\.parquet",
        key,
    )
    if match is None:
        raise ValueError(f"Unexpected source partition path: {key}")

    return date(*map(int, match.groups())).isoformat()


def list_source_objects(s3, dataset: str) -> list[dict]:
    """List all current Parquet objects, including older partitions."""
    if dataset not in S3_SCHEMAS:
        raise ValueError("Unsupported S3 source dataset")

    objects = []
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=SOURCE_BUCKET, Prefix=f"cdebite/{dataset}/"
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue
            if not obj.get("ETag") or obj["Size"] <= 0:
                raise ValueError(f"Invalid source object metadata: {key}")
            objects.append({
                "key": key,
                "etag": obj["ETag"],
                "size_bytes": obj["Size"],
                "last_modified": obj["LastModified"].astimezone(timezone.utc).isoformat(),
                "partition_date": _partition_date(dataset, key),
            })

    return sorted(objects, key=lambda obj: obj["key"])


def extract_s3_object(s3, dataset: str, obj: dict) -> tuple[pa.Table, dict]:
    """Read one listed object, validate its identity and decode its schema."""
    key = obj["key"]
    if _partition_date(dataset, key) != obj["partition_date"]:
        raise ValueError("Source partition does not match object key")

    response = s3.get_object(Bucket=SOURCE_BUCKET, Key=key, IfMatch=obj["etag"])
    with closing(response["Body"]) as body:
        data = body.read()

    if (
        response["ETag"] != obj["etag"]
        or len(data) != response["ContentLength"]
        or len(data) != obj["size_bytes"]
        or response["LastModified"].astimezone(timezone.utc).isoformat() != obj["last_modified"]
    ):
        raise ValueError(f"Source object changed during extraction: {key}")

    parquet = pq.ParquetFile(pa.BufferReader(data))
    if not parquet.schema_arrow.equals(S3_SCHEMAS[dataset], check_metadata=False):
        raise ValueError(f"Unexpected source schema: {key}")

    table = parquet.read()
    if table.num_rows != parquet.metadata.num_rows:
        raise ValueError(f"Source row count mismatch: {key}")

    provenance = {
        **obj,
        "bucket": SOURCE_BUCKET,
        "version_id": response.get("VersionId"),
        "sha256": hashlib.sha256(data).hexdigest(),
        "row_count": table.num_rows,
    }
    logger.info("S3 source decoded: %s | %d rows", key, table.num_rows)
    return table, provenance
