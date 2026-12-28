"""Read-only acceptance check for the six initial batches of 17 Dec 2026."""
import hashlib
import json
from contextlib import closing
from datetime import datetime

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.extractors.postgres import INCREMENTAL_TABLES
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.postgres.schemas import POSTGRES_SCHEMAS
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.common.s3_storage import verify_uploaded_parquet
from ingestion.utils.common.storage_paths import build_postgres_batch_keys

EXPECTED = {
    "users": (2000, 201145, "c679ee7b-5294-4f0d-b74a-7001582089be"),
    "restaurants": (120, 17078, "5296b49f-65b8-40cf-bf0e-92981f5fc7da"),
    "couriers": (150, 15040, "f516bc9a-1168-4aa7-ab98-1a95b2fc3412"),
    "orders": (15500, 1694109, "8650943b-5290-46ed-9919-75aef887b540"),
    "order_items": (38754, 2408795, "ace6f448-5e8f-442f-84c3-6e3f191ef3c4"),
    "payments": (17327, 1877063, "1e7c6c32-566c-4fba-b159-efbcd5017709"),
}

config = load_ingestion_config()
bucket = config["RAW_BUCKET"]
assert bucket == "olayinka-cdebite-raw"
s3 = boto3.client("s3", region_name=config["AWS_DEST_REGION"])


def get_bytes(key, version=None):
    args = {"Bucket": bucket, "Key": key}
    if version is not None:
        args["VersionId"] = version
    response = s3.get_object(**args)
    with closing(response["Body"]) as body:
        data = body.read()
    assert response.get("VersionId") not in (None, "", "null")
    if version is not None:
        assert response["VersionId"] == version
    return data, response["VersionId"]


def list_keys(prefix):
    return {
        item["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix
        )
        for item in page.get("Contents", [])
    }


expected_data = set()
expected_manifests = set()
expected_state = set()
total = 0
for name, (count, size, batch_id) in EXPECTED.items():
    try:
        day = "2026-12-17"
        manifest_key = f"manifests/postgresql/{name}/ingest_date={day}/batch_id={batch_id}.json"
        payload, manifest_version = get_bytes(manifest_key)
        manifest = json.loads(payload)
        stamp = datetime.fromisoformat(manifest["ingested_at"])
        keys = build_postgres_batch_keys(name, batch_id, stamp)
        assert keys["manifest_key"] == manifest_key
        assert manifest["manifest_version"] == 1
        assert manifest["status"] == "committed"
        assert manifest["source_system"] == "postgresql"
        assert manifest["source_schema"] == "cde_capstone_project"
        assert manifest["source_table"] == name
        assert manifest["batch_id"] == batch_id
        assert manifest["extraction_type"] == "full"
        assert manifest["row_count"] == count
        assert manifest["file_count"] == len(manifest["files"]) == 1
        file = manifest["files"][0]
        assert file["bucket"] == bucket and file["key"] == keys["data_key"]
        assert file["row_count"] == count and file["size_bytes"] == size
        verify_uploaded_parquet(s3, bucket=bucket, key=file["key"],
                                version_id=file["version_id"], size_bytes=size,
                                sha256=file["sha256"])
        data, _ = get_bytes(file["key"], file["version_id"])
        assert len(data) == size
        assert hashlib.sha256(data).hexdigest() == file["sha256"]
        table = pq.read_table(pa.BufferReader(data))
        expected_schema = add_ingestion_metadata(
            pa.Table.from_batches([], schema=POSTGRES_SCHEMAS[name]),
            source_system="postgresql", source_table=name, batch_id=batch_id,
            ingested_at=stamp, extraction_type="full",
        ).schema
        assert table.schema.equals(expected_schema, check_metadata=True)
        assert table.num_rows == count
        assert table.num_columns == file["column_count"] == len(POSTGRES_SCHEMAS[name]) + 5
        for column, value in {
            "_source_system": "postgresql", "_source_table": name,
            "_batch_id": batch_id, "_ingested_at": stamp,
            "_extraction_type": "full",
        }.items():
            assert table[column].unique().to_pylist() == [value]
        bounds = manifest["watermark"]
        assert bounds["lower"] is None
        if name in INCREMENTAL_TABLES:
            assert datetime.fromisoformat(bounds["upper"]).utcoffset() is not None
            state_key = f"state/postgresql/{name}.json"
            state = json.loads(get_bytes(state_key)[0])
            assert state["state_version"] == 1
            assert state["source_system"] == "postgresql" and state["source_table"] == name
            assert state["batch_id"] == batch_id
            assert state["upper"] == bounds["upper"]
            assert state["manifest_key"] == manifest_key
            assert state["manifest_version_id"] == manifest_version
            expected_state.add(state_key)
        else:
            assert bounds["upper"] is None
        expected_data.add(file["key"])
        expected_manifests.add(manifest_key)
        total += count
        print(f"{name}: {count} rows | {table.num_columns} columns | reconciliation OK")
        del data, table
    except Exception:
        raise RuntimeError(f"Initial load reconciliation failed: {name}") from None

assert list_keys("postgresql/") == expected_data
assert list_keys("manifests/postgresql/") == expected_manifests
assert list_keys("state/postgresql/") == expected_state
assert total == 73851
print("Parquet files:", len(expected_data))
print("Committed manifests:", len(expected_manifests))
print("Current watermarks:", len(expected_state))
print("Total reconciled rows:", total)
print("Initial load reconciliation: OK")
