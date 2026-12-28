"""Read-only acceptance check for both actual PostgreSQL ingestion runs."""
import hashlib
import json
from contextlib import closing
from datetime import datetime, timedelta

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.extractors.postgres import INCREMENTAL_TABLES
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.postgres.schemas import POSTGRES_SCHEMAS
from ingestion.utils.common.s3_storage import verify_uploaded_parquet
from ingestion.utils.common.storage_paths import build_postgres_batch_keys

# Actual first and second run evidence: (rows, bytes, batch ID).
EXPECTED = {
    "users": [(2000, 201145, "c679ee7b-5294-4f0d-b74a-7001582089be"), (0, 2309, "4afba1c7-9d74-4c6c-9fb4-5a3e14ddec61")],
    "restaurants": [(120, 17078, "5296b49f-65b8-40cf-bf0e-92981f5fc7da"), (0, 2879, "1033e5ab-f727-495d-b66e-c6211b511a42")],
    "couriers": [(150, 15040, "f516bc9a-1168-4aa7-ab98-1a95b2fc3412"), (150, 15040, "ba557d4c-f08a-45a8-baee-cc10e757c7dd")],
    "orders": [(15500, 1694109, "8650943b-5290-46ed-9919-75aef887b540"), (0, 4230, "45050854-c187-4e70-9a31-82c417551763")],
    "order_items": [(38754, 2408795, "ace6f448-5e8f-442f-84c3-6e3f191ef3c4"), (38754, 2408795, "116b095f-6998-472f-aaba-98d4cb8a8445")],
    "payments": [(17327, 1877063, "1e7c6c32-566c-4fba-b159-efbcd5017709"), (0, 2722, "92b7fa95-b8bb-461e-8a17-ab32d650a47b")],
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


def versions(prefix):
    result = []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
        assert not page.get("DeleteMarkers"), "Unexpected delete marker"
        result.extend(page.get("Versions", []))
    return result


def timestamp(value):
    stamp = datetime.fromisoformat(value)
    assert stamp.utcoffset() is not None
    return stamp


def check_batch(name, index, evidence):
    count, size, batch_id = evidence
    mode = "incremental" if index == 1 and name in INCREMENTAL_TABLES else "full"
    key = f"manifests/postgresql/{name}/ingest_date=2026-12-17/batch_id={batch_id}.json"
    payload, version = get_bytes(key)
    manifest = json.loads(payload)
    stamp = timestamp(manifest["ingested_at"])
    keys = build_postgres_batch_keys(name, batch_id, stamp)
    assert key == keys["manifest_key"]
    assert manifest["manifest_version"] == 1 and manifest["status"] == "committed"
    assert manifest["source_system"] == "postgresql" and manifest["source_schema"] == "cde_capstone_project"
    assert manifest["source_table"] == name and manifest["batch_id"] == batch_id
    assert manifest["extraction_type"] == mode and manifest["row_count"] == count
    assert manifest["file_count"] == len(manifest["files"]) == 1
    file = manifest["files"][0]
    assert file["bucket"] == bucket and file["key"] == keys["data_key"]
    assert file["row_count"] == count and file["size_bytes"] == size
    verify_uploaded_parquet(s3, bucket=bucket, key=file["key"], version_id=file["version_id"], size_bytes=size, sha256=file["sha256"])
    data, _ = get_bytes(file["key"], file["version_id"])
    assert len(data) == size and hashlib.sha256(data).hexdigest() == file["sha256"]
    table = pq.read_table(pa.BufferReader(data))
    schema = add_ingestion_metadata(pa.Table.from_batches([], schema=POSTGRES_SCHEMAS[name]), source_system="postgresql", source_table=name, batch_id=batch_id, ingested_at=stamp, extraction_type=mode).schema
    assert table.schema.equals(schema, check_metadata=True)
    assert table.num_rows == count
    assert table.num_columns == file["column_count"] == len(POSTGRES_SCHEMAS[name]) + 5
    for column, value in {"_source_system": "postgresql", "_source_table": name, "_batch_id": batch_id, "_ingested_at": stamp, "_extraction_type": mode}.items():
        assert table[column].unique().to_pylist() == ([value] if count else [])
    return manifest, key, version


def check_state(name, item, batch):
    manifest, key, version = batch
    data, _ = get_bytes(item["Key"], item["VersionId"])
    state = json.loads(data)
    assert state["state_version"] == 1 and state["source_system"] == "postgresql"
    assert state["source_table"] == name and state["batch_id"] == manifest["batch_id"]
    assert state["upper"] == manifest["watermark"]["upper"]
    assert state["manifest_key"] == key and state["manifest_version_id"] == version


expected_data = set()
expected_manifests = set()
expected_state = set()
state_versions = versions("state/postgresql/")
for name, evidence in EXPECTED.items():
    try:
        first, second = [check_batch(name, index, record) for index, record in enumerate(evidence)]
        for manifest, key, version in (first, second):
            file = manifest["files"][0]
            expected_data.add((file["key"], file["version_id"]))
            expected_manifests.add((key, version))
        old = first[0]["watermark"]
        new = second[0]["watermark"]
        assert old["lower"] is None
        state_key = f"state/postgresql/{name}.json"
        items = [item for item in state_versions if item["Key"] == state_key]
        if name in INCREMENTAL_TABLES:
            assert timestamp(new["lower"]) == timestamp(old["upper"]) - timedelta(minutes=5)
            assert timestamp(new["upper"]) > timestamp(old["upper"])
            assert len(items) == 2
            latest = [item for item in items if item["IsLatest"]]
            prior = [item for item in items if not item["IsLatest"]]
            assert len(latest) == len(prior) == 1
            check_state(name, prior[0], first)
            check_state(name, latest[0], second)
            expected_state.add(state_key)
            print(f"{name}: incremental | {evidence[1][0]} rows | watermark advanced: OK")
        else:
            assert old == new == {"lower": None, "upper": None}
            assert not items
            print(f"{name}: full | {evidence[1][0]} rows | snapshot history: OK")
    except Exception:
        raise RuntimeError(f"Second-run reconciliation failed: {name}") from None

for prefix, expected in (("postgresql/", expected_data), ("manifests/postgresql/", expected_manifests)):
    items = versions(prefix)
    assert len(items) == len(expected) == 12
    assert all(item["IsLatest"] for item in items)
    assert {(item["Key"], item["VersionId"]) for item in items} == expected
assert len(state_versions) == 8
assert {item["Key"] for item in state_versions if item["IsLatest"]} == expected_state
assert len(expected_state) == 4
print("Parquet files: 12")
print("Committed manifests: 12")
print("Current watermarks: 4 (8 versions)")
print("Current objects: 28 | total object versions: 32")
print("Both ingestion runs reconciled: OK")
