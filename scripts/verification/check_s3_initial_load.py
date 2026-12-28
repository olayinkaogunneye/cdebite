"""Read-only reconciliation of the two initial CDEBite S3 source datasets."""
import hashlib
import json
from collections import Counter
from contextlib import closing
from datetime import datetime

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.extractors.s3 import S3_SCHEMAS, SOURCE_BUCKET, list_source_objects
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.common.storage_paths import build_s3_batch_keys
from ingestion.utils.s3.object_state import IDENTITY_FIELDS, load_object_state

EXPECTED = {
    "app_events": (77490, 6731213),
    "driver_gps_pings": (80073, 7471147),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def main():
    config = load_ingestion_config()
    bucket = config["RAW_BUCKET"]
    require(bucket == "olayinka-cdebite-raw", "Unexpected destination bucket")
    source = boto3.client("s3", region_name=config["AWS_SOURCE_REGION"])
    dest = boto3.client("s3", region_name=config["AWS_DEST_REGION"])
    require(dest.get_bucket_versioning(Bucket=bucket).get("Status") == "Enabled",
            "Destination versioning is not enabled")

    def get_bytes(key, version):
        require(version not in (None, "", "null"), f"Missing version: {key}")
        response = dest.get_object(Bucket=bucket, Key=key, VersionId=version)
        with closing(response["Body"]) as body:
            data = body.read()
        require(response.get("VersionId") == version, f"Wrong version: {key}")
        require(len(data) == response["ContentLength"], f"Incomplete read: {key}")
        return data

    data_versions = {}
    manifest_versions = {}
    expected_state = set()
    total_rows = 0
    total_bytes = 0

    for dataset, (expected_rows, expected_source_bytes) in EXPECTED.items():
        state = load_object_state(dest, bucket=bucket, dataset=dataset)
        require(state is not None, f"Missing state: {dataset}")
        entries = state["objects"]
        inventory = {obj["key"]: obj for obj in list_source_objects(source, dataset)}
        expected_keys = {
            f"cdebite/{dataset}/year=2026/month=10/day={day:02d}/part-000.snappy.parquet"
            for day in range(1, 32)
        }
        require(set(entries) == set(inventory) == expected_keys,
                f"Source/state inventory differs from initial baseline: {dataset}")
        require(sum(obj["size_bytes"] for obj in inventory.values()) == expected_source_bytes,
                f"Source size differs from initial baseline: {dataset}")
        rows = 0
        for key in sorted(entries):
            entry = entries[key]
            current = inventory[key]
            require(all(entry[field] == current[field] for field in IDENTITY_FIELDS),
                    f"Source object identity differs: {key}")
            manifest_key = entry["manifest_key"]
            manifest_version = entry["manifest_version_id"]
            payload = get_bytes(manifest_key, manifest_version)
            require(hashlib.sha256(payload).hexdigest() == entry["manifest_sha256"],
                    f"Manifest checksum mismatch: {key}")
            manifest = json.loads(payload)
            require(manifest["manifest_version"] == 1 and manifest["status"] == "committed"
                    and manifest["source_system"] == "s3" and manifest["source_table"] == dataset
                    and manifest["extraction_type"] == "full"
                    and manifest["watermark"] == {"lower": None, "upper": None},
                    f"Invalid initial manifest: {key}")
            provenance = manifest["source_object"]
            require(provenance == {k: v for k, v in entry.items() if k not in {
                "manifest_key", "manifest_version_id", "manifest_sha256"
            }}, f"State/manifest provenance mismatch: {key}")
            require(provenance["bucket"] == SOURCE_BUCKET and provenance["key"] == key
                    and len(bytes.fromhex(provenance["sha256"])) == 32,
                    f"Invalid source provenance: {key}")
            stamp = datetime.fromisoformat(manifest["ingested_at"])
            batch_id = manifest["batch_id"]
            keys = build_s3_batch_keys(dataset, batch_id, stamp, provenance["partition_date"])
            require(manifest_key == keys["manifest_key"] and manifest_key not in manifest_versions,
                    f"Unexpected or duplicate manifest: {key}")
            require(manifest["file_count"] == len(manifest["files"]) == 1,
                    f"Unexpected file count: {key}")
            file = manifest["files"][0]
            count = manifest["row_count"]
            require(file["bucket"] == bucket and file["key"] == keys["data_key"]
                    and file["key"] not in data_versions
                    and count == file["row_count"] == provenance["row_count"],
                    f"Manifest file reference or count mismatch: {key}")
            data = get_bytes(file["key"], file["version_id"])
            require(len(data) == file["size_bytes"]
                    and hashlib.sha256(data).hexdigest() == file["sha256"],
                    f"Destination size/checksum mismatch: {key}")
            table = pq.ParquetFile(pa.BufferReader(data)).read()
            expected_schema = add_ingestion_metadata(
                pa.Table.from_batches([], schema=S3_SCHEMAS[dataset]),
                source_system="s3", source_table=dataset, batch_id=batch_id,
                ingested_at=stamp, extraction_type="full",
            ).schema
            require(table.schema.equals(expected_schema, check_metadata=False)
                    and table.num_rows == count
                    and table.num_columns == file["column_count"] == len(expected_schema),
                    f"Destination schema or row count mismatch: {key}")
            for column, value in {
                "_source_system": "s3", "_source_table": dataset, "_batch_id": batch_id,
                "_ingested_at": stamp, "_extraction_type": "full",
            }.items():
                require(table[column].unique().to_pylist() == ([value] if count else []),
                        f"Invalid batch metadata: {key} ({column})")
            data_versions[file["key"]] = file["version_id"]
            manifest_versions[manifest_key] = manifest_version
            rows += count
            total_bytes += len(data)
        require(rows == expected_rows, f"Row count differs from discovery: {dataset}: {rows}")
        total_rows += rows
        expected_state.add(f"state/s3/{dataset}.json")
        print(f"{dataset}: {len(entries)} files | {rows} rows | "
              f"{len(S3_SCHEMAS[dataset]) + 5} columns | reconciliation OK")

    counts = {}
    current_counts = {}
    for prefix in ("s3/", "manifests/s3/", "state/s3/"):
        versions = []
        for page in dest.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
            require(not page.get("DeleteMarkers"), f"Unexpected delete marker: {prefix}")
            versions.extend(page.get("Versions", []))
        latest = {obj["Key"]: obj["VersionId"] for obj in versions if obj["IsLatest"]}
        if prefix == "state/s3/":
            require(set(latest) == expected_state, "Unexpected current state keys")
            require(Counter(obj["Key"] for obj in versions) == {key: 31 for key in expected_state},
                    "Unexpected state version counts")
        else:
            expected = data_versions if prefix == "s3/" else manifest_versions
            require(latest == expected and len(versions) == len(expected),
                    f"Unexpected object keys or versions: {prefix}")
        counts[prefix] = len(versions)
        current_counts[prefix] = len(latest)

    print("Parquet files:", len(data_versions))
    print("Committed manifests:", len(manifest_versions))
    print(f"Current state files: {current_counts['state/s3/']} ({counts['state/s3/']} versions)")
    print(f"Current objects: {sum(current_counts.values())} | total object versions: {sum(counts.values())}")
    print("Total reconciled rows:", total_rows)
    print("Total destination Parquet bytes:", total_bytes)
    print("S3 initial load reconciliation: OK")


if __name__ == "__main__":
    main()
