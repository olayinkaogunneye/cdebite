"""Read-only reconciliation of the four 2026-12-19 CDEBite Sheets batches."""
import base64
import hashlib
import json
from contextlib import closing
from datetime import datetime, timedelta

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.google_sheets.schemas import SHEET_SCHEMAS

BUCKET = "olayinka-cdebite-raw"
REGION = "us-west-2"
DATE = "2026-12-19"
# Batch ID, rows, source columns and file bytes from the original run log.
BATCHES = {
    "courier_shifts_incentives": ("bc9c7192-260b-4b63-8060-3121881dbf6e", 3472, 8, 53500),
    "marketing_campaigns_promos": ("bea097b2-b2fc-4251-88f3-4f16d02b4b6d", 5, 9, 4711),
    "restuarant_commission_contracts": ("325b9881-0012-4dd3-9835-6a2420a332fa", 240, 7, 12022),
    "support_refunds_disputes": ("b3d38662-c100-4c8d-b74f-448a56ae637e", 662, 6, 43377),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def inventory(s3):
    versions = {}
    pager = s3.get_paginator("list_object_versions")
    for prefix in ("google_sheets/", "manifests/google_sheets/"):
        for page in pager.paginate(Bucket=BUCKET, Prefix=prefix):
            require(not page.get("DeleteMarkers"), f"{prefix} contains delete markers")
            for obj in page.get("Versions", []):
                key = obj["Key"]
                version = obj["VersionId"]
                require(obj["IsLatest"] and key not in versions, f"Extra version for {key}")
                require(version and version != "null", f"Missing version for {key}")
                versions[key] = version
    return versions


def fetch(s3, key, version):
    obj = s3.get_object(Bucket=BUCKET, Key=key, VersionId=version, ChecksumMode="ENABLED")
    with closing(obj["Body"]) as body:
        data = body.read()
    require(obj.get("VersionId") == version, f"Version mismatch for {key}")
    require(len(data) == obj["ContentLength"], f"Length mismatch for {key}")
    digest = hashlib.sha256(data).digest()
    encoded = base64.b64encode(digest).decode("ascii")
    require(obj.get("ChecksumSHA256") == encoded, f"Missing or mismatched SHA-256 for {key}")
    return data, digest.hex()


def reconcile(s3, versions, dataset, batch, rows, width, size):
    prefix = f"google_sheets/{dataset}/ingest_date={DATE}/batch_id={batch}"
    data_key = f"{prefix}/part-000.parquet"
    manifest_key = f"manifests/{prefix}.json"
    require(data_key in versions and manifest_key in versions, f"{dataset}: missing batch")
    payload, _ = fetch(s3, manifest_key, versions[manifest_key])
    manifest = json.loads(payload)
    expected = {
        "manifest_version": 1, "status": "committed", "source_system": "google_sheets",
        "source_table": dataset, "batch_id": batch, "extraction_type": "full",
        "watermark": {"lower": None, "upper": None}, "row_count": rows, "file_count": 1,
        "source_sheet": {
            "spreadsheet_title": dataset, "worksheet": "Sheet1", "timezone": "Africa/Lagos",
            "locale": "en_US", "value_render_option": "UNFORMATTED_VALUE",
            "date_time_render_option": "SERIAL_NUMBER", "row_count": rows,
            "column_count": width, "blank_rows_skipped": 0,
        },
    }
    for field, value in expected.items():
        require(manifest.get(field) == value, f"{dataset}: manifest mismatch in {field}")
    stamp = datetime.fromisoformat(manifest["ingested_at"])
    require(stamp.utcoffset() == timedelta(0) and stamp.date().isoformat() == DATE,
            f"{dataset}: unexpected UTC ingestion date")
    data, digest = fetch(s3, data_key, versions[data_key])
    require(len(data) == size, f"{dataset}: size differs from run log")
    require(manifest["files"] == [{
        "bucket": BUCKET, "key": data_key, "version_id": versions[data_key],
        "row_count": rows, "column_count": width + 5, "size_bytes": size, "sha256": digest,
    }], f"{dataset}: manifest file reference or checksum mismatch")

    table = pq.ParquetFile(pa.BufferReader(data)).read()
    metadata = {
        "_source_system": "google_sheets", "_source_table": dataset, "_batch_id": batch,
        "_ingested_at": stamp, "_extraction_type": "full",
    }
    schema = SHEET_SCHEMAS[dataset]
    for name in metadata:
        dtype = pa.timestamp("us", tz="UTC") if name == "_ingested_at" else pa.string()
        schema = schema.append(pa.field(name, dtype, nullable=False))
    require(table.schema.equals(schema) and table.num_columns == width + 5,
            f"{dataset}: unexpected raw schema")
    require(table.num_rows == rows, f"{dataset}: row count mismatch")
    for name, value in metadata.items():
        require(all(cell == value for cell in table[name].to_pylist()),
                f"{dataset}: metadata mismatch in {name}")
    print(f"{dataset}: {table.num_rows} rows | {table.num_columns} columns | reconciliation OK")
    return table.num_rows, len(data)


def main():
    config = load_ingestion_config()
    require((config["RAW_BUCKET"], config["AWS_DEST_REGION"]) == (BUCKET, REGION),
            "Unexpected destination. Check configuration.")
    s3 = boto3.client("s3", region_name=REGION)
    versions = inventory(s3)
    require(len(versions) == 8, f"Expected 8 initial objects, found {len(versions)}")
    results = [reconcile(s3, versions, name, *args) for name, args in BATCHES.items()]
    print("Parquet files: 4 | committed manifests: 4")
    print("Total reconciled rows:", sum(rows for rows, _ in results))
    print("Total Parquet bytes:", sum(size for _, size in results))
    print("Google Sheets initial load reconciliation: OK")


if __name__ == "__main__":
    main()
