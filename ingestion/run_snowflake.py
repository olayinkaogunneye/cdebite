"""Plan by default. Use --load to process committed batches with one writer."""
import argparse
import hashlib
import json
import os
from collections import Counter
from contextlib import closing
from datetime import datetime
from getpass import getpass
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.extractors.s3 import S3_SCHEMAS
from ingestion.utils.common.manifest import _manifest_batch_keys
from ingestion.utils.google_sheets.schemas import SHEET_SCHEMAS
from ingestion.utils.postgres.schemas import POSTGRES_SCHEMAS
from ingestion.utils.snowflake.connection import ingestion_connection

SOURCES = {
    "postgresql": POSTGRES_SCHEMAS,
    "s3": S3_SCHEMAS,
    "google_sheets": SHEET_SCHEMAS,
}
STAGE = "@CDEBITE_DB.RAW.CDEBITE_INGEST_STAGE"
AUDIT = "CDEBITE_DB.CONTROL.LOAD_AUDIT"
AUDIT_FIELDS = """
    SOURCE_SYSTEM, SOURCE_TABLE, BATCH_ID, EXTRACTION_TYPE, SOURCE_BUCKET,
    MANIFEST_KEY, MANIFEST_VERSION_ID, DATA_KEY, DATA_VERSION_ID, DATA_SHA256,
    EXPECTED_ROWS, LOADED_ROWS
"""
TYPES = {
    pa.string(): "VARCHAR", pa.large_string(): "VARCHAR",
    pa.int32(): "NUMBER(10,0)", pa.int64(): "NUMBER(19,0)",
    pa.bool_(): "BOOLEAN", pa.float64(): "FLOAT", pa.date32(): "DATE",
    pa.timestamp("us", tz="UTC"): "TIMESTAMP_LTZ(6)",
}


def snowflake_type(dtype):
    if pa.types.is_decimal(dtype):
        return f"NUMBER({dtype.precision},{dtype.scale})"
    return TYPES[dtype]


def check_layout(cursor, target, schema):
    cursor.execute(f"DESC TABLE {target}")
    columns = cursor.fetchall()
    if len(columns) != len(schema):
        raise ValueError(f"{target}: unexpected column count")
    for field, column in zip(schema, columns):
        name, dtype, _, nullable = column[:4]
        if dtype.startswith("VARCHAR("):
            dtype = "VARCHAR"
        if name != field.name.upper() or dtype != snowflake_type(field.type):
            raise ValueError(f"{target}: expected {field.name} {snowflake_type(field.type)}, got {name} {dtype}")
        if (nullable == "Y") != field.nullable:
            raise ValueError(f"{target}.{name}: nullability mismatch")


def read_object(s3, bucket, key, version=None):
    options = {"VersionId": version} if version else {}
    response = s3.get_object(Bucket=bucket, Key=key, **options)
    with closing(response["Body"]) as body:
        content = body.read()
    actual = response.get("VersionId")
    if not actual or actual == "null" or (version and actual != version):
        raise ValueError(f"Missing or unexpected version for {key}")
    return actual, content


def read_manifests(s3, bucket, source, name):
    prefix = f"manifests/{source}/{name}/"
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    batches = []
    for page in pages:
        for item in page.get("Contents", []):
            key = item["Key"]
            if not key.endswith(".json"):
                continue
            version, body = read_object(s3, bucket, key)
            manifest = json.loads(body)
            if manifest["status"] != "committed" or manifest["manifest_version"] != 1:
                raise ValueError(f"Unexpected manifest: {key}")
            if (manifest["source_system"], manifest["source_table"]) != (source, name):
                raise ValueError(f"Source mismatch: {key}")
            paths = _manifest_batch_keys(manifest)
            file, = manifest["files"]
            if key != paths["manifest_key"] or file["key"] != paths["data_key"]:
                raise ValueError(f"Path mismatch: {key}")
            if file["bucket"] != bucket or not file["version_id"] or file["version_id"] == "null":
                raise ValueError(f"Invalid bucket or version: {key}")
            if manifest["file_count"] != 1 or manifest["row_count"] != file["row_count"]:
                raise ValueError(f"File or row count mismatch: {key}")
            batches.append((manifest, key, version))
    if not batches:
        raise ValueError(f"No manifests found under {prefix}")
    return sorted(batches, key=lambda batch: batch[0]["ingested_at"])


def read_parquet(s3, manifest, schema):
    file = manifest["files"][0]
    _, data = read_object(s3, file["bucket"], file["key"], file["version_id"])
    if len(data) != file["size_bytes"] or hashlib.sha256(data).hexdigest() != file["sha256"]:
        raise ValueError("Parquet integrity check failed")
    table = pq.ParquetFile(pa.BufferReader(data)).read()
    if table.num_rows != file["row_count"] or table.num_columns != file["column_count"]:
        raise ValueError("Parquet dimensions differ from the manifest")
    if not table.schema.equals(schema, check_metadata=False):
        raise ValueError("Parquet schema differs from the ingestion schema")
    for field in ("source_system", "source_table", "batch_id", "ingested_at", "extraction_type"):
        expected = manifest[field]
        if field == "ingested_at":
            expected = datetime.fromisoformat(expected)
        for value in table["_" + field].unique().to_pylist():
            if value != expected:
                raise ValueError(f"Unexpected metadata: {field}")
    return data, table


def verify_rows(cursor, target, batch_id, table):
    # Compare one batch at a time, retaining duplicate counts but ignoring row order.
    cursor.execute(f"SELECT * FROM {target} WHERE _BATCH_ID = %s", (batch_id,))
    expected = Counter()
    for row in table.to_pylist():
        expected[tuple(row.values())] += 1
    if Counter(cursor) != expected:
        raise ValueError(f"{target}: row mismatch for {batch_id}")


def copy_and_audit(cursor, target, folder, audit, table):
    query_id = None
    loaded = 0
    cursor.execute("BEGIN")
    try:
        # Empty incremental windows still need a receipt, but no file transfer.
        if table.num_rows:
            cursor.execute(
                f"COPY INTO {target} FROM {folder} FILES = ('part-000.parquet') "
                "MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE ON_ERROR=ABORT_STATEMENT"
            )
            query_id = cursor.sfqid
            results = cursor.fetchall()
            if len(results) != 1 or results[0][1] != "LOADED" or not query_id:
                raise ValueError("Expected one successfully loaded file")
            loaded = results[0][3]
        if loaded != table.num_rows:
            raise ValueError("COPY row count mismatch")
        verify_rows(cursor, target, audit[2], table)
        values = audit + (loaded, query_id)
        placeholders = ", ".join(["%s"] * len(values))
        cursor.execute(
            f"INSERT INTO {AUDIT} ({AUDIT_FIELDS}, COPY_QUERY_ID) VALUES ({placeholders})",
            values,
        )
        if cursor.rowcount != 1:
            raise ValueError("Expected one audit entry")
    except Exception:
        cursor.execute("ROLLBACK")
        raise
    cursor.execute("COMMIT")


def confirm_upload(cursor, folder):
    """Stop before COPY if Snowflake did not acknowledge this file."""
    query_id = cursor.sfqid
    columns = [column[0].lower() for column in (cursor.description or [])]
    results = cursor.fetchall()
    status = "unknown"
    detail = "No recognized diagnostic"
    if len(results) == 1:
        row = dict(zip(columns, results[0]))
        status = str(row.get("status", "unknown")).strip().upper()
        if status == "UPLOADED":
            return

        # Transfer messages can contain signed URLs. Report only known clues.
        message = str(row.get("message", "")).lower()
        for clue in ("timeout", "timed out", "connection reset", "permission denied",
                     "access denied", "certificate", "expired", "403", "503"):
            if clue in message:
                detail = clue
                break

    print(f"PUT query ID: {query_id} | result rows: {len(results)}")
    print(f"PUT status: {status} | diagnostic: {detail}")
    print("PUT result columns:", ", ".join(columns))
    cursor.execute(f"LIST {folder}")
    files = cursor.fetchall()
    print(f"Files in this attempt: {len(files)}")
    raise RuntimeError("Upload unconfirmed. No COPY or cleanup attempted for this batch.")


def load_batch(cursor, target, audit, data, table):
    if not table.num_rows:
        copy_and_audit(cursor, target, None, audit, table)
        return
    folder = f"{STAGE}/{audit[1]}/{audit[2]}/{uuid4().hex}/"
    print("Stage path:", folder, flush=True)
    with TemporaryDirectory() as work:
        path = Path(work) / "part-000.parquet"
        path.write_bytes(data)
        uri = "file://" + str(path.resolve()).replace("'", "''")
        cursor.execute(f"PUT '{uri}' {folder} AUTO_COMPRESS=FALSE OVERWRITE=FALSE")
        confirm_upload(cursor, folder)
    try:
        copy_and_audit(cursor, target, folder, audit, table)
    finally:
        cursor.execute(f"REMOVE {folder} PATTERN='.*part-000[.]parquet$'")
        cursor.execute(f"LIST {folder}")
        if cursor.fetchall():
            raise RuntimeError(f"Check remaining files in {folder}")


def run(cursor, s3, bucket, load=False):
    cursor.execute(f"SELECT {AUDIT_FIELDS} FROM {AUDIT}")
    receipts = {}
    for row in cursor.fetchall():
        batch_id = row[2]
        if batch_id in receipts:
            raise ValueError(f"Duplicate audit entry: {batch_id}")
        receipts[batch_id] = row

    totals = Counter()
    seen = set()
    for source, datasets in SOURCES.items():
        for name, fields in datasets.items():
            # Only names from the project's schema dictionaries enter SQL.
            target = f"CDEBITE_DB.RAW.{name.upper()}"
            schema = pa.schema(list(fields) + [
                pa.field("_source_system", pa.string(), nullable=False),
                pa.field("_source_table", pa.string(), nullable=False),
                pa.field("_batch_id", pa.string(), nullable=False),
                pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
                pa.field("_extraction_type", pa.string(), nullable=False),
            ])
            check_layout(cursor, target, schema)
            cursor.execute(f"SELECT _BATCH_ID, COUNT(*) FROM {target} GROUP BY _BATCH_ID")
            stored = dict(cursor.fetchall())
            batches = read_manifests(s3, bucket, source, name)
            counts = Counter()
            for manifest, key, version in batches:
                batch_id = manifest["batch_id"]
                if batch_id in seen:
                    raise ValueError(f"Repeated manifest batch ID: {batch_id}")
                seen.add(batch_id)
                file = manifest["files"][0]
                data, table = read_parquet(s3, manifest, schema)
                audit = (
                    source, name, batch_id, manifest["extraction_type"], bucket,
                    key, version, file["key"], file["version_id"], file["sha256"],
                    table.num_rows,
                )
                rows = stored.pop(batch_id, 0)
                if batch_id in receipts:
                    if receipts.pop(batch_id) != audit + (table.num_rows,):
                        raise ValueError(f"Audit conflict: {batch_id}")
                    verify_rows(cursor, target, batch_id, table)
                    counts["verified"] += 1
                else:
                    if rows:
                        raise ValueError(f"RAW rows without audit: {batch_id}")
                    if load:
                        load_batch(cursor, target, audit, data, table)
                    counts["new"] += 1
                    counts["new_rows"] += table.num_rows
                if not table.num_rows:
                    counts["empty"] += 1
                counts["rows"] += table.num_rows
            if stored:
                raise ValueError(f"Missing manifests for existing rows in {target}")
            totals.update(counts)
            print(f"{name}: {len(batches)} batches | {counts['verified']} verified | "
                  f"{counts['new']} {'loaded' if load else 'pending'} | {counts['rows']} rows")
    if receipts:
        raise ValueError("Audit contains batches missing from the S3 inventory")
    print(f"Total: {len(seen)} batches | {totals['rows']} rows | {totals['empty']} empty batches")
    print(f"Already verified: {totals['verified']}")
    print(f"{'Loaded' if load else 'Pending'}: {totals['new']} batches | {totals['new_rows']} rows")
    if not load:
        print("Read-only check complete. No uploads or table writes.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--load", action="store_true", help="Load missing batches sequentially")
    args = parser.parse_args()
    s3 = boto3.client("s3", region_name=os.environ["AWS_DEST_REGION"])
    with ingestion_connection(passphrase=getpass("Ingestion key passphrase: ")) as connection:
        with connection.cursor() as cursor:
            run(cursor, s3, os.environ["RAW_BUCKET"], load=args.load)


if __name__ == "__main__":
    main()
