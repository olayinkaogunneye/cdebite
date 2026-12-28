"""Load only the first couriers snapshot. Run one instance at a time."""
import argparse
import os
from collections import Counter
from getpass import getpass
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from .check_couriers_pilot import BATCH, MANIFEST, RAW, check_targets, read_batch
from ingestion.utils.snowflake.connection import ingestion_connection

STAGE = "@CDEBITE_DB.RAW.CDEBITE_INGEST_STAGE"
AUDIT_FIELDS = """
    SOURCE_SYSTEM, SOURCE_TABLE, BATCH_ID, EXTRACTION_TYPE, SOURCE_BUCKET,
    MANIFEST_KEY, MANIFEST_VERSION_ID, DATA_KEY, DATA_VERSION_ID, DATA_SHA256,
    EXPECTED_ROWS, LOADED_ROWS
"""


def verify_couriers(cursor, expected):
    # Compare every field without printing names or phone numbers.
    columns = ", ".join(RAW)
    cursor.execute(
        f"SELECT {columns} FROM CDEBITE_DB.RAW.COURIERS WHERE _BATCH_ID = %s",
        (BATCH,),
    )
    if Counter(cursor.fetchall()) != expected:
        raise ValueError("Snowflake rows differ from the original Parquet batch")


def already_loaded(cursor, audit, expected):
    cursor.execute(
        f"SELECT {AUDIT_FIELDS} FROM CDEBITE_DB.CONTROL.LOAD_AUDIT WHERE BATCH_ID = %s",
        (BATCH,),
    )
    records = cursor.fetchall()
    if not records:
        return False
    if records != [audit]:
        raise ValueError("Conflicting or duplicate audit records. Stopping.")
    verify_couriers(cursor, expected)
    return True


def copy_and_record(cursor, folder, audit, expected):
    # Keep the data and its audit entry in the same transaction.
    cursor.execute("BEGIN")
    try:
        cursor.execute(
            f"COPY INTO CDEBITE_DB.RAW.COURIERS FROM {folder} "
            "FILES = ('part-000.parquet') "
            "MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE ON_ERROR=ABORT_STATEMENT"
        )
        query_id = cursor.sfqid
        result = cursor.fetchall()
        if len(result) != 1 or result[0][1] != "LOADED":
            raise ValueError("COPY did not load exactly one file")
        loaded = result[0][3]
        if loaded != audit[-1] or not query_id:
            raise ValueError("Unexpected COPY count or missing query ID")
        verify_couriers(cursor, expected)

        values = audit[:-1] + (loaded, query_id)
        placeholders = ", ".join(["%s"] * len(values))
        cursor.execute(
            f"INSERT INTO CDEBITE_DB.CONTROL.LOAD_AUDIT ({AUDIT_FIELDS}, COPY_QUERY_ID) "
            f"VALUES ({placeholders})",
            values,
        )
        if not already_loaded(cursor, audit, expected):
            raise ValueError("Audit entry missing")
    except Exception:
        cursor.execute("ROLLBACK")
        raise
    # If the connection drops during COMMIT, verify the outcome before retrying.
    cursor.execute("COMMIT")
    print(f"Committed {loaded} couriers and one audit entry")


def load_pilot(cursor, path, audit, expected):
    if already_loaded(cursor, audit, expected):
        print("Already loaded: audit and all 150 courier rows match. Skipped.")
        return

    # This pilot must be the first load into the two empty tables.
    check_targets(cursor)
    folder = f"{STAGE}/couriers/{BATCH}/{uuid4().hex}/"
    print("Pilot stage path:", folder, flush=True)
    uri = "file://" + str(path.resolve()).replace("'", "''")
    cursor.execute(f"PUT '{uri}' {folder} AUTO_COMPRESS=FALSE OVERWRITE=FALSE")
    result = cursor.fetchall()
    if len(result) != 1 or result[0][6] != "UPLOADED":
        raise RuntimeError("Upload not confirmed. Inspect the printed stage path.")
    try:
        copy_and_record(cursor, folder, audit, expected)
    finally:
        cursor.execute(f"REMOVE {folder} PATTERN='.*part-000[.]parquet$'")
        cursor.execute(f"LIST {folder}")
        if cursor.fetchall():
            raise RuntimeError("Pilot file cleanup incomplete")
        print("Pilot stage path empty: OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--load", action="store_true", help="Allow the first load")
    args = parser.parse_args()
    bucket = os.environ["RAW_BUCKET"]
    s3 = boto3.client("s3", region_name=os.environ["AWS_DEST_REGION"])
    version, manifest, payload = read_batch(s3, bucket)
    file = manifest["files"][0]
    table = pq.ParquetFile(pa.BufferReader(payload)).read()
    expected = Counter()
    for row in table.to_pylist():
        expected[tuple(row[name] for name in RAW)] += 1

    audit = (
        "postgresql", "couriers", BATCH, "full", bucket, MANIFEST, version,
        file["key"], file["version_id"], file["sha256"],
        manifest["row_count"], table.num_rows,
    )
    print("Verified S3 batch:", BATCH)
    with ingestion_connection(passphrase=getpass("Ingestion key passphrase: ")) as conn:
        with conn.cursor() as cursor:
            if not args.load:
                if already_loaded(cursor, audit, expected):
                    print("Verified one audit entry and all 150 courier rows.")
                else:
                    check_targets(cursor)
                    print("Ready for first load. No writes requested.")
                return
            with TemporaryDirectory() as work:
                path = Path(work) / "part-000.parquet"
                path.write_bytes(payload)
                load_pilot(cursor, path, audit, expected)


if __name__ == "__main__":
    main()
