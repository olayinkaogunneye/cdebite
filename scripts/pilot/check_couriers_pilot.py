"""Read-only preflight for the first CDEBite couriers batch."""
import hashlib
import json
import os
from contextlib import closing
from datetime import datetime
from getpass import getpass

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.utils.snowflake.connection import ingestion_connection

BATCH = "f516bc9a-1168-4aa7-ab98-1a95b2fc3412"
PREFIX = f"postgresql/couriers/ingest_date=2026-12-17/batch_id={BATCH}"
MANIFEST = f"manifests/{PREFIX}.json"
DATA = f"{PREFIX}/part-000.parquet"
RAW = """courier_id full_name phone_number city vehicle_type created_at
         _source_system _source_table _batch_id _ingested_at _extraction_type""".split()
AUDIT = """source_system source_table batch_id extraction_type source_bucket
           manifest_key manifest_version_id data_key data_version_id data_sha256
           expected_rows loaded_rows copy_query_id loaded_at""".split()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_batch(s3, bucket):
    response = s3.get_object(Bucket=bucket, Key=MANIFEST)
    with closing(response["Body"]) as body:
        manifest = json.loads(body.read())
    version = response.get("VersionId")
    require(version and version != "null", "Manifest version missing")
    expected = dict(manifest_version=1, status="committed", source_system="postgresql",
                    source_schema="cde_capstone_project", source_table="couriers",
                    batch_id=BATCH, extraction_type="full", row_count=150, file_count=1)
    for field, value in expected.items():
        require(manifest.get(field) == value, f"Unexpected manifest field: {field}")
    file, = manifest["files"]
    require(file["bucket"] == bucket and file["key"] == DATA, "Wrong data location")
    require(file["row_count"] == 150 and file["column_count"] == 11, "Wrong dimensions")
    vid = file["version_id"]
    require(vid and vid != "null", "Data version missing")
    response = s3.get_object(Bucket=bucket, Key=DATA, VersionId=vid)
    with closing(response["Body"]) as body:
        payload = body.read()
    require(response.get("VersionId") == vid, "Wrong data version")
    require(len(payload) == file["size_bytes"], "Size mismatch")
    require(hashlib.sha256(payload).hexdigest() == file["sha256"], "Checksum mismatch")
    table = pq.ParquetFile(pa.BufferReader(payload)).read()
    require(table.num_rows == 150 and table.column_names == RAW, "Unexpected Parquet layout")
    for field in ("source_system", "source_table", "batch_id", "extraction_type", "ingested_at"):
        value = manifest[field]
        if field == "ingested_at":
            value = datetime.fromisoformat(value)
        require(all(v == value for v in table["_" + field].to_pylist()), f"Wrong {field}")
    return version, manifest, payload


def check_targets(cur):
    for name, columns in (("RAW.COURIERS", RAW), ("CONTROL.LOAD_AUDIT", AUDIT)):
        cur.execute(f"SELECT * FROM CDEBITE_DB.{name} LIMIT 0")
        require([col[0].lower() for col in cur.description] == columns, f"{name} column mismatch")
        cur.execute(f"SELECT COUNT(*) FROM CDEBITE_DB.{name}")
        require(cur.fetchone()[0] == 0, f"{name} no longer empty. Review before first load.")
        print(f"{name}: {len(columns)} columns | 0 rows")


def main():
    s3 = boto3.client("s3", region_name=os.environ["AWS_DEST_REGION"])
    read_batch(s3, os.environ["RAW_BUCKET"])
    print("Initial committed batch:", BATCH)
    print("S3 versions, size, SHA-256 and row metadata: OK")
    print("Parquet: 150 rows | 11 columns")
    with ingestion_connection(passphrase=getpass("Ingestion key passphrase: ")) as conn:
        with conn.cursor() as cur:
            check_targets(cur)
    print("Couriers pilot preflight: OK | No uploads or table writes")


if __name__ == "__main__":
    main()
