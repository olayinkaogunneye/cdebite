"""One synthetic Parquet row through PUT and COPY. Run from the project root."""
from getpass import getpass
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.utils.snowflake.connection import ingestion_connection

STAGE = "@CDEBITE_DB.RAW.CDEBITE_INGEST_STAGE"


def run_check(cur, path, token):
    folder = f"{STAGE}/_checks/{token}/"
    table = f"CDEBITE_DB.RAW.CHECK_LOAD_{token.upper()}"
    print("Test location:", folder, flush=True)
    cur.execute(f"CREATE TEMPORARY TABLE {table} (TEST_ID INTEGER, LABEL VARCHAR)")
    cur.execute(f"LIST {folder}")
    if cur.fetchall():
        raise RuntimeError("Test path occupied. No upload attempted.")

    uri = "file://" + str(path.resolve())
    uri = uri.replace("'", "''")
    cur.execute(f"PUT '{uri}' {folder} AUTO_COMPRESS=FALSE OVERWRITE=FALSE")
    result = cur.fetchall()
    if len(result) != 1 or result[0][6] != "UPLOADED":
        raise RuntimeError("Unexpected PUT result. Check the printed test location.")
    print("Parquet upload: OK")
    try:
        cur.execute(
            f"COPY INTO {table} FROM {folder} FILES = ('probe.parquet') "
            "MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE ON_ERROR=ABORT_STATEMENT"
        )
        result = cur.fetchall()
        if len(result) != 1 or result[0][1] != "LOADED" or result[0][3] != 1:
            raise RuntimeError("Expected one loaded row")
        cur.execute(f"SELECT TEST_ID, LABEL FROM {table}")
        if cur.fetchall() != [(1, token)]:
            raise RuntimeError("Loaded values differ from the synthetic row")
        print("COPY and exact row comparison: OK")
    finally:
        # Never remove the whole stage or files from another run.
        cur.execute(f"REMOVE {folder} PATTERN='.*[/]probe[.]parquet$|^probe[.]parquet$'")
        cur.execute(f"LIST {folder}")
        if cur.fetchall():
            raise RuntimeError(f"Check remaining files in {folder}")
        print("Test stage path empty: OK")


def main():
    token = uuid4().hex
    with TemporaryDirectory() as work:
        path = Path(work) / "probe.parquet"
        pq.write_table(pa.table({"test_id": [1], "label": [token]}), path)
        with ingestion_connection(passphrase=getpass("Ingestion key passphrase: ")) as conn:
            with conn.cursor() as cur:
                run_check(cur, path, token)
    print("Synthetic Snowflake load: OK")


if __name__ == "__main__":
    main()
