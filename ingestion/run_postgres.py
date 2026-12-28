import argparse
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import boto3
from psycopg import IsolationLevel, sql

from ingestion.extractors.postgres import (
    INCREMENTAL_TABLES,
    SOURCE_SCHEMA,
    extract_full_table,
    extract_incremental_table,
)
from ingestion.postgres_batch import publish_postgres_batch
from ingestion.utils.postgres.aws_ssm import get_postgres_credentials
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.common.log_config import configure_logging
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.postgres.schemas import POSTGRES_SCHEMAS, POSTGRES_UUID_COLUMNS
from ingestion.utils.common.parquet import rows_to_arrow, write_parquet
from ingestion.utils.postgres.connection import connect_postgres
from ingestion.utils.postgres.watermark import advance_watermark, load_watermark

logger = logging.getLogger(__name__)
OVERLAP = timedelta(minutes=5)


def ingest_table(conn, s3, *, bucket: str, table_name: str) -> dict:
    """Ingest one table using an idle PostgreSQL connection."""
    if table_name not in POSTGRES_SCHEMAS:
        raise ValueError("Unsupported PostgreSQL source table")

    tracked = table_name in INCREMENTAL_TABLES
    previous = load_watermark(s3, bucket=bucket, table_name=table_name) if tracked else None
    batch_id = str(uuid4())
    ingested_at = datetime.now(timezone.utc)
    lower = upper = None
    mode = "full"

    conn.read_only = True
    conn.isolation_level = IsolationLevel.REPEATABLE_READ

    with conn.transaction():
        with conn.cursor() as cur:
            if tracked:
                cur.execute("SELECT transaction_timestamp()")
                upper = cur.fetchone()[0].astimezone(timezone.utc)

            count_query = sql.SQL("SELECT COUNT(*) FROM {}").format(
                sql.Identifier(SOURCE_SCHEMA, table_name)
            )

            if previous is not None:
                if upper <= previous["upper"]:
                    raise ValueError("Source clock has not advanced beyond watermark")
                mode = "incremental"
                lower = previous["upper"] - OVERLAP
                count_query += sql.SQL(" WHERE updated_at >= %s AND updated_at < %s")
                cur.execute(count_query, (lower, upper))
                expected = cur.fetchone()[0]
                rows = extract_incremental_table(conn, table_name, lower, upper)
            else:
                cur.execute(count_query)
                expected = cur.fetchone()[0]
                rows = extract_full_table(conn, table_name)

    source = rows_to_arrow(
        rows, POSTGRES_SCHEMAS[table_name], POSTGRES_UUID_COLUMNS[table_name]
    )
    if not expected == len(rows) == source.num_rows:
        raise ValueError("Source-to-Arrow row count mismatch")

    table = add_ingestion_metadata(
        source, source_system="postgresql", source_table=table_name,
        batch_id=batch_id, ingested_at=ingested_at, extraction_type=mode,
    )

    with TemporaryDirectory() as directory:
        path = Path(directory) / "part-000.parquet"
        file_info = write_parquet(table, path)
        result = publish_postgres_batch(
            s3, bucket=bucket, table_name=table_name, batch_id=batch_id,
            ingested_at=ingested_at, path=path, file_info=file_info,
            extraction_type=mode, lower=lower, upper=upper,
        )

    if tracked:
        advance_watermark(s3, bucket=bucket, table_name=table_name,
                          previous=previous, result=result)

    logger.info("Ingestion complete: %s | %s | %d rows | %s",
                table_name, mode, expected, batch_id)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="CDEBite PostgreSQL ingestion")
    parser.add_argument("--publish", action="store_true",
                        help="Publish real source data only after authorization")
    args = parser.parse_args()
    if not args.publish:
        parser.error("Real source persistence requires authorization and --publish")

    configure_logging()
    config = load_ingestion_config()
    credentials = get_postgres_credentials(
        region=config["AWS_SOURCE_REGION"],
        parameter_name=config["POSTGRES_SSM_PARAMETER"],
    )
    s3 = boto3.client("s3", region_name=config["AWS_DEST_REGION"])
    with connect_postgres(credentials) as conn:
        for name in POSTGRES_SCHEMAS:
            ingest_table(conn, s3, bucket=config["RAW_BUCKET"], table_name=name)


if __name__ == "__main__":
    main()
