"""Run full Google Sheets snapshots. Live writes require --publish."""
import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import boto3

from ingestion.extractors.google_sheets import extract_google_sheet
from ingestion.google_sheets_batch import publish_google_sheets_batch
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.common.log_config import configure_logging
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.common.parquet import write_parquet
from ingestion.utils.google_sheets.connection import DATASETS, connect_google_sheets
from ingestion.utils.google_sheets.schemas import sheet_rows_to_arrow

logger = logging.getLogger(__name__)


def ingest_sheet(service, s3, *, bucket: str, dataset: str, spreadsheet_id: str) -> dict:
    batch_id = str(uuid4())
    ingested_at = datetime.now(timezone.utc)
    logger.info("Starting Google Sheets snapshot: %s | %s", dataset, batch_id)
    rows, source = extract_google_sheet(service, dataset=dataset, spreadsheet_id=spreadsheet_id)
    typed = sheet_rows_to_arrow(rows, dataset=dataset, source_timezone=source["timezone"])
    enriched = add_ingestion_metadata(
        typed, source_system="google_sheets", source_table=dataset,
        batch_id=batch_id, ingested_at=ingested_at, extraction_type="full",
    )
    with TemporaryDirectory() as directory:
        path = Path(directory) / "part-000.parquet"
        info = write_parquet(enriched, path)
        result = publish_google_sheets_batch(
            s3, bucket=bucket, dataset=dataset, batch_id=batch_id,
            ingested_at=ingested_at, path=path, file_info=info, source=source,
        )
    logger.info("Google Sheets snapshot complete: %s | %d rows | %s",
                dataset, info["row_count"], batch_id)
    return result


def main():
    parser = argparse.ArgumentParser(description="Publish all four full Sheets snapshots")
    parser.add_argument("--publish", action="store_true")
    if not parser.parse_args().publish:
        parser.error("Live publication requires --publish")
    configure_logging()
    config = load_ingestion_config()
    service, ids = connect_google_sheets()
    s3 = boto3.client("s3", region_name=config["AWS_DEST_REGION"])
    for dataset in DATASETS:
        ingest_sheet(service, s3, bucket=config["RAW_BUCKET"], dataset=dataset,
                     spreadsheet_id=ids[dataset])


if __name__ == "__main__":
    main()
