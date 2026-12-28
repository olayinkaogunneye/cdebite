import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import boto3

from ingestion.extractors.s3 import (
    S3_SCHEMAS, SOURCE_BUCKET, extract_s3_object, list_source_objects,
)
from ingestion.s3_batch import publish_s3_batch
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.common.log_config import configure_logging
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.common.parquet import write_parquet
from ingestion.utils.s3.object_state import (
    advance_object_state, classify_source_objects, load_object_state,
)

logger = logging.getLogger(__name__)


def ingest_dataset(source_s3, destination_s3, *, bucket: str, dataset: str) -> dict:
    """Publish each new or changed source object, then save its progress."""
    if dataset not in S3_SCHEMAS or not bucket.strip() or bucket == SOURCE_BUCKET:
        raise ValueError("Invalid dataset or destination bucket")

    previous = load_object_state(destination_s3, bucket=bucket, dataset=dataset)
    objects = list_source_objects(source_s3, dataset)
    classified = classify_source_objects(
        objects, {} if previous is None else previous["objects"]
    )
    mode = "full" if previous is None else "incremental"
    pending = sorted(classified["new"] + classified["changed"], key=lambda obj: obj["key"])
    summary = {name: len(items) for name, items in classified.items()}
    summary.update({"published": 0, "rows": 0})

    logger.info("S3 inventory: %s | new=%d changed=%d unchanged=%d missing=%d",
                dataset, summary["new"], summary["changed"],
                summary["unchanged"], summary["missing"])
    for key in classified["missing"]:
        logger.warning("Previously committed source object absent: %s", key)

    for obj in pending:
        batch_id = str(uuid4())
        ingested_at = datetime.now(timezone.utc)
        source, provenance = extract_s3_object(source_s3, dataset, obj)
        table = add_ingestion_metadata(
            source, source_system="s3", source_table=dataset,
            batch_id=batch_id, ingested_at=ingested_at, extraction_type=mode,
        )
        with TemporaryDirectory() as directory:
            path = Path(directory) / "part-000.parquet"
            file_info = write_parquet(table, path)
            result = publish_s3_batch(
                destination_s3, bucket=bucket, dataset=dataset,
                batch_id=batch_id, ingested_at=ingested_at, path=path,
                file_info=file_info, source=provenance, extraction_type=mode,
            )

        previous = advance_object_state(
            destination_s3, bucket=bucket, dataset=dataset,
            previous=previous, result=result,
        )
        summary["published"] += 1
        summary["rows"] += file_info["row_count"]
        logger.info("S3 batch complete: %s | %s | %d rows | %s",
                    dataset, mode, file_info["row_count"], batch_id)

    logger.info("S3 dataset complete: %s | %d files published | %d rows | %d unchanged",
                dataset, summary["published"], summary["rows"], summary["unchanged"])
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="CDEBite S3 source ingestion")
    parser.add_argument("--publish", action="store_true",
                        help="Publish source data only within the approved training scope")
    args = parser.parse_args()
    if not args.publish:
        parser.error("Source persistence requires authorization and --publish")

    configure_logging()
    config = load_ingestion_config()
    source_s3 = boto3.client("s3", region_name=config["AWS_SOURCE_REGION"])
    destination_s3 = boto3.client("s3", region_name=config["AWS_DEST_REGION"])
    for dataset in S3_SCHEMAS:
        ingest_dataset(source_s3, destination_s3,
                       bucket=config["RAW_BUCKET"], dataset=dataset)


if __name__ == "__main__":
    main()
