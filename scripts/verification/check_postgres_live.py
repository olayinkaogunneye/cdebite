"""Live S3 integration test using only synthetic PostgreSQL records."""
import hashlib
import json
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from ingestion import run_postgres as runner
from ingestion.utils.postgres import watermark
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.common.log_config import configure_logging
from ingestion.utils.common.storage_paths import build_postgres_batch_keys


def main():
    configure_logging()
    config = load_ingestion_config()
    bucket = config["RAW_BUCKET"]
    if bucket != "olayinka-cdebite-raw":
        raise ValueError("Unexpected destination bucket")
    s3 = boto3.client("s3", region_name=config["AWS_DEST_REGION"])
    prefix = f"_permission_checks/{uuid4()}/"
    print("Synthetic test prefix:", prefix, flush=True)

    def test_keys(*args, **kwargs):
        return {name: prefix + key for name, key in
                build_postgres_batch_keys(*args, **kwargs).items()}

    original_state_key = watermark._state_key

    def state_key(name):
        return prefix + original_state_key(name)

    def versions():
        found = []
        for page in s3.get_paginator("list_object_versions").paginate(
            Bucket=bucket, Prefix=prefix
        ):
            for kind in ("Versions", "DeleteMarkers"):
                found.extend(page.get(kind, []))
        return found

    def read_version(key, version):
        assert key.startswith(prefix)
        response = s3.get_object(Bucket=bucket, Key=key, VersionId=version)
        with closing(response["Body"]) as body:
            data = body.read()
        assert response["VersionId"] == version
        return data

    def verify(result, mode, count, columns):
        manifest, receipt = result["manifest"], result["publication"]
        assert manifest["status"] == "committed"
        assert manifest["extraction_type"] == mode
        assert manifest["row_count"] == count and manifest["file_count"] == 1
        raw = read_version(receipt["key"], receipt["version_id"])
        assert hashlib.sha256(raw).hexdigest() == receipt["sha256"]
        assert json.loads(raw) == manifest
        file = manifest["files"][0]
        assert file["bucket"] == bucket and file["row_count"] == count
        data = read_version(file["key"], file["version_id"])
        assert len(data) == file["size_bytes"]
        assert hashlib.sha256(data).hexdigest() == file["sha256"]
        table = pq.read_table(pa.BufferReader(data))
        assert table.num_rows == count
        assert table.num_columns == file["column_count"] == columns
        if count:
            assert set(table["_batch_id"].to_pylist()) == {manifest["batch_id"]}
            assert set(table["_extraction_type"].to_pylist()) == {mode}

    # Fixed simulated source clock. No source connection is opened.
    upper1 = datetime(2026, 12, 17, tzinfo=timezone.utc)
    upper2 = upper1 + timedelta(minutes=10)
    placed = upper1 - timedelta(days=1)
    order = {
        "order_id": UUID(int=1), "user_id": UUID(int=2),
        "restaurant_id": UUID(int=3), "delivery_latitude": None,
        "delivery_longitude": None, "courier_id": None, "promo_code": None,
        "order_status": "placed", "subtotal_amount": Decimal("10.00"),
        "delivery_fee": Decimal("2.00"), "discount_amount": Decimal("0.00"),
        "total_amount": Decimal("12.00"), "placed_at": placed,
        "preparing_at": None, "picked_up_at": None, "delivered_at": None,
        "cancelled_at": None, "updated_at": placed,
    }
    courier = {
        "courier_id": UUID(int=4), "full_name": "Synthetic Courier",
        "phone_number": None, "city": "Test City", "vehicle_type": "bike",
        "created_at": placed,
    }
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value

    def run(name, upper, rows):
        cur.reset_mock(side_effect=True)
        cur.fetchone.side_effect = [(upper,), (len(rows),)] if upper else [(len(rows),)]
        cur.fetchall.return_value = rows
        return runner.ingest_table(conn, s3, bucket=bucket, table_name=name)

    args = {"bucket": bucket, "table_name": "orders"}
    assert not versions(), "Test prefix is not empty"
    try:
        with (
            patch("ingestion.postgres_batch.build_postgres_batch_keys", test_keys),
            patch("ingestion.utils.common.manifest.build_postgres_batch_keys", test_keys),
            patch("ingestion.utils.postgres.watermark.build_postgres_batch_keys", test_keys),
            patch("ingestion.utils.postgres.watermark._state_key", state_key),
        ):
            assert watermark.load_watermark(s3, **args) is None
            first = run("orders", upper1, [order])
            verify(first, "full", 1, 23)
            assert first["manifest"]["watermark"] == {"lower": None, "upper": upper1.isoformat()}
            previous = watermark.load_watermark(s3, **args)
            assert previous["upper"] == upper1
            print("Live initial full batch and watermark: OK")

            second = run("orders", upper2, [])
            verify(second, "incremental", 0, 23)
            assert second["manifest"]["watermark"] == {
                "lower": (upper1 - runner.OVERLAP).isoformat(),
                "upper": upper2.isoformat(),
            }
            expected_bounds = (upper1 - runner.OVERLAP, upper2)
            assert cur.execute.call_args.args[1] == expected_bounds
            current = watermark.load_watermark(s3, **args)
            assert current["upper"] == upper2 and current["etag"] != previous["etag"]
            response = s3.get_object(Bucket=bucket, Key=state_key("orders"))
            with closing(response["Body"]) as body:
                state = json.loads(body.read())
            assert state["batch_id"] == second["manifest"]["batch_id"]
            assert state["manifest_key"] == second["publication"]["key"]
            assert state["manifest_version_id"] == second["publication"]["version_id"]
            print("Live empty incremental batch and watermark advancement: OK")

            try:
                watermark.advance_watermark(s3, **args, previous=previous, result=second)
            except ClientError as exc:
                assert exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 412
            else:
                raise AssertionError("Stale state update accepted")
            assert watermark.load_watermark(s3, **args) == current
            print("Stale conditional watermark update rejected: OK")

            snapshot = run("couriers", None, [courier])
            verify(snapshot, "full", 1, 11)
            assert snapshot["manifest"]["watermark"] == {"lower": None, "upper": None}
            state_objects = [item for item in versions() if item["Key"].startswith(prefix + "state/")]
            assert len(state_objects) == 2
            assert {item["Key"] for item in state_objects} == {state_key("orders")}
            print("Live recurring snapshot without watermark: OK")
    finally:
        for item in versions():
            assert item["Key"].startswith(prefix)
            s3.delete_object(Bucket=bucket, Key=item["Key"], VersionId=item["VersionId"])
        assert not versions()
        print("Synthetic test versions cleaned up: OK")
    print("Live operational runner and watermark lifecycle: OK")


if __name__ == "__main__":
    main()
