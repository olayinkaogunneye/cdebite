"""Focused offline regression tests for CDEBite PostgreSQL ingestion."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch
from uuid import UUID

import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from ingestion import run_postgres as runner
from ingestion.extractors.postgres import extract_incremental_table
from ingestion.utils.common.manifest import build_postgres_manifest
from ingestion.utils.postgres.schemas import COURIERS_SCHEMA
from ingestion.utils.common.parquet import rows_to_arrow
from ingestion.utils.common.s3_storage import verify_uploaded_parquet
from ingestion.utils.common.storage_paths import build_postgres_batch_keys
from ingestion.utils.postgres.watermark import advance_watermark, load_watermark

UPPER = datetime(2026, 12, 17, tzinfo=timezone.utc)
PREVIOUS = {"upper": UPPER - timedelta(days=1), "etag": '"state-v1"'}
BUCKET = "synthetic-bucket"


def test_incremental_query_bounds():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchall.return_value = []
    lower = UPPER - timedelta(days=1)
    assert extract_incremental_table(conn, "orders", lower, UPPER) == []
    query, parameters = cur.execute.call_args.args
    assert query.as_string() == (
        'SELECT * FROM "cde_capstone_project"."orders" '
        'WHERE updated_at >= %s AND updated_at < %s'
    )
    assert parameters == (lower, UPPER)
    with pytest.raises(ValueError):
        extract_incremental_table(conn, "orders", UPPER, UPPER)
    assert cur.execute.call_count == 1


def test_invalid_source_schema_rejected():
    with pytest.raises(ValueError, match="Row columns"):
        rows_to_arrow([{"courier_id": UUID(int=1)}], COURIERS_SCHEMA)


def test_remote_checksum_mismatch_rejected():
    s3 = Mock()
    s3.head_object.return_value = {
        "VersionId": "data-version", "ContentLength": 100,
        "ChecksumType": "FULL_OBJECT", "ChecksumSHA256": "incorrect",
    }
    with pytest.raises(ValueError, match="checksum"):
        verify_uploaded_parquet(
            s3, bucket=BUCKET, key="synthetic.parquet",
            version_id="data-version", size_bytes=100, sha256="a" * 64,
        )
    s3.head_object.assert_called_once_with(
        Bucket=BUCKET, Key="synthetic.parquet", VersionId="data-version",
        ChecksumMode="ENABLED",
    )


def committed_result(mode, lower, upper):
    batch_id = str(UUID(int=1))
    keys = build_postgres_batch_keys("orders", batch_id, UPPER)
    manifest = build_postgres_manifest(
        table_name="orders", batch_id=batch_id, ingested_at=UPPER,
        bucket=BUCKET, file_info={
            "file_name": "part-000.parquet", "row_count": 0,
            "column_count": 23, "size_bytes": 4230, "sha256": "a" * 64,
        }, upload_result={"key": keys["data_key"], "version_id": "data-version"},
        extraction_type=mode, lower=lower, upper=upper,
    )
    return {"manifest": manifest, "publication": {
        "key": keys["manifest_key"], "version_id": "manifest-version",
    }}


def test_manifest_rejects_invalid_bounds():
    with pytest.raises(ValueError, match="Invalid incremental bounds"):
        committed_result("incremental", UPPER, UPPER)


def test_missing_watermark_not_access_denied():
    s3 = Mock()
    args = {"bucket": BUCKET, "table_name": "orders"}
    s3.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    assert load_watermark(s3, **args) is None
    s3.get_object.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
    with pytest.raises(ClientError):
        load_watermark(s3, **args)


def test_empty_batch_advances_state_conditionally():
    s3 = Mock()
    args = {"bucket": BUCKET, "table_name": "orders"}
    advance_watermark(s3, **args, previous=None,
                      result=committed_result("full", None, PREVIOUS["upper"]))
    assert s3.put_object.call_args.kwargs["IfNoneMatch"] == "*"
    result = committed_result("incremental", PREVIOUS["upper"], UPPER)
    advance_watermark(s3, **args, previous=PREVIOUS, result=result)
    write = s3.put_object.call_args.kwargs
    assert write["IfMatch"] == PREVIOUS["etag"]
    assert json.loads(write["Body"])["upper"] == UPPER.isoformat()
    s3.put_object.reset_mock()
    with pytest.raises(ValueError, match="without a gap"):
        advance_watermark(s3, **args, previous=PREVIOUS,
                          result=committed_result("incremental", UPPER - timedelta(hours=1), UPPER))
    s3.put_object.assert_not_called()


@pytest.mark.parametrize("name,state,mode,sequence", [
    ("orders", None, "full", ["load", "full", "publish", "advance"]),
    ("orders", PREVIOUS, "incremental", ["load", "incremental", "publish", "advance"]),
    ("couriers", None, "full", ["full", "publish"]),
])
def test_runner_routes_and_publishes(name, state, mode, sequence):
    conn, s3, ops = MagicMock(), Mock(), Mock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = [(UPPER,), (0,)] if name == "orders" else [(0,)]
    ops.load.return_value = state
    ops.full.return_value = ops.incremental.return_value = []

    def publish(client, **kwargs):
        assert client is s3
        table = pq.read_table(kwargs["path"])
        assert table.num_rows == kwargs["file_info"]["row_count"] == 0
        assert table.num_columns == len(runner.POSTGRES_SCHEMAS[name]) + 5
        return {"manifest": {"extraction_type": mode}}

    ops.publish.side_effect = publish
    with patch.multiple(runner, load_watermark=ops.load,
                        extract_full_table=ops.full,
                        extract_incremental_table=ops.incremental,
                        publish_postgres_batch=ops.publish,
                        advance_watermark=ops.advance):
        result = runner.ingest_table(conn, s3, bucket=BUCKET, table_name=name)
    args = ops.publish.call_args.kwargs
    assert args["extraction_type"] == mode
    assert not Path(args["path"]).exists()
    assert [call[0] for call in ops.mock_calls] == sequence
    if mode == "incremental":
        lower = state["upper"] - timedelta(minutes=5)
        ops.incremental.assert_called_once_with(conn, name, lower, UPPER)
        assert (args["lower"], args["upper"]) == (lower, UPPER)
    else:
        assert args["lower"] is None
        assert args["upper"] == (UPPER if name == "orders" else None)
    if name == "orders":
        assert ops.advance.call_args.kwargs["result"] == result
    assert not s3.mock_calls


def test_failed_publication_does_not_advance_watermark():
    conn, s3 = MagicMock(), Mock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = [(UPPER,), (0,)]
    advance = Mock()
    with patch.multiple(runner, load_watermark=Mock(return_value=PREVIOUS),
                        extract_incremental_table=Mock(return_value=[]),
                        publish_postgres_batch=Mock(side_effect=RuntimeError("Publication failed")),
                        advance_watermark=advance):
        with pytest.raises(RuntimeError, match="Publication failed"):
            runner.ingest_table(conn, s3, bucket=BUCKET, table_name="orders")
    advance.assert_not_called()
    assert not s3.mock_calls
