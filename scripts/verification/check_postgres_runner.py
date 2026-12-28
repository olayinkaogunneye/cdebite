from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, Mock, patch

import pyarrow.parquet as pq

from ingestion import run_postgres as runner

upper = datetime(2026, 12, 17, tzinfo=timezone.utc)
previous = {"upper": upper - timedelta(days=1), "etag": '"state-v1"'}
conn = MagicMock()
s3 = Mock()
cur = conn.cursor.return_value.__enter__.return_value
ops = Mock()
ops.full.return_value = []
ops.incremental.return_value = []


def publish(client, **kwargs):
    assert client is s3
    table = pq.read_table(kwargs["path"])
    assert table.num_rows == kwargs["file_info"]["row_count"] == 0
    assert table.num_columns == len(runner.POSTGRES_SCHEMAS[kwargs["table_name"]]) + 5
    return {"manifest": {"extraction_type": kwargs["extraction_type"]},
            "publication": {"version_id": "simulated-version"}}


ops.publish.side_effect = publish
with patch.multiple(runner, load_watermark=ops.load,
                    extract_full_table=ops.full,
                    extract_incremental_table=ops.incremental,
                    publish_postgres_batch=ops.publish,
                    advance_watermark=ops.advance):
    for name, state, mode in (("orders", None, "full"),
                              ("orders", previous, "incremental"),
                              ("couriers", None, "full")):
        ops.reset_mock()
        ops.load.return_value = state
        cur.fetchone.side_effect = [(upper,), (0,)] if name == "orders" else [(0,)]
        result = runner.ingest_table(conn, s3, bucket="synthetic-bucket", table_name=name)
        args = ops.publish.call_args.kwargs
        assert args["extraction_type"] == mode
        assert not args["path"].exists()
        if name == "couriers":
            assert args["lower"] is args["upper"] is None
            assert [c[0] for c in ops.mock_calls] == ["full", "publish"]
        elif state is None:
            assert args["lower"] is None and args["upper"] == upper
            assert [c[0] for c in ops.mock_calls] == ["load", "full", "publish", "advance"]
        else:
            lower = previous["upper"] - timedelta(minutes=5)
            ops.incremental.assert_called_once_with(conn, name, lower, upper)
            assert args["lower"] == lower and args["upper"] == upper
            assert [c[0] for c in ops.mock_calls] == ["load", "incremental", "publish", "advance"]
        if name == "orders":
            assert ops.advance.call_args.kwargs["result"] == result
        print(f"{name} | {mode} | routing and state order: OK")

    ops.reset_mock()
    ops.load.return_value = previous
    cur.fetchone.side_effect = [(upper,), (0,)]
    ops.publish.side_effect = RuntimeError("Simulated publication failure")
    try:
        runner.ingest_table(conn, s3, bucket="synthetic-bucket", table_name="orders")
    except RuntimeError as exc:
        assert str(exc) == "Simulated publication failure"
    else:
        raise AssertionError("Failure swallowed")
    ops.advance.assert_not_called()
    print("Failed publication does not advance watermark: OK")

assert not s3.mock_calls
print("Synthetic operational runner test: OK")
