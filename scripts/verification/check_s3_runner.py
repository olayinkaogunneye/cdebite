"""Offline runner test: real Arrow/Parquet, mocked source and publication/state."""
from pathlib import Path
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion import run_s3 as runner

DATASET = "app_events"
BUCKET = "synthetic-destination"
source_s3, destination_s3 = Mock(), Mock()


def obj(day, etag):
    return {
        "key": f"cdebite/{DATASET}/year=2026/month=10/day={day:02d}/part-000.parquet",
        "etag": etag, "size_bytes": 100,
        "last_modified": "2026-11-25T00:00:00+00:00",
        "partition_date": f"2026-10-{day:02d}",
    }


first, second = obj(1, '"a"'), obj(2, '"b"')
changed, new, missing = obj(2, '"c"'), obj(3, '"d"'), obj(4, '"e"')
state = None
steps, paths, modes = [], [], []


def extract(client, dataset, entry):
    assert client is source_s3 and dataset == DATASET
    steps.append(("extract", entry["key"]))
    table = pa.Table.from_pylist([{"event_id": "synthetic-event"}], schema=runner.S3_SCHEMAS[dataset])
    return table, {**entry, "bucket": runner.SOURCE_BUCKET,
                   "row_count": 1, "sha256": "a" * 64, "version_id": None}


def publish(client, **kwargs):
    assert client is destination_s3
    assert kwargs["bucket"] == BUCKET
    entry = kwargs["source"]
    steps.append(("publish", entry["key"]))
    paths.append(Path(kwargs["path"]))
    modes.append(kwargs["extraction_type"])
    table = pq.ParquetFile(kwargs["path"]).read()
    assert table.num_rows == kwargs["file_info"]["row_count"] == 1
    assert table.num_columns == 18
    assert table["_batch_id"].to_pylist() == [kwargs["batch_id"]]
    assert table["_extraction_type"].to_pylist() == [kwargs["extraction_type"]]
    return {"manifest": {"source_object": entry}, "publication": {}}


def advance(client, *, bucket, dataset, previous, result):
    global state
    assert client is destination_s3 and bucket == BUCKET and dataset == DATASET
    assert previous is state  # latest state receipt, not stale initial state
    entry = result["manifest"]["source_object"]
    steps.append(("advance", entry["key"]))
    records = {} if state is None else dict(state["objects"])
    records[entry["key"]] = entry
    state = {"objects": records, "etag": str(len(steps))}
    return state


def run():
    return runner.ingest_dataset(source_s3, destination_s3, bucket=BUCKET, dataset=DATASET)


with patch.multiple(runner, list_source_objects=Mock(return_value=[first, second]),
                    load_object_state=Mock(side_effect=lambda *a, **k: state),
                    extract_s3_object=Mock(side_effect=extract),
                    publish_s3_batch=Mock(side_effect=publish),
                    advance_object_state=Mock(side_effect=advance)):
    assert run() == {"new": 2, "changed": 0, "unchanged": 0, "missing": 0,
                     "published": 2, "rows": 2}
    assert modes == ["full", "full"]
    assert steps == [(action, entry["key"]) for entry in (first, second)
                     for action in ("extract", "publish", "advance")]
    assert all(not path.exists() for path in paths)
    print("Initial run: two full batches and successive state updates: OK")

    before = len(steps)
    assert run()["published"] == 0 and len(steps) == before
    print("Unchanged rerun: no extraction, publication or state writes: OK")

    state["objects"][missing["key"]] = missing
    runner.list_source_objects.return_value = [first, changed, new]
    assert run() == {"new": 1, "changed": 1, "unchanged": 1, "missing": 1,
                     "published": 2, "rows": 2}
    assert modes[-2:] == ["incremental", "incremental"]
    assert state["objects"][missing["key"]] == missing
    assert steps[before:] == [(action, entry["key"]) for entry in (changed, new)
                             for action in ("extract", "publish", "advance")]
    assert all(not path.exists() for path in paths)
    print("New and changed files processed; missing history preserved: OK")

    runner.list_source_objects.return_value = [first, changed, new, obj(5, '"f"')]
    runner.publish_s3_batch.side_effect = RuntimeError("synthetic publication failure")
    before_state = state
    advances = runner.advance_object_state.call_count
    try:
        run()
    except RuntimeError as exc:
        assert str(exc) == "synthetic publication failure"
    else:
        raise AssertionError("Expected publication failure")
    assert state is before_state and runner.advance_object_state.call_count == advances
    print("Failed publication does not advance object state: OK")

source_s3.assert_not_called()
destination_s3.assert_not_called()
assert not source_s3.mock_calls and not destination_s3.mock_calls
print("Synthetic operational S3 runner: OK")
