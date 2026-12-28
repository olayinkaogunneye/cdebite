import hashlib
import json
from io import BytesIO
from unittest.mock import Mock

from botocore.exceptions import ClientError

from ingestion.extractors.s3 import SOURCE_BUCKET
from ingestion.utils.s3.object_state import advance_object_state, classify_source_objects, load_object_state

s3 = Mock()
args = {"bucket": "synthetic-bucket", "dataset": "app_events"}


def batch(day, etag):
    source = {
        "key": f"cdebite/app_events/year=2026/month=10/day={day:02d}/part-000.snappy.parquet",
        "etag": etag,
        "size_bytes": 100,
        "last_modified": "2026-11-25T21:25:18+00:00",
        "partition_date": f"2026-10-{day:02d}",
        "bucket": SOURCE_BUCKET,
        "version_id": None,
        "sha256": "a" * 64,
        "row_count": 1,
    }
    manifest = {
        "manifest_version": 1,
        "status": "committed",
        "source_system": "s3",
        "source_table": "app_events",
        "source_object": source,
    }
    payload = json.dumps(manifest, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return {"manifest": manifest, "publication": {
        "key": f"manifests/s3/app_events/day={day:02d}/batch.json",
        "version_id": f"manifest-{day}-{etag}",
        "sha256": hashlib.sha256(payload).hexdigest(),
    }}


first, second, changed = batch(1, '"old"'), batch(2, '"second"'), batch(1, '"new"')
s3.put_object.return_value = {"ETag": '"state-1"', "VersionId": "v1"}
state1 = advance_object_state(s3, **args, previous=None, result=first)
write = s3.put_object.call_args.kwargs
assert write["IfNoneMatch"] == "*"
assert write["Key"] == "state/s3/app_events.json"
assert len(state1["objects"]) == 1
s3.get_object.return_value = {"Body": BytesIO(write["Body"]), "ETag": state1["etag"]}
assert load_object_state(s3, **args) == state1
print("Initial state created and recovered: OK")

s3.put_object.return_value = {"ETag": '"state-2"', "VersionId": "v2"}
state2 = advance_object_state(s3, **args, previous=state1, result=second)
assert s3.put_object.call_args.kwargs["IfMatch"] == state1["etag"]
assert len(state2["objects"]) == 2 and len(state1["objects"]) == 1
print("New object added; previous entry preserved: OK")

s3.put_object.return_value = {"ETag": '"state-3"', "VersionId": "v3"}
state3 = advance_object_state(s3, **args, previous=state2, result=changed)
key1 = first["manifest"]["source_object"]["key"]
assert state3["objects"][key1]["etag"] == '"new"'
assert state2["objects"][key1]["etag"] == '"old"'
assert len(state3["objects"]) == 2
current = [changed["manifest"]["source_object"], second["manifest"]["source_object"]]
classification = classify_source_objects(current, state3["objects"])
assert len(classification["unchanged"]) == 2
assert not any(classification[x] for x in ("new", "changed", "missing"))
print("Changed object replaced; unchanged rerun skips both: OK")

s3.put_object.reset_mock()
invalid = batch(3, '"third"')
invalid["publication"]["sha256"] = "0" * 64
try:
    advance_object_state(s3, **args, previous=state3, result=invalid)
except ValueError:
    pass
else:
    raise AssertionError("Invalid receipt accepted")
s3.put_object.assert_not_called()
print("Invalid publication receipt rejected before state write: OK")

s3.put_object.side_effect = ClientError(
    {"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}},
    "PutObject",
)
try:
    advance_object_state(s3, **args, previous=state2, result=changed)
except ClientError as exc:
    assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 412
else:
    raise AssertionError("Conditional conflict ignored")
print("Conditional state conflict propagates: OK")
print("Synthetic S3 state advancement: OK")
