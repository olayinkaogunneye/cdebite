import json
from io import BytesIO
from unittest.mock import Mock

import boto3

from ingestion.extractors.s3 import S3_SCHEMAS, SOURCE_BUCKET, list_source_objects
from ingestion.utils.common.config import load_ingestion_config
from ingestion.utils.s3.object_state import classify_source_objects, load_object_state

config = load_ingestion_config()
source = boto3.client("s3", region_name=config["AWS_SOURCE_REGION"])
destination = boto3.client("s3", region_name=config["AWS_DEST_REGION"])

for dataset in S3_SCHEMAS:
    objects = list_source_objects(source, dataset)
    previous = load_object_state(
        destination, bucket=config["RAW_BUCKET"], dataset=dataset
    )
    assert previous is None, "Unexpected existing state: inspect before continuing"
    initial = classify_source_objects(objects, {})
    assert len(initial["new"]) == len(objects)
    assert not any(initial[name] for name in ("changed", "unchanged", "missing"))
    print(f"{dataset}: {len(initial['new'])} new objects | initial state: OK")

    # Simulate previously committed objects. Nothing is written to AWS.
    first, second = objects[:2]
    missing_key = f"cdebite/{dataset}/year=2026/month=09/day=30/part-000.snappy.parquet"
    receipt = {"manifest_key": "synthetic-manifest.json", "manifest_version_id": "synthetic-version"}
    saved = {
        first["key"]: {**first, **receipt},
        second["key"]: {**second, **receipt, "etag": '"old-etag"'},
        missing_key: {**first, **receipt, "key": missing_key, "partition_date": "2026-09-30"},
    }
    state = {
        "state_version": 1,
        "source_system": "s3",
        "source_bucket": SOURCE_BUCKET,
        "source_dataset": dataset,
        "objects": saved,
    }
    mock = Mock()
    mock.get_object.return_value = {
        "Body": BytesIO(json.dumps(state).encode()), "ETag": '"synthetic-state"'
    }
    recovered = load_object_state(mock, bucket="synthetic", dataset=dataset)
    assert recovered == {"objects": saved, "etag": '"synthetic-state"'}
    result = classify_source_objects(objects, recovered["objects"])
    assert result["unchanged"] == [first]
    assert result["changed"] == [second]
    assert result["new"] == objects[2:]
    assert result["missing"] == [missing_key]
    mock.put_object.assert_not_called()
    print(f"{dataset}: {len(result['new'])} new | 1 changed | 1 unchanged | 1 missing | OK")

print("S3 object-state comparison: OK")
