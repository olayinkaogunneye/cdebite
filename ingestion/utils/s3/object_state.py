import hashlib
import json
from contextlib import closing

from botocore.exceptions import ClientError

from ingestion.extractors.s3 import S3_SCHEMAS, SOURCE_BUCKET

IDENTITY_FIELDS = ("etag", "size_bytes", "last_modified", "partition_date")


def _state_key(dataset: str) -> str:
    if dataset not in S3_SCHEMAS:
        raise ValueError("Unsupported S3 source dataset")
    return f"state/s3/{dataset}.json"


def load_object_state(s3, *, bucket: str, dataset: str) -> dict | None:
    """Read the committed source-object inventory and its destination ETag."""
    key = _state_key(dataset)
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "NoSuchKey":
            return None
        raise

    with closing(response["Body"]) as body:
        state = json.loads(body.read())

    if (
        state["state_version"] != 1
        or state["source_system"] != "s3"
        or state["source_bucket"] != SOURCE_BUCKET
        or state["source_dataset"] != dataset
        or not isinstance(state["objects"], dict)
        or not response.get("ETag")
    ):
        raise ValueError("Invalid S3 object state")

    for source_key, obj in state["objects"].items():
        if (
            not source_key.startswith(f"cdebite/{dataset}/")
            or obj["key"] != source_key
            or any(field not in obj for field in IDENTITY_FIELDS)
            or not obj.get("manifest_key")
            or not obj.get("manifest_version_id")
            or obj["manifest_version_id"] == "null"
        ):
            raise ValueError("Invalid committed object entry")

    return {"objects": state["objects"], "etag": response["ETag"]}


def classify_source_objects(objects: list[dict], previous_objects: dict) -> dict:
    """Compare a current listing with successfully committed source objects."""
    result = {"new": [], "changed": [], "unchanged": [], "missing": []}
    seen = set()

    for obj in objects:
        key = obj["key"]
        if key in seen:
            raise ValueError(f"Duplicate source object key: {key}")
        seen.add(key)

        if key not in previous_objects:
            result["new"].append(obj)
        elif any(obj[field] != previous_objects[key][field] for field in IDENTITY_FIELDS):
            result["changed"].append(obj)
        else:
            result["unchanged"].append(obj)

    result["missing"] = sorted(set(previous_objects) - seen)
    return result


def advance_object_state(
    s3, *, bucket: str, dataset: str, previous: dict | None, result: dict
) -> dict:
    """Record one verified committed source object; return the new state."""
    key = _state_key(dataset)
    manifest = result["manifest"]
    receipt = result["publication"]
    source = manifest["source_object"]

    if (
        manifest.get("manifest_version") != 1
        or manifest.get("status") != "committed"
        or manifest.get("source_system") != "s3"
        or manifest.get("source_table") != dataset
        or source.get("bucket") != SOURCE_BUCKET
        or not source["key"].startswith(f"cdebite/{dataset}/")
        or any(field not in source for field in IDENTITY_FIELDS)
        or not receipt.get("version_id")
        or receipt["version_id"] == "null"
        or not receipt["key"].startswith(f"manifests/s3/{dataset}/")
    ):
        raise ValueError("Expected a verified committed S3 batch")

    payload = json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    if receipt.get("sha256") != hashlib.sha256(payload).hexdigest():
        raise ValueError("Manifest receipt checksum mismatch")

    objects = {} if previous is None else dict(previous["objects"])
    objects[source["key"]] = {
        **source,
        "manifest_key": receipt["key"],
        "manifest_version_id": receipt["version_id"],
        "manifest_sha256": receipt["sha256"],
    }
    state = {
        "state_version": 1,
        "source_system": "s3",
        "source_bucket": SOURCE_BUCKET,
        "source_dataset": dataset,
        "objects": objects,
    }
    condition = (
        {"IfNoneMatch": "*"} if previous is None
        else {"IfMatch": previous["etag"]}
    )
    response = s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(state, sort_keys=True, allow_nan=False).encode("utf-8"),
        ContentType="application/json",
        **condition,
    )
    if not response.get("ETag") or response.get("VersionId") in (None, "", "null"):
        raise RuntimeError("State write uncertain; reload and reconcile before continuing")

    return {"objects": objects, "etag": response["ETag"]}
