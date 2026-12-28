import json
from contextlib import closing
from datetime import datetime, timezone

from botocore.exceptions import ClientError

from ingestion.extractors.postgres import INCREMENTAL_TABLES
from ingestion.utils.common.storage_paths import build_postgres_batch_keys


def _state_key(table_name: str) -> str:
    if table_name not in INCREMENTAL_TABLES:
        raise ValueError("Table does not support watermarks")

    return f"state/postgresql/{table_name}.json"


def _timestamp(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)

    if timestamp.utcoffset() is None:
        raise ValueError("Watermark must be timezone-aware")

    return timestamp.astimezone(timezone.utc)


def load_watermark(
    s3, *, bucket: str, table_name: str
) -> dict | None:
    """Read the current extraction boundary and S3 ETag."""

    key = _state_key(table_name)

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
        or state["source_table"] != table_name
        or state["source_system"] != "postgresql"
        or not response.get("ETag")
    ):
        raise ValueError("Invalid watermark state")

    return {
        "upper": _timestamp(state["upper"]),
        "etag": response["ETag"],
    }


def advance_watermark(
    s3,
    *,
    bucket: str,
    table_name: str,
    previous: dict | None,
    result: dict,
) -> None:
    """Advance state using the result of a successful batch publication."""

    key = _state_key(table_name)

    manifest = result["manifest"]
    receipt = result["publication"]

    if (
        manifest["status"] != "committed"
        or manifest["source_system"] != "postgresql"
        or manifest["source_table"] != table_name
        or not receipt.get("version_id")
        or receipt["version_id"] == "null"
    ):
        raise ValueError("Expected a verified committed batch")

    keys = build_postgres_batch_keys(
        table_name,
        manifest["batch_id"],
        _timestamp(manifest["ingested_at"]),
    )

    if receipt["key"] != keys["manifest_key"]:
        raise ValueError("Unexpected manifest key")

    bounds = manifest["watermark"]
    upper = _timestamp(bounds["upper"])

    if previous is None:

        if (
            manifest["extraction_type"] != "full"
            or bounds["lower"] is not None
        ):
            raise ValueError("Initial watermark requires a full batch")

        condition = {"IfNoneMatch": "*"}

    else:

        if (
            manifest["extraction_type"] != "incremental"
            or not _timestamp(bounds["lower"]) <= previous["upper"] < upper
        ):
            raise ValueError("Watermark must advance without a gap")

        condition = {"IfMatch": previous["etag"]}

    state = {
        "state_version": 1,
        "source_system": "postgresql",
        "source_table": table_name,
        "upper": upper.isoformat(),
        "batch_id": manifest["batch_id"],
        "manifest_key": receipt["key"],
        "manifest_version_id": receipt["version_id"],
    }

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(state, sort_keys=True).encode("utf-8"),
        ContentType="application/json",
        **condition,
    )