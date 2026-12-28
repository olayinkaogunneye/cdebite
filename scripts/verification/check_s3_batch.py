import hashlib
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
from uuid import UUID

import pyarrow as pa

from ingestion.extractors.s3 import S3_SCHEMAS, SOURCE_BUCKET
from ingestion.s3_batch import publish_s3_batch
from ingestion.utils.common.manifest import _manifest_batch_keys
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.common.parquet import write_parquet
from ingestion.utils.common.storage_paths import build_postgres_batch_keys, build_s3_batch_keys

now = datetime(2026, 12, 17, tzinfo=timezone.utc)
for i, (dataset, schema) in enumerate(S3_SCHEMAS.items(), 1):
    batch_id = str(UUID(int=i))
    mode = "full" if i == 1 else "incremental"
    source = {
        "bucket": SOURCE_BUCKET,
        "key": f"cdebite/{dataset}/year=2026/month=10/day=01/part-000.snappy.parquet",
        "etag": '"synthetic"', "size_bytes": 100,
        "last_modified": now.isoformat(), "partition_date": "2026-10-01",
        "version_id": None, "sha256": "a" * 64, "row_count": 1,
    }
    table = pa.Table.from_pylist([{field.name: None for field in schema}], schema=schema)
    enriched = add_ingestion_metadata(
        table, source_system="s3", source_table=dataset, batch_id=batch_id,
        ingested_at=now, extraction_type=mode,
    )
    keys = build_s3_batch_keys(dataset, batch_id, now, source["partition_date"])
    assert f"s3/{dataset}/year=2026/month=10/day=01/ingest_date=2026-12-17/" in keys["data_key"]
    s3 = Mock()
    stored = {}

    def put(**kwargs):
        key = kwargs["Key"]
        assert kwargs["IfNoneMatch"] == "*"
        body = kwargs["Body"]
        data = body if isinstance(body, bytes) else body.read()
        version = f"version-{len(stored) + 1}"
        stored[key] = (data, version, kwargs["ChecksumSHA256"])
        return {"VersionId": version, "ChecksumSHA256": kwargs["ChecksumSHA256"]}

    def head(**kwargs):
        data, version, checksum = stored[kwargs["Key"]]
        assert kwargs["VersionId"] == version
        return {"VersionId": version, "ContentLength": len(data), "ChecksumSHA256": checksum}

    def get(**kwargs):
        data, version, _ = stored[kwargs["Key"]]
        assert kwargs["VersionId"] == version
        return {"VersionId": version, "Body": BytesIO(data)}

    s3.put_object.side_effect = put
    s3.head_object.side_effect = head
    s3.get_object.side_effect = get
    with TemporaryDirectory() as directory:
        path = Path(directory) / "part-000.parquet"
        info = write_parquet(enriched, path)
        args = dict(bucket="synthetic-bucket", dataset=dataset, batch_id=batch_id,
                    ingested_at=now, path=path, source=source, extraction_type=mode)
        result = publish_s3_batch(s3, file_info=info, **args)
        manifest = result["manifest"]
        assert manifest["source_object"] == source
        assert manifest["row_count"] == 1 and manifest["extraction_type"] == mode
        assert manifest["files"][0]["column_count"] == len(schema) + 5
        assert set(stored) == set(keys.values())
        assert hashlib.sha256(stored[keys["data_key"]][0]).hexdigest() == info["sha256"]
        assert hashlib.sha256(stored[keys["manifest_key"]][0]).hexdigest() == result["publication"]["sha256"]
        s3.reset_mock()
        try:
            publish_s3_batch(s3, file_info={**info, "row_count": 2}, **args)
        except ValueError:
            pass
        else:
            raise AssertionError("Invalid row count accepted")
        s3.put_object.assert_not_called()
    print(f"{dataset}: {mode} | partition, data, manifest and count guard: OK")

assert build_postgres_batch_keys("orders", str(UUID(int=1)), now)["data_key"] == (
    "postgresql/orders/ingest_date=2026-12-17/"
    f"batch_id={UUID(int=1)}/part-000.parquet"
)
assert _manifest_batch_keys({
    "source_system": "postgresql", "source_table": "orders",
    "batch_id": str(UUID(int=1)), "ingested_at": now.isoformat(),
}) == build_postgres_batch_keys("orders", str(UUID(int=1)), now)
print("PostgreSQL storage and manifest routing unchanged: OK")
print("Synthetic S3 publication: OK")
