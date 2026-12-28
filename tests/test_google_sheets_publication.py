"""Offline publication checks. No cloud credentials or clients are used."""
import base64
import hashlib
import json
from datetime import datetime, timezone
from io import BytesIO
from unittest.mock import Mock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError

from ingestion import run_google_sheets as runner
from ingestion.extractors.google_sheets import SHEET_HEADERS
from ingestion.google_sheets_batch import publish_google_sheets_batch
from ingestion.utils.common.storage_paths import build_google_sheets_batch_keys
from ingestion.utils.google_sheets.connection import DATASETS


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.calls = []
        self.bad_checksum = False

    def put_object(self, *, Key, Body, IfNoneMatch, ChecksumSHA256, **kwargs):
        assert IfNoneMatch == "*"
        if Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"},
                               "ResponseMetadata": {"HTTPStatusCode": 412}}, "PutObject")
        data = Body if isinstance(Body, bytes) else Body.read()
        assert base64.b64encode(hashlib.sha256(data).digest()).decode() == ChecksumSHA256
        version = str(uuid4())
        self.objects[Key] = (data, version, ChecksumSHA256)
        self.calls.append("manifest" if Key.endswith(".json") else "data")
        return {"VersionId": version, "ChecksumSHA256": ChecksumSHA256}

    def head_object(self, *, Key, VersionId=None, **kwargs):
        data, version, checksum = self.objects[Key]
        assert VersionId in (None, version)
        self.calls.append("verify")
        return {"VersionId": version, "ContentLength": len(data),
                "ChecksumSHA256": "wrong" if self.bad_checksum else checksum}

    def get_object(self, *, Key, VersionId=None, **kwargs):
        data, version, _ = self.objects[Key]
        assert VersionId in (None, version)
        self.calls.append("read-back")
        return {"Body": BytesIO(data), "VersionId": version}


def source_info(dataset):
    return dict(spreadsheet_title=dataset, worksheet="Sheet1", timezone="Africa/Lagos",
                locale="en_US", value_render_option="UNFORMATTED_VALUE",
                date_time_render_option="SERIAL_NUMBER", row_count=1,
                column_count=len(SHEET_HEADERS[dataset]), blank_rows_skipped=0)


@pytest.mark.parametrize("dataset", DATASETS)
def test_full_snapshot(dataset, monkeypatch):
    s3 = MemoryS3()
    source = source_info(dataset)
    source["spreadsheet_id"] = "excluded-test-id"
    row = dict.fromkeys(SHEET_HEADERS[dataset])
    row[SHEET_HEADERS[dataset][0]] = "example"
    monkeypatch.setattr(runner, "extract_google_sheet", Mock(return_value=([row], source)))
    writer = Mock(wraps=runner.write_parquet)
    monkeypatch.setattr(runner, "write_parquet", writer)
    result = runner.ingest_sheet(None, s3, bucket="test", dataset=dataset,
                                 spreadsheet_id="excluded-test-id")
    assert not writer.call_args.args[1].exists()
    assert s3.calls == ["data", "verify", "manifest", "read-back"]
    m = result["manifest"]
    receipt = result["publication"]
    payload, version, _ = s3.objects[receipt["key"]]
    assert json.loads(payload) == m and version == receipt["version_id"]
    assert b"excluded-test-id" not in payload
    assert m["extraction_type"] == "full" and m["status"] == "committed"
    assert m["row_count"] == 1 and m["source_sheet"]["worksheet"] == "Sheet1"
    assert m["files"][0]["column_count"] == len(row) + 5
    assert m["files"][0]["version_id"] == s3.objects[m["files"][0]["key"]][1]
    assert receipt["key"].startswith(f"manifests/google_sheets/{dataset}/")
    assert len(s3.objects) == 2


def prepared(tmp_path):
    dataset = DATASETS[0]
    path = tmp_path / "part-000.parquet"
    path.write_bytes(b"synthetic bytes for storage testing only")
    info = dict(file_name=path.name, row_count=1, column_count=len(SHEET_HEADERS[dataset])+5,
                size_bytes=path.stat().st_size, sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    return dict(bucket="test", dataset=dataset, batch_id=str(uuid4()),
                ingested_at=datetime(2026, 12, 19, tzinfo=timezone.utc),
                path=path, file_info=info, source=source_info(dataset))


def test_count_guard(tmp_path):
    args = prepared(tmp_path)
    args["source"]["row_count"] = 2
    s3 = MemoryS3()
    with pytest.raises(ValueError):
        publish_google_sheets_batch(s3, **args)
    assert not s3.objects


def test_verification_failure_blocks_manifest(tmp_path):
    s3 = MemoryS3()
    s3.bad_checksum = True
    with pytest.raises(ValueError):
        publish_google_sheets_batch(s3, **prepared(tmp_path))
    assert s3.calls == ["data", "verify"]


def test_recover_same_batch_and_reject_conflict(tmp_path):
    s3 = MemoryS3()
    args = prepared(tmp_path)
    first = publish_google_sheets_batch(s3, **args)
    assert publish_google_sheets_batch(s3, **args) == first
    args["source"]["blank_rows_skipped"] = 1
    with pytest.raises(ValueError):
        publish_google_sheets_batch(s3, **args)
    assert len(s3.objects) == 2


def test_utc_partition():
    stamp = datetime.fromisoformat("2026-12-19T00:30:00+01:00")
    keys = build_google_sheets_batch_keys(DATASETS[0], str(uuid4()), stamp)
    assert all("/ingest_date=2026-12-18/" in key for key in keys.values())
