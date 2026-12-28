"""Offline conversion checks, then read-only live Sheets-to-Parquet validation."""
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow.parquet as pq

from ingestion.extractors.google_sheets import SHEET_HEADERS, extract_google_sheet
from ingestion.utils.common.metadata import add_ingestion_metadata
from ingestion.utils.common.parquet import write_parquet
from ingestion.utils.google_sheets.connection import DATASETS, connect_google_sheets
from ingestion.utils.google_sheets.schemas import SHEET_SCHEMAS, sheet_rows_to_arrow

EXPECTED_ROWS = dict(zip(DATASETS, (3472, 5, 240, 662), strict=True))
ZONE = "Africa/Lagos"


def test_conversion():
    for dataset in DATASETS:
        assert tuple(SHEET_SCHEMAS[dataset].names) == SHEET_HEADERS[dataset]
        empty = sheet_rows_to_arrow([], dataset=dataset, source_timezone=ZONE)
        assert empty.num_rows == 0 and empty.schema.equals(SHEET_SCHEMAS[dataset])

    dataset = "courier_shifts_incentives"
    row = {
        "shift_id": "synthetic-shift",
        "courier_id": "synthetic-courier",
        "city": "Example",
        "vehicle_type": "bike",
        "shift_start_ts": 46023.5,
        "shift_end_ts": 46024,
        "base_hourly_rate": 1200,
        "peak_bonus_per_order": 12.345,
    }

    def convert(changes):
        return sheet_rows_to_arrow(
            [{**row, **changes}], dataset=dataset, source_timezone=ZONE
        )

    result = convert({}).to_pylist()[0]
    assert result["shift_start_ts"] == datetime(2026, 1, 1, 11, tzinfo=timezone.utc)
    assert result["shift_end_ts"] == datetime(2026, 1, 1, 23, tzinfo=timezone.utc)
    assert result["base_hourly_rate"] == Decimal("1200.000000")
    assert result["peak_bonus_per_order"] == Decimal("12.345000")
    blank = convert({"city": "", "peak_bonus_per_order": 0}).to_pylist()[0]
    assert blank["city"] is None
    assert blank["peak_bonus_per_order"] == Decimal("0")

    for bad in (True, "12", 1.2345678, float("inf")):
        try:
            convert({"base_hourly_rate": bad})
        except ValueError:
            pass
        else:
            raise AssertionError("Invalid numeric cell accepted")

    dataset = "marketing_campaigns_promos"
    campaign = dict.fromkeys(SHEET_HEADERS[dataset])
    campaign.update({"start_date": 46023, "end_date": 46024})
    dates = sheet_rows_to_arrow([campaign], dataset=dataset, source_timezone=ZONE)
    assert dates.to_pylist()[0]["start_date"] == date(2026, 1, 1)
    assert dates.to_pylist()[0]["end_date"] == date(2026, 1, 2)
    try:
        sheet_rows_to_arrow(
            [{**campaign, "start_date": 46023.5}],
            dataset=dataset, source_timezone=ZONE,
        )
    except ValueError:
        pass
    else:
        raise AssertionError("Fractional date accepted")

    print("Synthetic conversion, type guards and empty schemas: OK")


def main():
    test_conversion()
    service, ids = connect_google_sheets()
    total = 0

    for dataset in DATASETS:
        rows, source = extract_google_sheet(
            service, dataset=dataset, spreadsheet_id=ids[dataset]
        )
        typed = sheet_rows_to_arrow(
            rows, dataset=dataset, source_timezone=source["timezone"]
        )
        assert typed.num_rows == source["row_count"] == len(rows)
        assert typed.schema.equals(SHEET_SCHEMAS[dataset])

        enriched = add_ingestion_metadata(
            typed,
            source_system="google_sheets",
            source_table=dataset,
            batch_id=str(uuid4()),
            ingested_at=datetime.now(timezone.utc),
            extraction_type="full",
        )
        assert enriched.num_columns == typed.num_columns + 5
        assert enriched.select(typed.column_names).equals(typed)

        with TemporaryDirectory() as directory:
            path = Path(directory) / "part-000.parquet"
            info = write_parquet(enriched, path)
            restored = pq.read_table(path)
            assert restored.schema.equals(enriched.schema, check_metadata=True)
            assert restored.equals(enriched)
            assert info["row_count"] == len(rows)
            assert info["column_count"] == enriched.num_columns
            assert info["size_bytes"] == path.stat().st_size
            assert len(bytes.fromhex(info["sha256"])) == 32

        print(
            f"{dataset}: {len(rows)} rows | baseline={EXPECTED_ROWS[dataset]} | "
            f"{typed.num_columns} source columns | {enriched.num_columns} raw columns | "
            f"{info['size_bytes']} bytes | round-trip OK"
        )
        total += len(rows)

    print(f"Total validated rows: {total}")
    print("Google Sheets Parquet validation: 4/4 OK")
    print("Temporary files cleaned up; no S3 uploads or source writes")


if __name__ == "__main__":
    main()
