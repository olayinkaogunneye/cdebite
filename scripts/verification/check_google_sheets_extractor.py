"""Read-only live extraction and aggregate type inspection (no raw values)."""
from collections import Counter
from datetime import datetime

from ingestion.extractors.google_sheets import SHEET_HEADERS, extract_google_sheet
from ingestion.utils.google_sheets.connection import DATASETS, connect_google_sheets

EXPECTED_ROWS = dict(zip(DATASETS, (3472, 5, 240, 662), strict=True))
DATE_FIELDS = {
    "courier_shifts_incentives": ("shift_start_ts", "shift_end_ts"),
    "marketing_campaigns_promos": ("start_date", "end_date"),
    "restuarant_commission_contracts": ("effective_from", "effective_to"),
    "support_refunds_disputes": ("created_at",),
}


def value_kind(value, *, date_field: bool) -> str:
    if value is None or (isinstance(value, str) and not value.strip()):
        return "blank"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return type(value).__name__
    if isinstance(value, str) and date_field:
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return "other_text"
        if len(value.strip()) == 10:
            return "iso_date_text"
        return "iso_datetime_aware_text" if parsed.tzinfo is not None else "iso_datetime_naive_text"
    return type(value).__name__


def main() -> None:
    service, ids = connect_google_sheets()
    total = 0
    for dataset in DATASETS:
        rows, source = extract_google_sheet(service, dataset=dataset, spreadsheet_id=ids[dataset])
        headers = SHEET_HEADERS[dataset]
        assert source["row_count"] == len(rows)
        assert source["column_count"] == len(headers)
        assert all(tuple(row) == headers for row in rows)
        print(f"\n{dataset}: {len(rows)} rows | {len(headers)} columns | discovery={EXPECTED_ROWS[dataset]} | blank rows skipped={source['blank_rows_skipped']}")
        for field in headers:
            kinds = Counter(value_kind(row[field], date_field=field in DATE_FIELDS[dataset]) for row in rows)
            print(f"  {field}: {dict(sorted(kinds.items()))}")
        total += len(rows)
    print(f"\nTotal extracted rows: {total}")
    print("Google Sheets extractor: 4/4 OK")


if __name__ == "__main__":
    main()
