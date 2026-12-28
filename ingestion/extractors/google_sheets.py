"""Read raw cell values from the four configured Google Sheets trackers."""
import logging

from ingestion.utils.google_sheets.connection import DATASETS

logger = logging.getLogger(__name__)

SHEET_HEADERS = {
    "courier_shifts_incentives": (
        "shift_id", "courier_id", "city", "vehicle_type", "shift_start_ts",
        "shift_end_ts", "base_hourly_rate", "peak_bonus_per_order",
    ),
    "marketing_campaigns_promos": (
        "campaign_promo_id", "campaign_name", "promo_code", "discount_type",
        "discount_value", "min_order_subtotal", "start_date", "end_date", "target_city",
    ),
    "restuarant_commission_contracts": (
        "contract_id", "restaurant_id", "restaurant_name", "commission_pct",
        "onboarding_fee", "effective_from", "effective_to",
    ),
    "support_refunds_disputes": (
        "ticket_id", "order_id", "reason", "refund_amount", "status", "created_at",
    ),
}
TAB = "Sheet1"


def _blank(value) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def extract_google_sheet(service, *, dataset: str, spreadsheet_id: str) -> tuple[list[dict], dict]:
    """Return raw row dictionaries and non-secret source provenance."""
    if dataset not in DATASETS or not spreadsheet_id.strip():
        raise ValueError("Invalid Google Sheets source configuration")
    try:
        metadata = service.spreadsheets().get(
            spreadsheetId=spreadsheet_id,
            fields="properties(title,timeZone,locale),sheets(properties(title))",
        ).execute()
    except Exception:
        raise RuntimeError(f"{dataset}: spreadsheet metadata request failed") from None
    props = metadata.get("properties", {})
    tabs = [sheet["properties"]["title"] for sheet in metadata.get("sheets", [])]
    if props.get("title") != dataset or tabs != [TAB]:
        raise ValueError(f"{dataset}: unexpected workbook title or worksheet structure")
    if not props.get("timeZone") or not props.get("locale"):
        raise ValueError(f"{dataset}: missing timezone or locale metadata")
    try:
        response = service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=TAB,
            majorDimension="ROWS",
            valueRenderOption="UNFORMATTED_VALUE",
            dateTimeRenderOption="SERIAL_NUMBER",
        ).execute()
    except Exception:
        raise RuntimeError(f"{dataset}: worksheet values request failed") from None

    values = response.get("values", [])
    headers = SHEET_HEADERS[dataset]
    if not values or tuple(values[0]) != headers:
        raise ValueError(f"{dataset}: missing or unexpected source headers")

    rows = []
    blank_rows = 0
    width = len(headers)
    for number, cells in enumerate(values[1:], start=2):
        if any(not _blank(value) for value in cells[width:]):
            raise ValueError(f"{dataset}: populated cells beyond header width at row {number}")
        if all(_blank(value) for value in cells):
            blank_rows += 1
            continue
        padded = list(cells[:width]) + [None] * max(0, width - len(cells))
        rows.append(dict(zip(headers, padded, strict=True)))

    provenance = {
        "spreadsheet_title": dataset,
        "worksheet": TAB,
        "timezone": props["timeZone"],
        "locale": props["locale"],
        "value_render_option": "UNFORMATTED_VALUE",
        "date_time_render_option": "SERIAL_NUMBER",
        "row_count": len(rows),
        "column_count": width,
        "blank_rows_skipped": blank_rows,
    }
    logger.info("Google Sheets extracted: %s | %d rows | %d columns | %d blank rows skipped",
                dataset, len(rows), width, blank_rows)
    return rows, provenance
