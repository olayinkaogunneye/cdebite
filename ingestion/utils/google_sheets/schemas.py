"""Explicit Arrow schemas and cell conversion for Google Sheets snapshots."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pyarrow as pa

from ingestion.utils.common.parquet import rows_to_arrow

TEXT = pa.string()
NUMBER = pa.decimal128(18, 6)
DATE = pa.date32()
TIMESTAMP = pa.timestamp("us", tz="UTC")

SHEET_SCHEMAS = {
    "courier_shifts_incentives": pa.schema([
        ("shift_id", TEXT),
        ("courier_id", TEXT),
        ("city", TEXT),
        ("vehicle_type", TEXT),
        ("shift_start_ts", TIMESTAMP),
        ("shift_end_ts", TIMESTAMP),
        ("base_hourly_rate", NUMBER),
        ("peak_bonus_per_order", NUMBER),
    ]),
    "marketing_campaigns_promos": pa.schema([
        ("campaign_promo_id", TEXT),
        ("campaign_name", TEXT),
        ("promo_code", TEXT),
        ("discount_type", TEXT),
        ("discount_value", NUMBER),
        ("min_order_subtotal", NUMBER),
        ("start_date", DATE),
        ("end_date", DATE),
        ("target_city", TEXT),
    ]),
    "restuarant_commission_contracts": pa.schema([
        ("contract_id", TEXT),
        ("restaurant_id", TEXT),
        ("restaurant_name", TEXT),
        ("commission_pct", NUMBER),
        ("onboarding_fee", NUMBER),
        ("effective_from", DATE),
        ("effective_to", DATE),
    ]),
    "support_refunds_disputes": pa.schema([
        ("ticket_id", TEXT),
        ("order_id", TEXT),
        ("reason", TEXT),
        ("refund_amount", NUMBER),
        ("status", TEXT),
        ("created_at", TIMESTAMP),
    ]),
}

SHEETS_EPOCH = datetime(1899, 12, 30)
MICROSECONDS_PER_DAY = Decimal(86400000000)
EXPECTED_TIMEZONE = "Africa/Lagos"
DECIMAL_UNIT = Decimal("0.000001")
DECIMAL_LIMIT = Decimal("1000000000000")


def _number(value) -> Decimal:
    """Convert the API's int/float representation without binary float expansion."""
    if type(value) not in (int, float):
        raise ValueError("Expected numeric cell")
    number = Decimal(str(value))
    if not number.is_finite():
        raise ValueError("Non-finite number")
    return number


def _convert_cell(value, dtype: pa.DataType, source_zone: ZoneInfo):
    if value is None or (isinstance(value, str) and not value.strip()):
        return None

    if pa.types.is_string(dtype):
        if not isinstance(value, str):
            raise ValueError("Expected text")
        return value

    if pa.types.is_decimal(dtype):
        number = _number(value)
        if abs(number) >= DECIMAL_LIMIT:
            raise ValueError("Decimal precision exceeded")
        fixed = number.quantize(DECIMAL_UNIT)
        if fixed != number:
            raise ValueError("Decimal scale exceeded")
        return fixed

    if pa.types.is_date32(dtype):
        serial = _number(value)
        if serial != serial.to_integral_value():
            raise ValueError("Unexpected time component in date")
        return (SHEETS_EPOCH + timedelta(days=int(serial))).date()

    if pa.types.is_timestamp(dtype):
        serial = _number(value)
        microseconds = int(round(serial * MICROSECONDS_PER_DAY))
        local_time = SHEETS_EPOCH + timedelta(microseconds=microseconds)
        # Policy: workbook wall-clock time is interpreted in the workbook zone.
        return local_time.replace(tzinfo=source_zone).astimezone(timezone.utc)

    raise TypeError("Unsupported Google Sheets field type")


def sheet_rows_to_arrow(
    rows: list[dict],
    *,
    dataset: str,
    source_timezone: str,
) -> pa.Table:
    """Normalize source cells to an explicit schema before writing Parquet."""
    if dataset not in SHEET_SCHEMAS:
        raise ValueError("Unknown Google Sheets dataset")
    if source_timezone != EXPECTED_TIMEZONE:
        raise ValueError("Unexpected workbook timezone; review timestamp policy")
    source_zone = ZoneInfo(source_timezone)
    schema = SHEET_SCHEMAS[dataset]
    expected = set(schema.names)
    normalized = []

    for row_number, row in enumerate(rows, start=1):
        if set(row) != expected:
            raise ValueError(f"{dataset}: extracted row {row_number}: unexpected columns")
        record = {}
        for field in schema:
            try:
                record[field.name] = _convert_cell(row[field.name], field.type, source_zone)
            except (ValueError, TypeError, ArithmeticError, OverflowError):
                raise ValueError(
                    f"{dataset}: extracted row {row_number}: invalid {field.name}"
                ) from None
        normalized.append(record)

    return rows_to_arrow(normalized, schema)
