import hashlib

import logging

from pathlib import Path

import pyarrow.parquet as pq

from datetime import datetime

from typing import Any

from uuid import UUID

import pyarrow as pa

def rows_to_arrow(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    uuid_columns: tuple[str, ...] = (),
) -> pa.Table:
    """Convert source rows using an explicit Arrow schema."""
    expected = set(schema.names)
    normalized = []

    for row in rows:
        if set(row) != expected:
            raise ValueError("Row columns do not match expected schema")

        record = row.copy()

        for field in schema:
            value = record[field.name]

            if value is None and not field.nullable:
                raise ValueError(f"Unexpected null: {field.name}")

            if value is not None and field.name in uuid_columns:
                record[field.name] = str(UUID(str(value)))

            if value is not None and pa.types.is_timestamp(field.type) and field.type.tz:
                if not isinstance(value, datetime) or value.utcoffset() is None:
                    raise ValueError(
                        f"Expected timezone-aware timestamp: {field.name}"
                    )

        normalized.append(record)

    return pa.Table.from_pylist(normalized, schema=schema)

logger = logging.getLogger(__name__)

def write_parquet(table: pa.Table, path: Path) -> dict[str, str | int]:
    """Write and validate a Parquet file; return file metadata."""
    path = Path(path)
    file = path.open("xb")

    try:
        with file:
            pq.write_table(table, file, compression="snappy")

        with path.open("rb") as file:
            restored = pq.read_table(file)

        if not restored.schema.equals(table.schema, check_metadata=True):
            raise ValueError("Parquet schema validation failed")

        if restored.num_rows != table.num_rows or not restored.equals(table):
            raise ValueError("Parquet content validation failed")

        with path.open("rb") as file:
            checksum = hashlib.file_digest(file, "sha256").hexdigest()

        metadata = {
            "file_name": path.name,
            "row_count": restored.num_rows,
            "column_count": restored.num_columns,
            "size_bytes": path.stat().st_size,
            "sha256": checksum,
        }

    except Exception:
        path.unlink(missing_ok=True)
        raise

    logger.info(
        "Parquet validated: %d rows, %d bytes",
        metadata["row_count"],
        metadata["size_bytes"],
    )

    return metadata
