from datetime import datetime, timezone
from uuid import UUID

import pyarrow as pa


def add_ingestion_metadata(
    table: pa.Table,
    *,
    source_system: str,
    source_table: str,
    batch_id: str,
    ingested_at: datetime,
    extraction_type: str,
) -> pa.Table:
    """Append consistent batch metadata without changing source columns."""

    if not source_system.strip() or not source_table.strip():
        raise ValueError("Source identifiers must not be empty")

    if extraction_type not in {"full", "incremental"}:
        raise ValueError("Unsupported extraction type")

    if ingested_at.utcoffset() is None:
        raise ValueError("Ingestion timestamp must be timezone-aware")

    metadata = {
        "_source_system": (source_system, pa.string()),
        "_source_table": (source_table, pa.string()),
        "_batch_id": (str(UUID(batch_id)), pa.string()),
        "_ingested_at": (
            ingested_at.astimezone(timezone.utc),
            pa.timestamp("us", tz="UTC"),
        ),
        "_extraction_type": (extraction_type, pa.string()),
    }

    if set(metadata).intersection(table.column_names):
        raise ValueError("Ingestion metadata column already exists")

    for name, (value, dtype) in metadata.items():
        field = pa.field(name, dtype, nullable=False)
        column = pa.array([value] * table.num_rows, type=dtype)
        table = table.append_column(field, column)

    return table
