import logging
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from datetime import datetime

logger = logging.getLogger(__name__)

SOURCE_SCHEMA = "cde_capstone_project"

ALLOWED_TABLES = {
    "users",
    "restaurants",
    "couriers",
    "orders",
    "order_items",
    "payments",
}


def extract_full_table(
    conn: psycopg.Connection,
    table_name: str,
) -> list[dict[str, Any]]:
    """Extract all records from an approved source table."""

    if table_name not in ALLOWED_TABLES:
        raise ValueError("Unsupported PostgreSQL source table")

    query = sql.SQL("SELECT * FROM {}").format(
        sql.Identifier(SOURCE_SCHEMA, table_name)
    )

    logger.info("Starting full extraction: %s", table_name)

    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query)
            rows = cur.fetchall()

    except psycopg.Error:
        raise RuntimeError(
            f"Extraction failed: {table_name}"
        ) from None

    logger.info("Extracted %d rows: %s", len(rows), table_name)

    return rows



INCREMENTAL_TABLES = {
    "users",
    "restaurants",
    "orders",
    "payments",
}


def extract_incremental_table(
    conn: psycopg.Connection,
    table_name: str,
    lower: datetime,
    upper: datetime,
) -> list[dict[str, Any]]:
    """Extract records within a bounded updated_at window."""

    if table_name not in INCREMENTAL_TABLES:
        raise ValueError("Table does not support incremental extraction")

    if lower.utcoffset() is None or upper.utcoffset() is None:
        raise ValueError("Extraction bounds must be timezone-aware")

    if lower >= upper:
        raise ValueError("Lower bound must precede upper bound")

    query = sql.SQL(
        "SELECT * FROM {} "
        "WHERE updated_at >= %s AND updated_at < %s"
    ).format(sql.Identifier(SOURCE_SCHEMA, table_name))

    logger.info("Starting incremental extraction: %s", table_name)

    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (lower, upper))
            rows = cur.fetchall()

    except psycopg.Error:
        raise RuntimeError(
            f"Incremental extraction failed: {table_name}"
        ) from None

    logger.info(
        "Extracted %d incremental rows: %s",
        len(rows),
        table_name,
    )

    return rows
