"""Snowflake session for the CDEBite ingestion service."""
import os
from contextlib import contextmanager
from pathlib import Path

import snowflake.connector


@contextmanager
def ingestion_connection(*, passphrase: str, key_path: Path | None = None):
    """Open a role-restricted session and close it even on failure."""
    org = os.getenv("SNOWFLAKE_ORGANIZATION_NAME", "").strip()
    account = os.getenv("SNOWFLAKE_ACCOUNT_NAME", "").strip()
    if not org or not account:
        raise ValueError("Set SNOWFLAKE_ORGANIZATION_NAME and SNOWFLAKE_ACCOUNT_NAME")
    if not passphrase:
        raise ValueError("Missing ingestion key passphrase")
    key = key_path or Path.home() / ".config/cdebite/snowflake/ingestion_key.p8"
    if not key.is_file():
        raise FileNotFoundError("Ingestion private key missing")
    conn = snowflake.connector.connect(
        account=f"{org}-{account}",
        user="CDEBITE_INGESTION",
        authenticator="SNOWFLAKE_JWT",
        private_key_file=str(key),
        private_key_password=passphrase,
        role="CDEBITE_INGESTION_ROLE",
        warehouse="CDEBITE_PROD_WH",
        database="CDEBITE_DB",
        schema="RAW",
        login_timeout=30,
        network_timeout=60,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("USE SECONDARY ROLES NONE")
        yield conn
    finally:
        conn.close()
