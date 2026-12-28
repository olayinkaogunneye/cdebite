"""Interactive, read-only smoke test. Run from the project root."""
from getpass import getpass

from ingestion.utils.snowflake.connection import ingestion_connection


def main():
    expected = (
        "CDEBITE_INGESTION", "CDEBITE_INGESTION_ROLE",
        "CDEBITE_PROD_WH", "CDEBITE_DB", "RAW",
    )
    with ingestion_connection(passphrase=getpass("Ingestion key passphrase: ")) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), "
                "CURRENT_DATABASE(), CURRENT_SCHEMA()"
            )
            if cur.fetchone() != expected:
                raise RuntimeError("Unexpected Snowflake session context")
            print("Ingestion user, role, warehouse, database and schema: OK")
            cur.execute("LIST @CDEBITE_DB.RAW.CDEBITE_INGEST_STAGE")
            print("Stage listing: OK | Files:", sum(1 for _ in cur))
    if not conn.is_closed():
        raise RuntimeError("Connection did not close")
    print("Connection closed: OK")


if __name__ == "__main__":
    main()
