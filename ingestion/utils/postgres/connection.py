import psycopg


def connect_postgres(credentials: dict[str, str]) -> psycopg.Connection:
    """Open a PostgreSQL connection for read-only extraction."""
    try:
        conn = psycopg.connect(
            host=credentials["host"],
            port=5432,
            dbname=credentials["database_name"],
            user=credentials["username"],
            password=credentials["password"],
            sslmode="require",
            connect_timeout=15,
        )
    except psycopg.OperationalError:
        raise RuntimeError("PostgreSQL connection failed") from None

    conn.read_only = True
    return conn
