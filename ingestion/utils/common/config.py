import os


def load_ingestion_config() -> dict[str, str]:
    """Load and validate required ingestion settings."""
    required = (
        "AWS_SOURCE_REGION",
        "AWS_DEST_REGION",
        "RAW_BUCKET",
        "POSTGRES_SSM_PARAMETER",
    )

    config = {}

    for name in required:
        value = os.getenv(name)

        if value is None or not value.strip():
            raise ValueError(f"Missing required configuration: {name}")

        config[name] = value.strip()

    return config
