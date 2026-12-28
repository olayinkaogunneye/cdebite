import json

import boto3
from botocore.exceptions import BotoCoreError, ClientError


def get_postgres_credentials(region: str, parameter_name: str) -> dict[str, str]:
    """Retrieve and validate PostgreSQL credentials from AWS SSM."""
    try:
        ssm = boto3.client("ssm", region_name=region)

        response = ssm.get_parameter(
            Name=parameter_name,
            WithDecryption=True,
        )
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        raise RuntimeError(f"SSM retrieval failed: {code}") from None
    except BotoCoreError:
        raise RuntimeError("AWS connection or credential error") from None

    try:
        credentials = json.loads(response["Parameter"]["Value"])
    except (KeyError, TypeError, json.JSONDecodeError):
        raise ValueError("SSM parameter is not valid credential JSON") from None

    required = ("username", "password", "host", "database_name")

    if not isinstance(credentials, dict):
        raise ValueError("SSM credentials must be a JSON object")

    for key in required:
        value = credentials.get(key)

        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Missing or invalid credential field: {key}")

    return {key: credentials[key] for key in required}
