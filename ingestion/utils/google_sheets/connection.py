"""Read-only Google Sheets client and private source mapping."""
import json
import os
from pathlib import Path

DATASETS = (
    "courier_shifts_incentives",
    "marketing_campaigns_promos",
    "restuarant_commission_contracts",
    "support_refunds_disputes",
)


def _configured_file(name: str) -> Path:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing environment variable: {name}")
    path = Path(os.path.expandvars(value)).expanduser()
    if not path.is_file():
        raise ValueError(f"Configured file not found: {name}")
    return path


def connect_google_sheets():
    """Return a Sheets API client and the four configured private IDs."""
    from google.oauth2.service_account import Credentials
    from googleapiclient.discovery import build

    config_path = _configured_file("GOOGLE_SPREADSHEETS_CONFIG")
    key_path = _configured_file("GOOGLE_APPLICATION_CREDENTIALS")
    try:
        ids = json.loads(config_path.read_text(encoding="utf-8"))
        if (
            not isinstance(ids, dict)
            or set(ids) != set(DATASETS)
            or any(not isinstance(v, str) or not v.strip() for v in ids.values())
        ):
            raise ValueError("Invalid spreadsheet mapping")
        ids = {name: value.strip() for name, value in ids.items()}
        if len(set(ids.values())) != len(DATASETS):
            raise ValueError("Duplicate spreadsheet IDs")
        credentials = Credentials.from_service_account_file(
            str(key_path),
            scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
        )
        service = build("sheets", "v4", credentials=credentials, cache_discovery=False)
    except Exception:
        raise RuntimeError("Google Sheets configuration or client initialization failed") from None
    return service, ids
