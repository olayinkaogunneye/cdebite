"""Read-only metadata readiness check; no identifiers or cell values printed."""
import json
import os
from pathlib import Path

from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

DATASETS = (
    "courier_shifts_incentives",
    "marketing_campaigns_promos",
    "restuarant_commission_contracts",
    "support_refunds_disputes",
)


def configured_file(name: str) -> Path:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"Missing environment variable: {name}")
    path = Path(os.path.expandvars(value)).expanduser()
    if not path.is_file():
        raise SystemExit(f"Configured file not found: {name}")
    return path


def main() -> None:
    config_path = configured_file("GOOGLE_SPREADSHEETS_CONFIG")
    key_path = configured_file("GOOGLE_APPLICATION_CREDENTIALS")
    try:
        ids = json.loads(config_path.read_text(encoding="utf-8"))
        if (
            not isinstance(ids, dict)
            or set(ids) != set(DATASETS)
            or any(not isinstance(v, str) or not v.strip() for v in ids.values())
            or len(set(ids.values())) != len(DATASETS)
        ):
            raise ValueError("Invalid spreadsheet mapping")
        credentials = Credentials.from_service_account_file(
            str(key_path),
            scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
        )
        service = build("sheets", "v4", credentials=credentials, cache_discovery=False)
    except Exception:
        raise SystemExit("Google Sheets configuration or client initialization failed") from None
    print("Credential and spreadsheet configuration: OK")
    for name in DATASETS:
        try:
            result = service.spreadsheets().get(
                spreadsheetId=ids[name],
                fields="properties(title,timeZone,locale),sheets(properties(title))",
            ).execute()
        except HttpError as exc:
            raise SystemExit(f"{name}: metadata request failed (HTTP {exc.resp.status})") from None
        except Exception:
            raise SystemExit(f"{name}: authentication or metadata request failed") from None
        props = result.get("properties", {})
        tabs = [sheet["properties"]["title"] for sheet in result.get("sheets", [])]
        if props.get("title") != name or tabs != ["Sheet1"]:
            raise SystemExit(f"{name}: workbook title or tab structure changed")
        print(f"{name} | Sheet1 | timezone={props.get('timeZone')} | locale={props.get('locale')} | OK")
    print("Google Sheets source readiness: 4/4 OK")


if __name__ == "__main__":
    main()
