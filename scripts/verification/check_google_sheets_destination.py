"""Read-only inventory before the first CDEBite Google Sheets publication."""
import boto3

from ingestion.utils.common.config import load_ingestion_config


def check_destination(s3, bucket):
    status = s3.get_bucket_versioning(Bucket=bucket).get("Status", "Unset")
    print(f"Bucket versioning: {status}")
    total = 0
    paginator = s3.get_paginator("list_object_versions")
    for prefix in ("google_sheets/", "manifests/google_sheets/"):
        count = 0
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            count += len(page.get("Versions", [])) + len(page.get("DeleteMarkers", []))
        print(f"{prefix}: {count} versions/delete markers")
        total += count
    if status != "Enabled" or total:
        raise SystemExit("Review versioning and existing history before initial publication.")
    print("Google Sheets destination ready for initial load: OK")


if __name__ == "__main__":
    config = load_ingestion_config()
    bucket = config["RAW_BUCKET"]
    region = config["AWS_DEST_REGION"]
    if (bucket, region) != ("olayinka-cdebite-raw", "us-west-2"):
        raise SystemExit("Unexpected CDEBite destination. Review the configuration.")
    check_destination(boto3.client("s3", region_name=region), bucket)
