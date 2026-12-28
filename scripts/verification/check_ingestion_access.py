"""Read-only CDEBite baseline review. No object data, policies or secrets printed."""
import os
import stat
import subprocess
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError

FLAGS = ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")
BUCKETS = {"RAW_BUCKET": "olayinka-cdebite-raw", "TF_STATE_BUCKET": "olayinka-cdebite-tfstate"}


def git(*args):
    return subprocess.run(["git", *args], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, check=False).returncode


def local_file(label, name):
    if not name:
        return "REVIEW - setting missing"
    try:
        path = Path(name).expanduser()
        info = path.stat()
        if not stat.S_ISREG(info.st_mode):
            return "REVIEW - expected a regular file"
        mode = stat.S_IMODE(info.st_mode)
        private = mode in (0o400, 0o600) and info.st_uid == os.getuid()
        root = Path.cwd().resolve()
        target = path.resolve()
        if path.is_symlink() or (label == ".env" and target.parent != root):
            return "REVIEW - check file location or symbolic link"
        if target.is_relative_to(root):
            rel = str(target.relative_to(root))
            tracked = git("ls-files", "--error-unmatch", "--", rel)
            ignored = git("check-ignore", "-q", "--", rel)
            safe = tracked == 1 and ignored == 0
            status = "ignored and untracked" if safe else "check Git tracking and ignore rules"
        else:
            status = "outside project"
            safe = True
        return f"{'OK' if private and safe else 'REVIEW'} - mode {mode:03o}, {status}"
    except (OSError, RuntimeError):
        return "REVIEW - file or Git status unavailable"


def bucket_checks(s3, bucket):
    tests = {
        "public access block": (s3.get_public_access_block, lambda r: all(
            r["PublicAccessBlockConfiguration"].get(k) is True for k in FLAGS)),
        "versioning": (s3.get_bucket_versioning, lambda r: r.get("Status") == "Enabled"),
        "default encryption": (s3.get_bucket_encryption, lambda r: any(
            rule.get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm")
            in {"AES256", "aws:kms", "aws:kms:dsse"}
            for rule in r["ServerSideEncryptionConfiguration"]["Rules"])),
        "policy public status": (s3.get_bucket_policy_status,
                                 lambda r: r["PolicyStatus"]["IsPublic"] is False),
    }
    for label, (read, valid) in tests.items():
        try:
            status = "OK" if valid(read(Bucket=bucket)) else "REVIEW"
        except ClientError as err:
            code = err.response.get("Error", {}).get("Code", "Unknown")
            if label == "policy public status" and code == "NoSuchBucketPolicy":
                status = "No bucket policy"
            else:
                status = f"UNVERIFIED - {code}"
        except (BotoCoreError, KeyError, TypeError):
            status = "UNVERIFIED - request or response error"
        print(f"  {label}: {status}")


def main():
    if not Path("ingestion").is_dir() or not Path(".git").exists():
        raise SystemExit("Run from the CDEBite Git project root.")
    print(".env:", local_file(".env", ".env"))
    for name in ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_SPREADSHEETS_CONFIG"):
        print(f"{name}: {local_file(name, os.getenv(name))}")
    if os.getenv("AWS_DEST_REGION") != "us-west-2":
        raise SystemExit("Unexpected destination region. No bucket checks performed.")
    try:
        s3 = boto3.client("s3", region_name="us-west-2")
    except BotoCoreError:
        raise SystemExit("AWS client unavailable. Bucket checks unverified.") from None
    for setting, bucket in BUCKETS.items():
        print(setting)
        if os.getenv(setting) != bucket:
            print("  UNVERIFIED - unexpected or missing bucket setting")
            continue
        bucket_checks(s3, bucket)
    print("Read-only review complete. Same-account access and data classification remain unverified.")


if __name__ == "__main__":
    main()
