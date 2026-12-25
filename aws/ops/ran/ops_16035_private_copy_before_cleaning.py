"""ops 16035 - Khalid, 2026-12-25: nothing outside may read the system. Old packed reports leave the public code and a few files are tidied;
first each one is kept in the private bucket, read back and compared. Public here: counts only. Nothing is deleted by this script."""
from pathlib import Path
import hashlib
import json
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
BUCKET, PREFIX = "justhodl-ops-private-857687956942", "public-code-cleanup/2026-12-25/"
FILES = ["2f1f7a4b9e80ee82", "760722c17d43630e", "7e465137868f5ebe", "8984254c49427e4c", "8d0372bf8d19d875", "9d9fedd90f78b373", "facec166d008e571"]        # by the hash of their path
NAME = "/justhodl/finnhub/api-key"


def main():
    import boto3
    from botocore.exceptions import ClientError
    from ops_report import report
    s3, ssm = boto3.client("s3", region_name="us-east-1"), boto3.client("ssm", region_name="us-east-1")
    with report("ops_16035_private_copy_before_cleaning") as r:
        r.heading("ops 16035 - a private copy before the public code is cleaned")
        block = s3.get_public_access_block(Bucket=BUCKET)["PublicAccessBlockConfiguration"]
        r.log("the bucket refuses every public setting: %s" % all(block.values()))
        if not all(block.values()):
            return 1
        plain = [ROOT / p for p in subprocess.run(["git", "ls-files", "-z", "aws"], cwd=ROOT, check=True, capture_output=True, text=True).stdout.split("\0")
                 if p and hashlib.sha256(p.encode()).hexdigest()[:16] in FILES]
        if len(plain) != len(FILES):
            r.log("a file is missing or moved: %d of %d" % (len(plain), len(FILES)))
            return 1
        files = sorted((ROOT / "aws/ops/_archive").glob("ops-artifacts-*.tar.gz")) + plain
        same, size, listed = 0, 0, {}
        for f in files:
            data, key = f.read_bytes(), PREFIX + f.relative_to(ROOT).as_posix()
            mark = hashlib.sha256(data).hexdigest()
            s3.put_object(Bucket=BUCKET, Key=key, Body=data, ServerSideEncryption="AES256")
            same += hashlib.sha256(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()).hexdigest() == mark
            size += len(data)
            listed[f.relative_to(ROOT).as_posix()] = {"bytes": len(data), "sha256": mark}
        s3.put_object(Bucket=BUCKET, Key=PREFIX + "list.json", Body=json.dumps(listed, indent=1).encode(), ServerSideEncryption="AES256")
        r.log("files kept: %d, read back the same: %d, %.1f MB" % (len(files), same, size / 1e6))
        # What an engine reads from the store from now on goes there straight from where it is today.
        found = {m.group(1) for f in plain for m in [re.search(r'^FINNHUB = "([^"]+)"', f.read_text(), re.M)] if m}
        try:
            kept = ssm.get_parameter(Name=NAME, WithDecryption=True)["Parameter"]["Value"]
        except ClientError as e:
            if e.response["Error"]["Code"] != "ParameterNotFound":
                raise
            kept = None
        if kept is None and len(found) == 1:
            ssm.put_parameter(Name=NAME, Value=next(iter(found)), Type="SecureString")
            kept = ssm.get_parameter(Name=NAME, WithDecryption=True)["Parameter"]["Value"]
        r.log("one value: %s; the store holds it: %s" % (len(found) == 1, kept in found))
        return 0 if same == len(files) and kept else 1


if __name__ == "__main__":
    raise SystemExit(main())
