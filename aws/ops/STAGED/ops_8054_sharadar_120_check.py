"""ops 8054 - after justhodl-sharadar-bank 1.2.0 deploys, run it once and read the public status doc.
While Nasdaq keeps the account locked the run makes three small calls (Sharadar access, the retail tracker status)
and banks nothing. Prints status fields only (never a key or a licensed figure).
"""
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def deployed(lam):
    try:
        loc = lam.get_function(FunctionName="justhodl-sharadar-bank")["Code"]["Location"]
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read()))
        return b'VERSION = "1.2.0"' in z.read("lambda_function.py")
    except Exception:  # noqa: BLE001
        return False


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8054_sharadar_120_check") as r:
        t0 = time.time()
        while not deployed(lam):
            if time.time() - t0 > 2700:
                r.fail("1.2.0 not deployed after 45 minutes")
                return
            time.sleep(60)
        r.log("1.2.0 deployed (waited %ds)" % (time.time() - t0))
        out = lam.invoke(FunctionName="justhodl-sharadar-bank", Payload=b"{}")
        r.log("invoke status %s error %s" % (out.get("StatusCode"), out.get("FunctionError")))
        doc = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/sharadar.json")["Body"].read())
        r.kv(version=doc.get("version"), access=doc.get("access"), key_check=json.dumps(doc.get("key_check")),
             key_first_open=json.dumps(doc.get("key_first_open")))
        if doc.get("version") == "1.2.0" and (doc.get("key_check") or {}).get("retail_tracker"):
            r.ok("key check live")
        else:
            r.fail("key check missing from data/sharadar.json")


if __name__ == "__main__":
    main()
