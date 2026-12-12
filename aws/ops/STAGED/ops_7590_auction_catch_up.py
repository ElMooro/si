#!/usr/bin/env python3
"""ops 7590 - after auction desk 1.6.1 and treasury-buyers 1.0.1 (TreasuryDirect's renamed result fields): wait for both
deploys, run the desk once over the last 70 days so the auctions since Oct 15 enter its bank, then Treasury buyers, and check
that the newest auction in each output is in December. A one-off catch-up run of each; the daily schedules stay as they are."""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7590_auction_catch_up"
BUCKET = "justhodl-dashboard-live"
RUNS = (("justhodl-auction-desk", {"days": 70}, "data/auction-desk.json"),
        ("justhodl-treasury-buyers", {}, "data/treasury-buyers.json"))


def dates(obj, out):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "auction_date" and isinstance(v, str):
                out.append(v[:10])
            else:
                dates(v, out)
    elif isinstance(obj, list):
        for v in obj:
            dates(v, out)
    return out


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7590 - auction results catch up after TreasuryDirect renamed its fields")

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        for fn, payload, out in RUNS:
            r.section(fn)
            want = (ROOT / "aws/lambdas" / fn / "source/lambda_function.py").read_bytes()
            same = False
            for _ in range(30):
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:   # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                cfg = info["Configuration"]
                same = "lambda_function.py" in z.namelist() and z.read("lambda_function.py") == want
                if same and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    break
                time.sleep(30)
            if not same:
                r.fail("%s: deployed code is not the repository's yet" % fn)
                continue
            r.ok("%s deployed (%s)" % (fn, str(cfg.get("LastModified"))[:19]))
            try:
                before = max(dates(unpacked(out), []) or [""])
            except Exception:  # noqa: BLE001
                before = ""
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=json.dumps(payload).encode(), LogType="Tail")
            body = resp["Payload"].read() or b"{}"
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            r.log("ran in %.0f s" % (time.time() - t0))
            for line in tail.splitlines()[-20:]:
                if "key" not in line.lower() and "token" not in line.lower():
                    r.log("  log: " + line[:300])
            if resp.get("FunctionError"):
                r.fail("%s run failed: %s" % (fn, body[:600].decode("utf-8", "replace")))
                continue
            doc = unpacked(out)
            after = max(dates(doc, []) or [""])
            notes = doc.get("notes") if isinstance(doc, dict) else None
            if notes:
                r.log("notes: %s" % json.dumps(notes)[:900])
            if isinstance(doc, dict) and doc.get("freshness"):
                r.log("freshness: %s" % json.dumps(doc["freshness"])[:600])
            (r.ok if after >= "2026-12-01" else r.fail)("%s newest auction: %s (was %s)" % (out, after, before))


if __name__ == "__main__":
    main()
