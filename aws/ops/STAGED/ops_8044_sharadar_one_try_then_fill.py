"""ops 8044 - Khalid signed in to data.nasdaq.com (Dec 15 23:13 UTC) and asked Nasdaq to unlock the account.
One gentle try of the Sharadar key (Parameter Store /justhodl/nasdaq-datalink/api-key; never printed):

1. ONE SEP call. If it still answers 429, stop (finding; nothing changed).
2. If it opens: ops 8000's paid-table checks (2 s apart) and its Lambda env sync to the Parameter Store value.
3. If this month's SEP rows come back: run the ops 8002 first fill of the private bank in this same run.
"""
from pathlib import Path
import hashlib
import importlib.util
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    import boto3
    from ops_report import report
    P = _load("p7998", "aws/ops/STAGED/ops_7998_sharadar_new_key_check.py")
    ssm = boto3.client("ssm", region_name="us-east-1")
    key = ssm.get_parameter(Name="/justhodl/nasdaq-datalink/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
    with report("ops_8044_sharadar_one_try_then_fill") as r:
        r.kv(ssm_fingerprint=hashlib.sha256(key.encode()).hexdigest()[:8], key_length=len(key))
        first = P.probe(key, "SEP", {"date.gte": "2026-12-01"})
        r.log("one try: HTTP %s rows %s %s %s" % (first["status"], first["rows"], first["error_code"] or "", first["error"]))
        r.kv(account_answers=first["status"], sep_rows=first["rows"])
        if first["status"] != 200:
            r.ok("account still not open (HTTP %s); nothing changed" % first["status"])
            return
    # open: run ops 8000's checks + env sync without its 5-minute loop, then the bank fill
    R = _load("p8000", "aws/ops/STAGED/ops_8000_sharadar_key_recheck.py")
    time.sleep(2)
    R.main()
    F = _load("p8002", "aws/ops/STAGED/ops_8002_sharadar_backfill.py")
    F.main()


if __name__ == "__main__":
    main()
