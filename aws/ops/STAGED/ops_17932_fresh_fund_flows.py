#!/usr/bin/env python3
"""ops 17932 - after smart money footprints 1.1.4 is out: run it, the market map and the phone's documents once, in that order, and check
that no fund whose share count stopped coming (Vanguard's, since Dec 9) still shows a flow. Counts only in the log. --look runs nothing."""
import json
import sys
import time
from datetime import datetime, timezone

import boto3
from botocore.config import Config

B = "justhodl-dashboard-live"
cfg = Config(read_timeout=900, connect_timeout=20, retries={"max_attempts": 0})
s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1", config=cfg)


def get(k):
    return json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())


def when(k):
    return s3.head_object(Bucket=B, Key=k)["LastModified"]


def main():
    bad = []
    if "--look" not in sys.argv:
        for fn, key in (("justhodl-smart-money-footprints", "data/smart-money-footprints/etfs.json"), ("justhodl-market-map", "data/market-map.json"), ("justhodl-moves", "data/moves/funds.json")):
            if fn == "justhodl-moves" and "23:20" < datetime.now(timezone.utc).strftime("%H:%M") < "23:46":
                print("the phone's documents come by themselves at 23:40 UTC")
                continue
            t0 = datetime.now(timezone.utc)
            r = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            ok = not r.get("FunctionError")
            new = when(key) >= t0.replace(microsecond=0)
            print(fn, "ok" if ok else "FAILED", "%ds" % (datetime.now(timezone.utc) - t0).total_seconds(), key, "written now" if new else "kept")
            if not ok:
                print(r["Payload"].read()[:400])
                bad.append(fn)
                break
            time.sleep(3)
    u = get("data/etf-universe/funds.json")
    cur = {r[u["columns"].index("t")]: r[u["columns"].index("current")] for r in u["rows"]}
    e = get("data/smart-money-footprints/etfs.json")
    i, j = e["columns"].index("t"), e["columns"].index("w5")
    old = [r[i] for r in e["rows"] if r[j] is not None and not cur.get(r[i], True)]
    print("footprints", e.get("as_of"), "funds", len(e["rows"]), "with flows", sum(r[j] is not None for r in e["rows"]), "stale ones with a flow", len(old))
    f = get("data/moves/funds.json")
    old2 = [r[0] for r in f["rows"] if r[11] is not None and not cur.get(r[0], True)]
    print("phone", f["d"], f["generated_at"], "funds", len(f["rows"]), "with flows", sum(r[11] is not None for r in f["rows"]), "stale ones with a flow", len(old2))
    sys.exit(1 if bad or old else 0)


if __name__ == "__main__":
    main()
