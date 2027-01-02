#!/usr/bin/env python3
"""ops 16423 - runs the watchlist data once (3.37.1) and reads the bond yield rows and their gaps back; then says which yield rows of the lists are still blank."""
import gzip
import json
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
NAME, BUCKET, VERSION = "ops_16423_taiwan_rows_again", "justhodl-dashboard-live", "3.37.1"


def main():
    import boto3
    from ops_report import report
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        old = get("data/tradingview.json")
        before = {r["symbol"]: r.get("status") for r in old["symbols"]}
        rep.log("before %s %s live %d of %d" % (old.get("marker"), old.get("generated_at"), sum(x == "LIVE" for x in before.values()), len(before)))
        v = old
        if VERSION not in str(old.get("marker")):
            rep.log("start %s" % lam.invoke(FunctionName="justhodl-tradingview", InvocationType="Event", Payload=b"{}")["StatusCode"])
            for _ in range(70):
                time.sleep(12)
                v = get("data/tradingview.json")
                if v.get("generated_at") != old.get("generated_at"):
                    break
        done = VERSION in str(v.get("marker"))
        now = {r["symbol"]: r for r in v["symbols"]}
        rep.log("after %s %s live %d of %d" % (v.get("marker"), v.get("generated_at"), sum(r.get("status") == "LIVE" for r in now.values()), len(now)))
        mine = [r for r in now.values() if re.match(r"^[A-Z]{2}\d\dM?Y(-TVC:[A-Z]{2}\d\dM?Y)?$", r["symbol"])]
        n = 0
        for r in mine:
            fresh = r.get("status") == "LIVE" and before.get(r["symbol"]) != "LIVE"
            n += fresh
            if fresh or re.search("TW|IS0|IS1|^(CA|HK|GB|KR|ID|CL|JP|DE)0?[1-3]", r["symbol"]):
                rep.log("%s %s" % ("NEW" if fresh else "had", json.dumps({k: r.get(k) for k in ("symbol", "value", "prev", "observation_date", "status", "source")})))
        rep.log("yield rows %d, live %d, still not live: %s" % (len(mine), sum(r.get("status") == "LIVE" for r in mine), " ".join(r["symbol"] for r in mine if r.get("status") != "LIVE")))
        lost = [s for s, x in before.items() if x == "LIVE" and (now.get(s) or {}).get("status") != "LIVE"]
        bad = [(r["symbol"], r["value"]) for r in mine if len(r["symbol"]) < 7 and isinstance(r.get("value"), (int, float)) and r["value"] < -1]
        rep.log("plain yields under -1: %s" % bad)
        for q in ("SR32!", "RUT", "KRX", "KOSPI", "DJU", "TWINTR", "SGINTR", "MAINTR", "QGLDID"):
            rep.log("look %s %s" % (q, json.dumps({k: (now.get(q) or {}).get(k) for k in ("value", "status", "source", "resolution_note", "observation_date", "fetched_at")})))
        rep.log("rows that stopped answering %d %s" % (len(lost), " ".join(lost[:40])))
        rep.kv(done=done, new_rows=n)
    if not done:
        sys.exit(1)


if __name__ == "__main__":
    main()
