#!/usr/bin/env python3
"""ops 19000 - runs the BOJ and SNB pages' engines once after the inflation fix (Khalid Dec 27 21:20 UTC: "Yes, put it live") and reads back
what the two pages and the watchlist row JPIRYY show, beside the central banks document they take it from."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, BUCKET = "ops_19000_inflation_live", "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 0}))

    def doc(key):
        r = s3.get_object(Bucket=BUCKET, Key=key)
        b = r["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), r["LastModified"].isoformat()

    def row():
        d, at = doc("data/tradingview.json")
        return {**{k: v for k, v in next((r for r in d.get("symbols") or [] if r.get("symbol") == "JPIRYY"), {}).items() if k in ("symbol", "value", "asof", "source", "status", "resolved_via")}, "file": at}
    with report(NAME) as rep:
        rows = {r["area"]: r for r in doc("data/central-banks.json")[0]["rows"] if r.get("area") in ("JP", "CH")}
        print("before", json.dumps(row(), default=str))
        ok = True
        for fn, area in (("boj", "JP"), ("snb", "CH")):
            was, at0 = doc(f"data/{fn}-detail.json")
            r = lam.invoke(FunctionName=f"justhodl-{fn}-detail", Payload=b"{}")
            err = r.get("FunctionError")
            r["Payload"].read()
            now, at = doc(f"data/{fn}-detail.json")
            i = now["inflation"]
            good = not err and at > at0 and i.get("cpi_yoy_pct") == rows[area]["cpi"] and i.get("month") == rows[area].get("cpi_month")
            ok = ok and good
            line = {"was": was["inflation"].get("cpi_yoy_pct"), "now": i, "central_banks": [rows[area]["cpi"], rows[area].get("cpi_month")], "written": at, "error": err, "ok": good}
            print(fn, json.dumps(line, default=str))
            rep.kv(engine=fn, **{k: str(v)[:300] for k, v in line.items()})
        since = row()["file"]
        lam.invoke(FunctionName="justhodl-tradingview", InvocationType="Event", Payload=b"{}")
        got = row()
        for _ in range(60):
            if got["file"] > since:
                break
            time.sleep(15)
            got = row()
        print("watchlist", json.dumps(got, default=str))
        rep.kv(watchlist=json.dumps(got, default=str)[:400])
        ok = ok and got["file"] > since and got.get("value") == rows["JP"]["cpi"]
    print("GREEN" if ok else "RED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
