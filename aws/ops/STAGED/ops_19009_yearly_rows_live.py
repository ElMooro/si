#!/usr/bin/env python3
"""ops 19009 - the yearly rows live: reads the publishers' files, the Bank of Japan page and the watchlist data once more, then every row back.
MODE run = start the three engines; without a start = read only. The vault run is started and left to finish; run this again to read it."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source"))
NAME, BUCKET, VERSION = "ops_19009_yearly_rows_live", "justhodl-dashboard-live", "3.34.1"
WANT = {"CNGDPYY": (4.5, "2026-07-01"), "CLGDPYY": (-1.1, "2026-07-01"), "JPPPIYY": (7.7, "2026-11-01"), "JPEXPYY": (11.5, "2026-11-01"),
        "CHIPYY": (0.8, "2026-07-01"), "JPIRYY": (2.5, "2026-11-01")}


def main():
    import boto3
    from botocore.config import Config
    import yearly_rows as Y
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def obs(sid):
        try:
            d = doc("data/warm/direct/s/%s.json.gz" % sid)
            return {"ok": d["ok"], "whole": d.get("whole"), "first": d["obs"][0], "n": len(d["obs"]), "last": d["obs"][-2:]}
        except Exception as e:
            return str(e)[:80]
    ids = ("XTEXVA01JPM664N", "XTEXVA01CNM667N", "JPNCPIALLMINMEI")
    with report(NAME) as rep:
        v = doc("data/tradingview.json")
        live = str(v.get("marker") or v.get("version") or "")
        print("vault", live, v.get("generated_at"), {k: v.get(k) for k in ("n_live", "live", "counts")})
        rows = {r["symbol"]: r for r in v["symbols"]}
        done = VERSION in live
        if VERSION not in live and '--start' in sys.argv:
            t = time.time()
            r = lam.invoke(FunctionName="justhodl-direct-sources", Payload=json.dumps({"force": ["csv:jpcustoms"], "checks": 25}).encode())
            print("direct", r.get("FunctionError"), r["Payload"].read()[:500], round(time.time() - t), "s")
            r = lam.invoke(FunctionName="justhodl-boj-detail", Payload=b"{}")
            print("boj", r.get("FunctionError"), r["Payload"].read()[:200])
            print("vault start", lam.invoke(FunctionName="justhodl-tradingview", InvocationType="Event", Payload=b"{}")["StatusCode"])
        for i in ids:
            print("obs", i, json.dumps(obs(i)))
        o = dict(doc("data/warm/direct/s/JPNCPIALLMINMEI.json.gz")["obs"])
        print("join", [[k, o.get(k)] for k in ("1969-11-01", "1969-12-01", "1970-01-01", "1970-02-01", "2015-06-01", "2021-05-01", "2021-06-01")])
        d = doc("data/boj-detail.json")
        print("boj page", json.dumps(d)[:0], [json.dumps(x)[:260] for k, x in d.items() if "cpi" in json.dumps(x).lower() and k != "sources"][:2])
        for s, (val, day) in WANT.items():
            r = rows.get(s) or {}
            print("OK " if done and r.get("value") is not None and abs(r["value"] - val) < 0.06 and r.get("observation_date") == day else "NO ", s,
                  json.dumps({k: r.get(k) for k in ("value", "prev", "observation_date", "status", "unit", "source", "definition")}))
        for s in ("JPNCPIALLMINMEI", "USPPIYY", "CNEXPYY", "HKEXPYY", "KRGDPYY", "BRGDPYY", "HKGDPYY", "MYGDPYY", "TWGDPYY", "THGDPYY", "AOMPRYY", "CNPPIYY", "CNIPYY", "CNRSYY", "DEIPYY"):
            r = rows.get(s) or {}
            print("row", s, json.dumps({k: r.get(k) for k in ("value", "asof", "status", "unit", "source", "resolution_note")}))
        fam = [r for s, r in rows.items() if Y.split(s)[1]]
        mine = [r for r in fam if str(r.get("resolved_via")).startswith("yearly:")]
        odd = [(r["symbol"], r["value"], r.get("asof"), r.get("source")) for r in fam if isinstance(r.get("value"), (int, float)) and abs(r["value"]) > 60]
        old = [r["symbol"] for r in fam if r.get("status") not in ("LIVE",)]
        print("rows", len(rows), "live", sum(r.get("status") == "LIVE" for r in rows.values()), "yearly family", len(fam), "official now", len(mine), "family live", sum(r.get("status") == "LIVE" for r in fam))
        print("odd", json.dumps(odd))
        print("not live", len(old), " ".join(old))
        rep.kv(done=done, official=len(mine))
        pub = [r for r in rows.values() if str(r.get("source")).startswith("publisher:")]
        print("publisher", len(pub), json.dumps([(r["symbol"], r["value"], r["asof"]) for r in pub])[:3500])
    print("GREEN" if done else "STARTED")


if __name__ == "__main__":
    main()
