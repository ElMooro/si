#!/usr/bin/env python3
"""ops 8481 - read only, re-runnable: the ETF, bond, commodity and crypto treemaps (commit cdd4a10e), read and checked.

Khalid, 2026-12-16: "In market cap - s&p500 treemap you should also add etf, commodities, crypto, bonds to each their
own heatmap". Waits until justhodl-market-map carries version 1.4.0, runs it once (it runs itself every 5 minutes in
the session too), then checks data/etf-map.json, bond-map.json, commodity-map.json, crypto-map.json and that the
S&P 500 map was still written.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64, json, sys, time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8481_asset_maps_check"
B = "justhodl-dashboard-live"
FN = "justhodl-market-map"
CODE_AT = datetime(2026, 12, 16, 15, 49, tzinfo=timezone.utc)
MIN = {"etf": 700, "bond": 300, "commodity": 20, "crypto": 100}


def main():
    from ops_report import report
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    lm = lambda: datetime.fromisoformat(lam.get_function_configuration(FunctionName=FN)["LastModified"].replace("+0000", "+00:00"))
    get = lambda k: json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())

    with report(NAME) as r:
        r.heading("ops 8481 - ETF, bond, commodity and crypto treemaps")
        deadline = time.time() + 1500
        while lm() < CODE_AT and time.time() < deadline:
            time.sleep(30)
        if lm() < CODE_AT:
            r.fail("%s still carries old code (%s)" % (FN, lm().isoformat()))
            return
        r.log("code updated %s" % lm().isoformat())
        started = datetime.now(timezone.utc)
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(res.get("LogResult", "")).decode("utf-8", "replace")
        for ln in tail.splitlines():
            if any(w in ln for w in ("[asset-maps]", "[map]", "[leaders-map]", "Error", "Task timed out", "REPORT")):
                r.log(ln[:400])
        (r.ok if not res.get("FunctionError") else r.fail)("run finished %s" % (res.get("FunctionError") or "cleanly"))
        h = s3.head_object(Bucket=B, Key="data/market-map.json")
        (r.ok if h["LastModified"] >= started else r.fail)("S&P 500 map still written %s" % h["LastModified"].isoformat())
        mm = get("data/market-map.json")
        r.kv(sp500_tiles=mm.get("n_tiles"), sp500_version=mm.get("version"), sp500_as_of=mm.get("as_of_session"))

        for kind in ("etf", "bond", "commodity", "crypto"):
            key = "data/%s-map.json" % kind
            r.section("%s map" % kind)
            try:
                h = s3.head_object(Bucket=B, Key=key)
            except Exception as e:  # noqa: BLE001
                r.fail("%s not written: %s" % (key, str(e)[:120]))
                continue
            (r.ok if h["LastModified"] >= started else r.fail)("%s written %s, %d KB" % (key, h["LastModified"].isoformat(), h["ContentLength"] // 1024))
            d = get(key)
            t = d.get("tiles") or []
            r.kv(tiles=len(t), as_of=d.get("as_of"), live=d.get("live"), n_live=d.get("n_live"), size=d.get("size_label"))
            r.log("total %s" % json.dumps(d.get("total")))
            for g in d.get("groups") or []:
                r.log("%-28s n=%-4s size %-8.1fB 1D %-6s 1W %-6s 1M %-6s 3M %s" % (g["g"], g["n"], (g["sz"] or 0) / 1e9, g.get("c"), g.get("w"), g.get("m1"), g.get("m3")))
            for x in t[:12]:
                r.log(json.dumps(x)[:300])
            r.log("sources %s" % json.dumps(d.get("sources"))[:600])
            (r.ok if len(t) >= MIN[kind] else r.fail)("%s map has %d tiles (want %d+)" % (kind, len(t), MIN[kind]))
            sizes = [x.get("sz") or 0 for x in t]
            (r.ok if sizes == sorted(sizes, reverse=True) and all(s > 0 for s in sizes) else r.fail)("largest first, every tile sized")
            no_c = sum(1 for x in t if x.get("c") is None)
            (r.ok if no_c <= len(t) * 0.05 else r.fail)("%d tiles without a 1-day move" % no_c)
            odd = [x["t"] for x in t if x.get("c") is not None and abs(x["c"]) > (60 if kind == "crypto" else 25)]
            (r.ok if len(odd) <= 3 else r.warn)("unusual 1-day moves: %s" % odd[:10])


if __name__ == "__main__":
    main()
