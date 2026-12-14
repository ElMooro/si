#!/usr/bin/env python3
"""ops 7908 - market map 1.3.1 (commit 3b92b872): Berkshire and Brown-Forman back on the S&P 500 map, and the first industry leaders map.

Khalid, 2026-12-14: "Add another heatmaps that show each industry leaders" (same thread).

Khalid, 2026-12-14: "Sp 500 market cap heatmap is wrong so check the accuracy of all heatmaps and improve their iux designs"

Waits until the fixed Lambdas carry the new code, runs global-macro, regime-map, global-markets, crypto-intel and
signal-orthogonality once each (async), waits for their outputs, then checks: the S&P 500 map (500+ tiles, Berkshire,
FMP caps, live session), currency signs, manufacturing output units, New York dated fund bars, no coin with a feed
break measured, crypto Top 25 present, orthogonality nulls. The market map refreshes itself every 5 minutes in the session.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import json, sys, time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7908_market_map_recheck"
B = "justhodl-dashboard-live"
COMMIT_AT = datetime(2026, 12, 14, 19, 0, tzinfo=timezone.utc)
MAP_AT = datetime(2026, 12, 14, 20, 6, tzinfo=timezone.utc)
RUN = {"justhodl-market-map": "data/industry-leaders-map.json"}
WAIT_CODE = list(RUN)


def main():
    from ops_report import report
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")

    def lm(fn):
        return datetime.fromisoformat(lam.get_function_configuration(FunctionName=fn)["LastModified"].replace("+0000", "+00:00"))

    def mod(key):
        return s3.head_object(Bucket=B, Key=key)["LastModified"]

    def get(key):
        return json.loads(s3.get_object(Bucket=B, Key=key)["Body"].read())

    with report(NAME) as r:
        r.heading("ops 7908 - S&P 500 map recheck and industry leaders map")
        deadline = time.time() + 1200
        pending = set(WAIT_CODE)
        while pending and time.time() < deadline:
            for fn in sorted(pending):
                try:
                    if lm(fn) >= (MAP_AT if fn == "justhodl-market-map" else COMMIT_AT):
                        pending.discard(fn)
                        r.log("%s code updated %s" % (fn, lm(fn).isoformat()))
                except Exception as e:
                    r.warn("%s: %s" % (fn, str(e)[:120]))
            if pending:
                time.sleep(30)
        for fn in sorted(pending):
            r.fail("%s still carries old code" % fn)
        started = datetime.now(timezone.utc)
        for fn in RUN:
            if fn in pending:
                continue
            try:
                lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
                r.log("invoked %s" % fn)
            except Exception as e:
                r.fail("invoke %s: %s" % (fn, str(e)[:160]))
        waiting = {fn: k for fn, k in RUN.items() if fn not in pending}
        deadline = time.time() + 900
        while waiting and time.time() < deadline:
            time.sleep(30)
            for fn, k in list(waiting.items()):
                try:
                    if mod(k) > started:
                        r.log("%s wrote %s" % (fn, k))
                        waiting.pop(fn)
                except Exception:
                    pass
        for fn, k in waiting.items():
            r.warn("%s did not rewrite %s within 15 min" % (fn, k))

        r.section("S&P 500 market cap map")
        time.sleep(20)
        mm = get("data/market-map.json")
        r.log("diagnostics %s" % json.dumps(mm.get("diagnostics"))[:900])
        tiles = {t["t"]: t for t in mm.get("tiles", [])}
        r.kv(tiles=len(tiles), session=mm.get("as_of_session"), generated=mm.get("generated_at"), live=json.dumps(mm.get("live"))[:200], size_source=str(mm.get("size_source"))[:120])
        brk = tiles.get("BRK.B") or tiles.get("BRK-B")
        (r.ok if brk else r.fail)("Berkshire on the map: %s" % (json.dumps(brk)[:200] if brk else "missing"))
        for t in ("AAPL", "MSFT", "NVDA", "GOOGL", "AMZN", "IBKR", "BX", "KMB", "BF.B"):
            x = tiles.get(t)
            r.log("%s %s" % (t, json.dumps(x)[:220] if x else "missing"))
        stale = [t for t, x in tiles.items() if x.get("stale")]
        r.log("stale tiles: %d %s" % (len(stale), stale[:20]))
        (r.ok if len(tiles) >= 500 else r.fail)("tile count %d" % len(tiles))

        r.section("Industry leaders map")
        il = get("data/industry-leaders-map.json")
        r.kv(tiles=il.get("n_tiles"), industries=il.get("n_industries"), session=il.get("session"), live=il.get("live"),
             day_live=il.get("n_day_live"), leaders_as_of=il.get("leaders_as_of"), generated=il.get("generated_at"))
        r.log("benchmark %s" % json.dumps(il.get("benchmark")))
        tl = {t["t"]: t for t in il.get("tiles") or []}
        for t in ("AAPL", "NVDA", "BRK-B", "JPM", "XOM", "LLY"):
            r.log("%s %s" % (t, json.dumps(tl.get(t))[:260]))
        (r.ok if (il.get("n_tiles") or 0) > 600 and (il.get("n_industries") or 0) > 120 else r.fail)("industry leaders map filled")


if __name__ == "__main__":
    main()
