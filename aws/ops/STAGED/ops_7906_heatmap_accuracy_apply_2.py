#!/usr/bin/env python3
"""ops 7906 - ops 7904 again after the engine deploy re-ran (commits 3b82695c, e6ad322e), plus the new industry leaders map.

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
NAME = "ops_7906_heatmap_accuracy_apply_2"
B = "justhodl-dashboard-live"
COMMIT_AT = datetime(2026, 12, 14, 19, 0, tzinfo=timezone.utc)
MAP_AT = datetime(2026, 12, 14, 19, 51, tzinfo=timezone.utc)
RUN = {"justhodl-market-map": "data/industry-leaders-map.json", "justhodl-global-macro": "data/global-macro.json", "justhodl-regime-map": "data/regime-map.json",
       "justhodl-global-markets": "data/global-markets.json", "justhodl-crypto-intel": "crypto-intel.json",
       "justhodl-signal-orthogonality": "data/signal-orthogonality.json"}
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
        r.heading("ops 7906 - heat map accuracy: catch-up runs and checks, industry leaders map")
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
        mm = get("data/market-map.json")
        tiles = {t["t"]: t for t in mm.get("tiles", [])}
        r.kv(tiles=len(tiles), session=mm.get("as_of_session"), generated=mm.get("generated_at"), live=json.dumps(mm.get("live"))[:200], size_source=str(mm.get("size_source"))[:120])
        brk = tiles.get("BRK.B") or tiles.get("BRK-B")
        (r.ok if brk else r.fail)("Berkshire on the map: %s" % (json.dumps(brk)[:200] if brk else "missing"))
        for t in ("AAPL", "MSFT", "NVDA", "GOOGL", "AMZN", "IBKR", "BX", "KMB"):
            x = tiles.get(t)
            r.log("%s %s" % (t, json.dumps(x)[:220] if x else "missing"))
        stale = [t for t, x in tiles.items() if x.get("stale")]
        r.log("stale tiles: %d %s" % (len(stale), stale[:20]))
        (r.ok if len(tiles) >= 500 else r.fail)("tile count %d" % len(tiles))

        r.section("Global macro")
        gm = get("data/global-macro.json")
        cs = gm["countries"]
        cs = list(cs.values()) if isinstance(cs, dict) else cs
        for c in cs:
            r.log("%s pmi=%s fx=%s comp=%s %s" % (c.get("code"), json.dumps(c.get("pmi"))[:120], json.dumps(c.get("currency_3m")), c.get("composite_score"), c.get("regime")))
        units = [c for c in cs if isinstance(c.get("pmi"), dict) and c["pmi"].get("unit")]
        (r.ok if units else r.warn)("countries with mfg output y/y: %d" % len(units))

        r.section("Risk map (regime-map)")
        rm = get("data/regime-map.json")
        rows = rm.get("ranked") or []
        big = [(x.get("t"), x.get("r", {}).get("m")) for x in rows if isinstance(x.get("r", {}).get("m"), (int, float)) and abs(x["r"]["m"]) > 300]
        (r.ok if not big else r.fail)("rows with 1M move over 300%%: %s" % big[:10])
        jup = [x for x in rows if x.get("t") == "JUP"]
        r.log("JUP %s" % (json.dumps(jup[0])[:400] if jup else "absent"))
        funds = [x for x in rows if x.get("k") in ("etf", "fund")][:6]
        for x in funds:
            r.log("%s d=%s pd=%s" % (x.get("t"), x.get("d"), x.get("pd")))
        r.kv(as_of=rm.get("as_of"), generated=rm.get("generated_at"))

        r.section("Global markets")
        g = get("data/global-markets.json")
        bs = g.get("by_sym") or {}
        for s in list(bs)[:5]:
            v = bs[s]
            r.log("%s %s" % (s, json.dumps({k: v.get(k) for k in ("as_of", "date", "last_date", "price", "chg_1d") if k in v})))
        r.kv(generated=g.get("generated_at"))

        r.section("Crypto intel")
        ci = get("crypto-intel.json")
        tc = ci.get("top_coins") or {}
        n = len(tc.get("coins") or []) if isinstance(tc, dict) else 0
        (r.ok if n >= 20 else r.fail)("Top coins: status %s, %d coins, source %s" % (tc.get("status") if isinstance(tc, dict) else type(tc), n, tc.get("source") if isinstance(tc, dict) else ""))
        gl = ci.get("global_market") or {}
        r.log("global_market %s" % json.dumps(gl)[:300])

        r.section("Signal orthogonality")
        so = get("data/signal-orthogonality.json")
        m = so.get("correlation_matrix") or []
        flat = [v for row in m for v in (row if isinstance(row, list) else [])]
        r.kv(engines=len(so.get("engines") or []), nulls=sum(v is None for v in flat), zeros=sum(v == 0 for v in flat), eff_rank=so.get("effective_rank") or so.get("eff_rank"), as_of=so.get("as_of"))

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
