#!/usr/bin/env python3
"""ops 7192 - READ-ONLY check after justhodl-exchange-bars 1.2.0's OWN run (00:20 UTC): the coin volume factors.

    1. the function carries 1.2.0 and its newest run said so
    2. the table data/warm/massive-standin/_index/coin-volume-scale.json.gz: how many coins, the market's factor,
       the largest coins' factors beside what ops 7191 measured
    3. the built coin day file beside Massive's own of the same day: dollars traded, built over Massive's (was 5 to 13
       times before the factor; about 1 with it)
    4. a stranger is refused the table (the shelf is the engines' alone)

Nothing is written; no provider is asked; no function is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7192_coin_volume_scale_own_run_check"
BUCKET = "justhodl-dashboard-live"
TABLE = "data/warm/massive-standin/_index/coin-volume-scale.json.gz"
MEASURED = {"BTCUSD": 0.03865, "ETHUSD": 0.03657, "SOLUSD": 0.04651, "XRPUSD": 0.06506, "ADAUSD": 0.05692, "LTCUSD": 0.05695}      # ops 7191, 2026-12-03


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            except Exception:                       # noqa: BLE001
                return None

        r.heading("7192 - the coin volume factors after the coin bank's own run (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        cfg = lam.get_function_configuration(FunctionName="justhodl-exchange-bars")
        man = get("data/warm/exchange-bars/manifest.json") or {}
        check(man.get("version") == "1.2.0", "the manifest's version is %s, written %s; the function's code was last changed %s" % (man.get("version"), man.get("generated_at"), cfg.get("LastModified", "")[:16]))
        market = man.get("coin_market") or {}
        r.log("the run's own account of the factors: %s" % json.dumps(market.get("volume_scale"))[:600])
        r.log("the run: %s" % json.dumps(man.get("last_run"))[:200])
        table = get(TABLE)
        if not check(isinstance(table, dict) and table.get("schema") == "coin-volume-scale.v1" and len(table.get("coins") or {}) >= 100,
                     "the table is there: %d coins, the market's factor %s, written %s" % (len((table or {}).get("coins") or {}), (table or {}).get("market"), (table or {}).get("generated_at"))):
            return 1
        ks = sorted(v["k"] for v in table["coins"].values())
        r.log("factors: least %.6f, tenth %.5f, median %.5f, ninetieth %.4f, most %.4f; measured over fewer than ten days: %d coins" % (
            ks[0], ks[len(ks) // 10], ks[len(ks) // 2], ks[(9 * len(ks)) // 10], ks[-1], sum(1 for v in table["coins"].values() if v.get("days", 0) < 10)))
        off = []
        for sym, was in MEASURED.items():
            hit = table["coins"].get(sym)
            r.log("   %-8s factor %s over %s days through %s (ops 7191 measured %.5f)" % (sym, hit and hit["k"], hit and hit.get("days"), hit and hit.get("through"), was))
            if not hit or not 0.5 <= hit["k"] / was <= 2.0:
                off.append(sym)
        check(not off, "the largest coins' factors sit within half to double of the measure of 2026-12-03 (not: %s)" % off)
        beside = (market.get("day_file") or {}).get("beside_massive") or {}
        r.log("the built day file beside Massive's own: %s" % json.dumps(beside))
        ratio = beside.get("dollars_traded_over_massives_median")
        check(ratio is not None and 0.5 <= ratio <= 2.0, "dollars traded in the built day file over Massive's, at the median coin: %s (5 to 13 before the factor)" % ratio)
        try:
            urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, TABLE), timeout=20)
            check(False, "a stranger was handed the table")
        except urllib.error.HTTPError as e:
            check(e.code == 403, "a stranger is refused the table: HTTP %s" % e.code)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
