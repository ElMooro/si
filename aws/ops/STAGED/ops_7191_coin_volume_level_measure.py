#!/usr/bin/env python3
"""ops 7191 - READ-ONLY measure: a coin's volume as Massive's day files carry it (its venues) beside the same coin's
volume as the warehouse's FMP history carries it (dollars traded worldwide / the close), day by day, over the days
both hold.  Is one a steady multiple of the other?  A factor measured on the older days is tried on the newest seven.

Why: the stand-in hands out the second where engines were fed the first; an engine that appends day by day to its own
coin series (the bottom desk, the buy desk) would see the level jump as a volume spike.

Nothing is written; no provider is asked; no function is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7191_coin_volume_level_measure"
BUCKET = "justhodl-dashboard-live"
DAYS = 35


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception:                           # noqa: BLE001
            return None
        try:
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception:                           # noqa: BLE001
            return None

    def keys(prefix):
        out, token = [], None
        while True:
            kw = dict(Bucket=BUCKET, Prefix=prefix)
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            out += [o["Key"] for o in page.get("Contents", [])]
            token = page.get("NextContinuationToken")
            if not token:
                return out

    med = lambda xs: sorted(xs)[len(xs) // 2]      # noqa: E731
    with report(NAME) as r:
        say = lambda t: r.log(str(t)[:1700])        # noqa: E731
        r.heading("7191 - coin volume: Massive's venues beside the warehouse's worldwide figure (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        day_keys = sorted(k for k in keys("data/warm/polygon-bank/grouped-crypto/") if k.endswith(".json.gz"))[-DAYS:]
        theirs = {}
        for k in day_keys:
            d = k.rsplit("/", 1)[-1][:10]
            doc = get(k) or {}
            theirs[d] = {x.get("T"): x.get("v") for x in doc.get("results") or [] if isinstance(x, dict) and x.get("T") and x.get("v")}
        days = sorted(theirs)
        say("Massive's coin day files read: %d (%s .. %s); coins in the newest: %d" % (len(days), days[0], days[-1], len(theirs[days[-1]])))
        names = sorted({t[2:] for d in days[-10:] for t in theirs[d] if str(t).startswith("X:") and str(t).endswith("USD")})
        test_days, fit_days = days[-7:], days[:-7]
        rows, none = [], []
        for sym in names:
            doc = get("data/warm/fmp/historical-price-eod-full/%s.json.gz" % sym)
            where = "price bank"
            if not isinstance(doc, list) or not doc:
                doc, where = get("data/warm/exchange-bars/%s.json.gz" % sym), "exchange-bars"
            if not isinstance(doc, list) or not doc:
                none.append(sym)
                continue
            ours = {}
            for x in doc:
                if isinstance(x, dict) and x.get("date") and x.get("close") and x.get("volume"):
                    try:
                        ours[str(x["date"])[:10]] = float(x["volume"]) / float(x["close"])
                    except Exception:               # noqa: BLE001
                        pass
            ratio = {d: theirs[d]["X:" + sym] / ours[d] for d in days if theirs[d].get("X:" + sym) and ours.get(d)}
            fit = [ratio[d] for d in fit_days if d in ratio]
            test = [ratio[d] for d in test_days if d in ratio]
            if len(fit) < 5 or len(test) < 3:
                none.append(sym)
                continue
            k = med(fit)
            after = sorted(x / k for x in test)
            spread = sorted(x / k for x in fit)
            rows.append((sym, k, len(fit), spread[len(spread) // 10], spread[(9 * len(spread)) // 10], med(after), after[0], after[-1], where))
        say("coins with a history in the warehouse and enough common days: %d of %d; without: %d (%s)" % (len(rows), len(names), len(none), none[:30]))
        ks = sorted(x[1] for x in rows)
        say("the factor (Massive's volume / the warehouse's): median %.4f, tenth %.4f, ninetieth %.4f, least %.5f, most %.3f" % (med(ks), ks[len(ks) // 10], ks[(9 * len(ks)) // 10], ks[0], ks[-1]))
        say("so the unscaled stand-in hands out %.1f times Massive's level at the median coin (%.1f to %.1f for the middle 80%%)" % (1 / med(ks), 1 / ks[(9 * len(ks)) // 10], 1 / ks[len(ks) // 10]))
        held = sorted(x[5] for x in rows)
        within = lambda lo, hi: sum(1 for x in held if lo <= x <= hi)     # noqa: E731
        say("the factor fitted on the older days, tried on the newest seven: the scaled figure over Massive's is median %.3f; within 0.67-1.5 on %d of %d coins, within 0.5-2 on %d, outside 0.33-3 on %d" % (
            med(held), within(0.67, 1.5), len(held), within(0.5, 2.0), len(held) - within(0.33, 3.0)))
        wide = sorted(x[4] / x[3] for x in rows if x[3] > 0)
        say("day to day, a coin's ratio moves: ninetieth over tenth percentile is median %.2f times (%.2f at the steadiest tenth, %.2f at the wildest tenth)" % (med(wide), wide[len(wide) // 10], wide[(9 * len(wide)) // 10]))
        for label, pick in (("the largest coins", [x for x in rows if x[0] in ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "BNBUSD", "LTCUSD")]),
                            ("the least steady", sorted(rows, key=lambda x: -abs(x[5] - 1))[:8])):
            say(label + ":")
            for x in pick:
                say("   %-10s factor %.5f over %d days (tenth %.2f, ninetieth %.2f of it); on the newest seven days the scaled figure is %.2f of Massive's (%.2f .. %.2f); history from %s" % x)
        r.kv(coins=len(rows), median_factor=round(med(ks), 5), holdout_median=round(med(held), 3), within_half_double=within(0.5, 2.0))
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
