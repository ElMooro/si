#!/usr/bin/env python3
"""ops 7193 - REHEARSAL (read-only) of stand-in 1.7.0's coin volume: the factors are worked out HERE by the coin bank's
own functions (justhodl-exchange-bars 1.2.0, xb_build) from what the bucket holds, handed to the stand-in in memory,
and the stand-in's coin bars are laid beside Massive's own day files for the same days.

Before the factor the stand-in handed out 31 times Massive's volume at the median coin (ops 7191).
Also: a stock window that ends yesterday no longer says "+forming-bar".

Nothing is written (the table is not put in the bucket: the coin bank's own run at 00:20 UTC does that); no provider
is asked; no function is invoked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-exchange-bars" / "source"))
NAME = "ops_7193_coin_volume_factor_rehearsal"
BUCKET = "justhodl-dashboard-live"
COINS = 80


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    import xb_build as B
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []

    def get(key):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception:                           # noqa: BLE001
            return None

    med = lambda xs: sorted(xs)[len(xs) // 2]      # noqa: E731
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7193 - the stand-in's coin volume at the level of Massive's venues: rehearsal (read-only), %s" % now.isoformat(timespec="minutes"))
        check(MS.VERSION == "1.7.0" and B.VERSION == "1.2.0", "stand-in %s, coin bank's functions %s" % (MS.VERSION, B.VERSION))
        keys, token = [], None
        while True:
            kw = dict(Bucket=BUCKET, Prefix="data/warm/polygon-bank/grouped-crypto/")
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".json.gz")]
            token = page.get("NextContinuationToken")
            if not token:
                break
        files = {k.rsplit("/", 1)[-1][:10]: get(k) for k in sorted(keys)[-B.SCALE_FILES:]}
        days = sorted(files)
        theirs = B.massive_volumes(files)
        market = B.universe([files[d] for d in days[-B.UNIVERSE_FILES:]])[:COINS]
        since = (now - timedelta(days=B.SCALE_LOOKBACK_DAYS)).date().isoformat()
        rows = {}
        for sym in market:
            doc = get("data/warm/fmp/historical-price-eod-full/%s.json.gz" % sym)
            if not isinstance(doc, list) or not doc:
                doc = get("data/warm/exchange-bars/%s.json.gz" % sym)
            if isinstance(doc, list) and doc:
                rows[sym] = B.recent(doc, since)
        factors = B.volume_scale(rows, theirs)
        table = B.scale_table(factors, None, now.isoformat(timespec="seconds"))
        r.log("Massive's coin day files %s .. %s (%d); the %d largest coins: %d have a history here, %d got a factor; the market's factor %s" % (
            days[0], days[-1], len(days), len(market), len(rows), len(factors), table["market"]))
        check(len(factors) >= 40 and table["market"], "the coin bank's own functions give a factor to %d of the %d coins kept" % (len(factors), len(rows)))
        there = get(MS.SCALE_KEY)
        r.log("the table in the bucket today: %s" % ("%d coins, written %s" % (len(there.get("coins") or {}), there.get("generated_at")) if there else "not there yet (the coin bank's own run writes it at 00:20 UTC)"))

        MS._scale.update(at=time.time(), doc=table)                # in memory only
        lo, hi = days[-8], days[-1]
        scaled, plain, noted, shown = [], [], 0, 0
        for sym in sorted(factors):
            body = MS.stand_in("https://api.polygon.io/v2/aggs/ticker/X:%s/range/1/day/%s/%s?sort=asc&limit=50" % (sym, lo, hi), now)
            if not body:
                continue
            d = json.loads(body)
            if "the level of Massive's venues" in str((d.get("stand_in") or {}).get("volume")):
                noted += 1
            ours = {datetime.fromtimestamp(b["t"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d"): b.get("v") for b in d.get("results") or []}
            ratios = [ours[x] / theirs[x][sym] for x in days[-7:] if ours.get(x) and theirs.get(x, {}).get(sym)]
            if len(ratios) < 3:
                continue
            scaled.append(med(ratios))
            plain.append(med(ratios) / factors[sym]["k"])
            if sym in ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "ADAUSD") and shown < 6:
                shown += 1
                r.log("   %-8s factor %.5f: the stand-in's volume over Massive's on the newest seven days: median %.2f (%.2f .. %.2f); without the factor %.1f" % (
                    sym, factors[sym]["k"], med(ratios), min(ratios), max(ratios), med(ratios) / factors[sym]["k"]))
        inside = sum(1 for x in scaled if 0.5 <= x <= 2.0)
        r.log("coins laid beside Massive: %d; the stand-in's volume over Massive's, median coin: %.3f with the factor, %.1f without" % (len(scaled), med(scaled) if scaled else 0, med(plain) if plain else 0))
        check(len(scaled) >= 40 and 0.8 <= med(scaled) <= 1.25, "with the factor the median coin sits at %.3f of Massive's level" % (med(scaled) if scaled else 0))
        check(inside >= 0.8 * len(scaled), "within half to double of Massive's on %d of %d coins" % (inside, len(scaled)))
        check(noted >= len(scaled), "every coin answer says what its volume is (%d)" % noted)

        yday = MS._day_before_new_yorks(now)
        while yday.weekday() >= 5:
            yday -= timedelta(days=1)
        body = MS.stand_in("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/%s/%s?adjusted=true&sort=desc&limit=50000" % ((yday - timedelta(days=30)).isoformat(), (yday - timedelta(days=1)).isoformat()), now)
        label = (json.loads(body).get("stand_in") or {}).get("source") if body else None
        check(body is not None and "forming-bar" not in str(label), "a stock window that ends before today's session is labelled by the files in it: %s" % label)
        spy = json.loads(MS.stand_in("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/%s/%s" % ((yday - timedelta(days=9)).isoformat(), yday.isoformat()), now) or b"{}")
        check("volume" not in (spy.get("stand_in") or {"volume": 1}), "a stock's answer carries no volume note and its volume is untouched")
        r.kv(coins=len(scaled), median_with=round(med(scaled), 3) if scaled else None, median_without=round(med(plain), 1) if plain else None)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
