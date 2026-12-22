#!/usr/bin/env python3
"""ops 15610 - the chart's saved copies of CoinMarketCap's crypto totals rebuilt with symdir free_lanes 2.13.2 (Khalid, 2026-12-22).
The directory serves its saved copy at any age and only adds new days, so OTHERS.D stayed at its October start and every day sat one day late.
Each copy that came from CoinMarketCap's totals is backed up in the private bucket, then rewritten by the directory's own code. Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path[:0] = [str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"), str(ROOT / "aws" / "shared")]
PRIV = "justhodl-ops-private-857687956942"


def main():
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
    os.environ.setdefault("AWS_REGION", "us-east-1")
    from ops_report import report
    import free_lanes as F
    import lambda_function as L
    fails, stamp = [], datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    with report("ops_15610_cryptocap_saved_copies") as r:
        ids = sorted(set(list(F.CMC_IDS) + list(F.COIN_SHARE)))
        for sym in ids:
            key = L._cache_key(sym)
            try:
                raw = L.s3.get_object(Bucket=L.BUCKET, Key=key)["Body"].read()
                old = json.loads(raw)
            except Exception:  # noqa: BLE001
                r.log("%s: no saved copy" % sym)
                continue
            if "coinmarketcap" not in json.dumps({k: old.get(k) for k in ("source", "market_history_quality", "fmp_symbol", "name")}).lower():
                r.log("%s: saved copy comes from %s, left alone" % (sym, str(old.get("source"))[:80]))
                continue
            fl = L._fmp_lane_bars(sym)
            if not fl or len(fl.get("ohlc") or []) < len(old.get("ohlc") or []) - 3:
                fails.append(sym)
                r.fail("%s: %d days worked out against %d saved, left alone" % (sym, len((fl or {}).get("ohlc") or []), len(old.get("ohlc") or [])))
                continue
            L.s3.put_object(Bucket=PRIV, Key="backups/cryptocap-copies-%s/%s.json" % (stamp, sym.replace(":", "__")), Body=raw)
            new = L._fmp_result(sym, sym, old.get("name") or sym, fl)
            L._cache_put(sym, new)
            a, b = old["ohlc"], new["ohlc"]
            recent = [x[4] for x in b if x[0] >= "2026-10-25"]
            r.log("%s since October 25: lowest %.5g, highest %.5g, %d days" % (sym, min(recent), max(recent), len(recent)))
            r.ok("%s: %d days from %s, now %d from %s; last %s %.6g (was %s %.6g)" % (sym, len(a), a[0][0], len(b), b[0][0], b[-1][0], b[-1][4], a[-1][0], a[-1][4]))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
