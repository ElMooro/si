#!/usr/bin/env python3
"""ops 14846 - read-only: what the chart's own routes serve after ops 14845, and what the crisis scorecard says on the bank as it
was and as it is (nothing is written)."""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time
import types
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-crisis-scorecard/source"):
    sys.path.insert(0, str(ROOT / p))
B, P = "justhodl-dashboard-live", "https://justhodl-data-proxy.raafouis.workers.dev"


def get(path):
    with urllib.request.urlopen(urllib.request.Request(P + path, headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=60) as x:
        return json.loads(x.read())


def shape(days):
    c = Counter(days)
    return "%d days, weekend %d, doubled %d, last %s" % (len(c), sum(datetime.fromisoformat(k).weekday() > 4 for k in c), sum(v - 1 for v in c.values()), max(c))


def flat(o, p=""):
    if isinstance(o, dict):
        for k, v in o.items():
            yield from flat(v, p + "/" + str(k))
    elif isinstance(o, list):
        for i, v in enumerate(o):
            yield from flat(v, p + "/%d" % i)
    else:
        yield p, o


def main():
    from ops_report import report
    import boto3
    with report("ops_14846_one_bar_a_day_proof") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        for sym in ("^GSPC", "AAPL", "NVDA", "BRK.B", "SPY", "ES=F", "^GDAXI", "^NZ50", "BTC-USD", "EURUSD=X", "USDJPY=X", "GBPUSD=X", "BRLUSD=X", "AUDUSD=X"):
            try:
                d = get("/yf-ohlc?symbol=%s&range=max" % urllib.parse.quote(sym))
                b = d.get("bars") or []
                r.log("chart %s: %s, %s, %s" % (sym, shape([datetime.fromtimestamp(x["time"], timezone.utc).date().isoformat() for x in b]), d.get("source"), d.get("warehouse_key")))
                if sym.endswith("=X"):
                    body = sorted(abs(x["close"] - x["open"]) / (x["high"] - x["low"]) for x in b[-250:-1] if x["high"] > x["low"])
                    r.log("   middle body of the last year's candles: %.0f%% of the day's range; last three %s" % (100 * body[len(body) // 2], [[round(x[k], 5) for k in ("open", "high", "low", "close")] for x in b[-3:]]))
            except Exception as ex:  # noqa: BLE001
                r.log("chart %s: %s" % (sym, repr(ex)[:140]))
            time.sleep(.3)
        for sym in ("AMEX:SPY", "NASDAQ:AAPL", "NASDAQ:NVDA", "NYSE:BRK.B", "I:SPX", "CME_MINI:ES1!", "XETR:DAX", "HKEX:700", "SSE:000001", "FX:EURUSD", "EURUSD", "C:JPYUSD", "COINBASE:BTCUSD"):
            try:
                d = get("/series?id=" + urllib.parse.quote(sym))
                r.log("series %s: %s" % (sym, shape([str(x[0])[:10] for x in d.get("ohlc") or d.get("obs")])))
            except Exception as ex:  # noqa: BLE001
                r.log("series %s: %s" % (sym, repr(ex)[:140]))
            time.sleep(.5)
        # the crisis scorecard on both banks
        import lambda_function as C
        import cs_inputs
        import spx_tail
        key = "data/warm/tv-bars/universe/I__SPX.json.gz"
        now = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=key)["Body"].read()))
        copy = (now.get("repaired") or {}).get("copy_before")
        S, ofr, ciss, spx, months, errors = C.gather(s3, time.monotonic() + 240)
        r.log("scorecard inputs: %d series, %d index days, errors %s; copy %s" % (len(S), len(spx), errors, bool(copy)))
        if copy:
            old = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=copy)["Body"].read()))
            tail = cs_inputs.s3_json(s3, B, spx_tail.DOC)
            was = C.build(S, ofr, ciss, cs_inputs.spx(spx_tail.carry_on(old, tail)), months)
            isnow = C.build(S, ofr, ciss, spx, months)
            for name, a, b in zip(("card", "score", "history"), was, isnow):
                x, y = dict(flat(a)), dict(flat(b))
                diff = [k for k in x.keys() | y.keys() if x.get(k) != y.get(k) and "generated_at" not in k and "duration" not in k]
                r.log("%s: %d figures, %d differ" % (name, len(y), len(diff)))
                for k in sorted(diff)[:40]:
                    r.log("   %s: %s -> %s" % (k, str(x.get(k))[:60], str(y.get(k))[:60]))
            r.log("score %s %s -> %s %s" % (was[1]["score"], was[1]["band"], isnow[1]["score"], isnow[1]["band"]))


if __name__ == "__main__":
    main()
