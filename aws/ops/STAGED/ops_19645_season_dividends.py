#!/usr/bin/env python3
"""ops 19645 - read only: are dividends counted once in Season's months?  Every name's months against the private bank's (counts only), and for the
names that differ: the same months worked out from split-adjusted closes and the dividend list instead."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / p) for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-season/source", "scripts/season")]
NAME = "ops_19645_season_dividends"


def main():
    from ops_report import report
    import record as R
    import sn_build as B
    import sn_core as C
    import lambda_function as L
    from managed_secret import managed_secret
    with report(NAME) as r:
        with ThreadPoolExecutor(12) as ex:
            packs = list(ex.map(lambda n: R.get(L.bank_key(n))["t"], range(B.SHARDS)))
        mine = {t: B.returns(b) for p in packs for t, b in p.items()}
        sep, sfp = (R.get("sharadar-bank/m/%s.json.gz" % k)["t"] for k in ("sep", "sfp"))
        acts = R.get("sharadar-bank/actions.json.gz")["rows"]
        split, pays = {}, Counter()
        for x in acts:
            if "split" in str(x[1]).lower() and isinstance(x[4], (int, float)) and x[4] not in (0, 1):
                split[x[2]] = max(split.get(x[2], ""), x[0])
            elif "dividend" in str(x[1]).lower():
                pays[x[2]] += 1

        def bank(t):
            q = sfp.get(t) or sep.get(t) or {}
            ks = sorted(q)
            out = {}
            for a, b in zip(ks, ks[1:]):
                ka, kb = (int(z[:4]) * 12 + int(z[5:7]) - 1 for z in (a, b))
                if kb == ka + 1 and q[a][1] and q[b][1]:
                    out[kb] = 100 * (q[b][1] / q[a][1] - 1)
            return out
        off, n, months, wrong = [], 0, 0, 0
        for t, m in mine.items():
            k = bank(t)
            both = [i for i in m if i in k]
            if len(both) < 24:
                continue
            n += 1
            d = [(i, m[i] - k[i]) for i in both]
            far = [x for x in d if abs(x[1]) > .3]
            months += len(d)
            wrong += len(far)
            up = [x for x in far if x[1] > 0]
            if len(up) >= 6 and len(up) >= .8 * len(far):
                off.append((t, len(far), len(both), statistics.median(x[1] for x in up)))
        r.log("names compared %d, months %d, further than 0.3 apart %d (%.2f%%)" % (n, months, wrong, 100 * wrong / months))
        r.log("names whose months run too high six times or more: %d; their last split by year: %s; no split known: %d" % (len(off), sorted(Counter(split[t][:4] for t, *_ in off if t in split).items())[-12:], sum(t not in split for t, *_ in off)))
        have = {t for t, *_ in off}
        for y in range(2014, 2027):
            q = [t for t in mine if split.get(t, "")[:4] == str(y) and pays[t] > 8]
            r.log("last split in %d and a payer: %d names, too high %d" % (y, len(q), sum(t in have for t in q)))
        r.log("sector funds among them: %s" % sorted(have & {x[0] for x in B.CALENDAR}))
        api = L.Fmp(managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)))

        def again(t):
            px = {}
            for a, b in L.WINDOWS:
                q = {"symbol": t.replace(".", "-"), "from": a, **({"to": b} if b else {})}
                d = api.get("historical-price-eod/light", **q)
                px.update({x["date"][:10]: float(x["price"]) for x in d if x.get("price")})
                if not d:
                    break
            dv = api.get("dividends", symbol=t.replace(".", "-"), limit=1000)
            res = {}
            days = sorted(px)
            for field in ("adjDividend", "dividend"):
                pay = {}
                for x in dv:
                    if x.get(field):
                        pay[x["date"][:10]] = pay.get(x["date"][:10], 0) + float(x[field])
                v, line, prev, due = 1.0, [], None, 0.0
                for d in days:
                    due += pay.get(d, 0.0)
                    if prev:
                        v *= (px[d] + due) / prev
                        due = 0.0
                    line.append((d, v))
                    prev = px[d]
                k, m = bank(t), {a: b for a, b in C.month_returns(line, L.FIRST).items()}
                both = [i for i in m if i in k]
                res[field] = (len(both), sum(abs(m[i] - k[i]) > .3 for i in both))
            return t, res, len(dv), sorted(dv[0]) if dv else None
        some = [x[0] for x in sorted(off, key=lambda x: -x[1])[:60]] + ["XLU", "XLE", "XLK", "KO", "AAPL", "NVDA", "WMT", "SPY", "TLT", "O"]
        ok = bad = 0
        with ThreadPoolExecutor(8) as ex:
            for t, res, k, cols in ex.map(lambda t: again(t) if True else None, some):
                a = res["adjDividend"]
                good = a[0] and a[1] <= .03 * a[0]
                ok, bad = ok + bool(good), bad + (not good)
                if t in some[-10:] or not good:
                    r.log("%s: %d payouts listed; months apart by more than 0.3: with the split-adjusted payout %d of %d, with the raw payout %d" % (t, k, a[1], a[0], res["dividend"][1]))
        r.log("worked out again: %d good, %d not; fields %s" % (ok, bad, cols))


if __name__ == "__main__":
    main()
