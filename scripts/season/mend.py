#!/usr/bin/env python3
"""Names whose dividend-adjusted closes count a payout twice (or not at all): FMP leaves the payouts before some splits unadjusted (XLU, split in
December 2025, looked 3 points a year too good).  Once a month every name's months are held against the private bank's; where they part six times
or more, the history is worked out again from split-adjusted closes, the payout list and the split list, in the three ways those lists can be
read, and the way that agrees is kept: season-bank/v1/mend.json.gz (private), read by the engine.  A name that stays too
high whatever the way is left out of the lists; one that parts both ways (old prices rounded to a cent, another predecessor company) stays as read."""
import json
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

WAYS = ("payout as adjusted", "payout by its splits", "adjusted payout by its splits")


def payouts(dividends, splits, way):
    """{ day: payout in today's shares }"""
    out = {}
    for x in dividends:
        d, raw, adj = str(x.get("date") or "")[:10], x.get("dividend"), x.get("adjDividend")
        v = raw if way == WAYS[1] else adj
        if len(d) != 10 or not isinstance(v, (int, float)) or v <= 0:
            continue
        if way != WAYS[0]:
            for day, ratio in splits:
                if day > d:
                    v /= ratio
        out[d] = out.get(d, 0.0) + float(v)
    return out


def split_list(rows):
    out = []
    for x in rows:
        a, b, d = x.get("numerator"), x.get("denominator"), str(x.get("date") or "")[:10]
        if isinstance(a, (int, float)) and isinstance(b, (int, float)) and a > 0 and b > 0 and len(d) == 10:
            out.append((d, a / b))
    return out


def line(px, pay):
    """a line that grows with price and payouts, from sorted [(day, split-adjusted close)]"""
    v, out, prev, due, days = 1.0, [], None, 0.0, sorted(pay)
    at = 0
    for d, p in px:
        while at < len(days) and days[at] <= d:
            due += pay[days[at]]
            at += 1
        if prev:
            v *= (p + due) / prev
        due = 0.0
        out.append((d, v))
        prev = p
    return out


def apart(mine, bank):
    both = [k for k in mine if k in bank]
    return len(both), sum(abs(mine[k] - bank[k]) > .3 for k in both)


def main(log=print):
    import record as R
    import lambda_function as L
    import sn_build as B
    from managed_secret import managed_secret
    t0 = time.time()
    with ThreadPoolExecutor(12) as ex:
        packs = list(ex.map(lambda n: R.get(L.bank_key(n)), range(B.SHARDS)))
    done = min(p["month"] for p in packs)
    mine = {t: B.returns(b) for p in packs for t, b in p["t"].items()}
    sep, sfp = (R.get("sharadar-bank/m/%s.json.gz" % k)["t"] for k in ("sep", "sfp"))

    def bank(t):
        q, out = sfp.get(t) or sep.get(t) or {}, {}
        ks = sorted(q)
        for a, b in zip(ks, ks[1:]):
            ka, kb = (int(z[:4]) * 12 + int(z[5:7]) - 1 for z in (a, b))
            if kb == ka + 1 and q[a][1] and q[b][1]:
                out[kb] = 100 * (q[b][1] / q[a][1] - 1)
        return out
    held = {t: apart(m, bank(t)) for t, m in mine.items()}
    todo = sorted(t for t, (n, f) in held.items() if n >= 24 and f >= 6 and f > .03 * n)
    log("held against the bank %d names, to work out again %d" % (sum(n >= 24 for n, _ in held.values()), len(todo)))
    api = L.Fmp(managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)))

    def again(t):
        s, px = t.replace(".", "-"), {}
        for a, b in L.WINDOWS:
            d = api.get("historical-price-eod/light", symbol=s, **{"from": a, **({"to": b} if b else {})})
            px.update({x["date"][:10]: float(x["price"]) for x in d if x.get("price")})
            if not d:
                break
        px = [x for x in sorted(px.items()) if L.C.ym(x[0]) <= done]
        dv, sp = api.get("dividends", symbol=s, limit=1000), split_list(api.get("splits", symbol=s, limit=1000))
        k, tries = bank(t), []
        for w in WAYS:
            row = B.bank_row(line(px, payouts(dv, sp, w)), L.FIRST, done)
            n, f = apart(B.returns(row), k)
            tries.append((f / n if n else 1.0, w, n, f, row))
        return t, min(tries, key=lambda x: x[0])

    def too_high(t):
        """payouts counted twice push every one of those months up; prices rounded to a cent, or another predecessor company, push both ways"""
        k = bank(t)
        far = [mine[t][m] - k[m] for m in mine[t] if m in k and abs(mine[t][m] - k[m]) > .3]
        return len(far) >= 6 and sum(x > 0 for x in far) >= .8 * len(far)
    out, left, ways = {}, {}, Counter()
    with ThreadPoolExecutor(12) as ex:
        for t, (share, w, n, f, row) in ex.map(again, todo):
            before = held[t][1] / held[t][0]
            if share <= .03:
                out[t] = row
                ways[w] += 1
            elif share < .6 * before and share <= .06:
                out[t] = row
                ways[w + ", nearly"] += 1
            elif too_high(t):
                left[t] = "%d of %d, best way %d of %d" % (held[t][1], held[t][0], f, n)
    log("mended %d %s; left out %d %s; refusals %s; %.0f s" % (len(out), dict(ways), len(left), sorted(left.items()), api.errors or "none", time.time() - t0))
    log("sector and market funds mended: %s, left out: %s" % (sorted(set(out) & {x[0] for x in B.CALENDAR}), sorted(set(left) & {x[0] for x in B.CALENDAR})))
    if "dry" not in sys.argv:
        client = L.s3()
        old = L.get_json(client, L.BANK + "mend.json.gz") or {}
        if old.get("month") == done:                                  # the bank already holds this month's mended histories: they agree now, keep them
            out, left = {**(old.get("t") or {}), **out}, {**{t: "" for t in old.get("out") or []}, **left}
        L.put_json(client, L.BANK + "mend.json.gz", {"month": done, "t": out, "out": sorted(left)})
        for n, p in enumerate(packs):                                 # and the histories themselves, so whatever version reads them reads them right
            hit = [t for t in p["t"] if t in out]
            if hit:
                L.put_json(client, L.bank_key(n), dict(p, t={t: B.mended(b, out.get(t)) for t, b in p["t"].items()}))
        log("in the bank: %d mended in all, %d left out" % (len(out), len(left)))
    return out, left


if __name__ == "__main__":
    main()
