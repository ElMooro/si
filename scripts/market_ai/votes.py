"""votes - what his brain says about each market right now: every idea from his notes whose sign is on this month, for less against, each
counted by how many notes say it; and whether listening to that count would have worked since 1996.

The count uses every idea that can be measured, also those that failed on their own, because a crowd of weak hints can still be worth more
than each one. Whether it is, is tested like any other claim: both halves of the years, and against the same count moved to other dates."""
from __future__ import annotations

import numpy as np

import brain as B
import claims as N
import book as K
import focus as FO

MARKETS = [("sp500", ("spx_12m", "spx_3m", "spx_dd12", "spx_dd6"), "spx_12m"), ("nasdaq", ("ndx_12m", "n:nasdaq_3"), "ndx_12m"), ("small_caps", ("n:small_caps_12", "n:small_caps_3"), "n:small_caps_12"), ("emerging_stocks", ("eem_12m", "n:emerging_stocks_3"), "eem_12m"),
           ("treasuries", ("tlt_12m", "n:treasuries_3"), "tlt_12m"), ("yield_10y", ("dgs10_chg6", "n:yield_10y_3"), "dgs10_chg6"), ("junk_spread", ("hy_chg6", "n:junk_spread_3"), "hy_chg6"), ("dollar", ("dollar_6m", "n:dollar_3"), "dollar_6m"),
           ("gold", ("gold_12m", "n:gold_3"), "gold_12m"), ("oil", ("oil_12m", "n:oil_3"), "oil_12m"), ("copper", ("copper_12m", "n:copper_3"), "copper_12m"), ("bitcoin", ("btc_12m", "btc_dd12", "n:bitcoin_3"), "btc_12m"), ("recession", ("rec12", "rec18"), "rec12")]
LEAST = 4                                                                  # fewer signs than this is no crowd


def count(rules, weight, data, last_month):
    """-> {month: (for, against)} from the rules' own signs, each known only after its figures were out; and today's signs."""
    month, now = {}, []
    for r in rules:
        try:
            _, on, _, _ = B.R2._fire(r, data)
        except Exception:  # noqa: BLE001
            continue
        if not on:
            continue
        w = weight.get(B.fingerprint(r), 1) ** .5                         # an idea in nine notes counts three times one in a single note
        for m, v in on.items():
            if v:
                z = month.setdefault(m, [0.0, 0.0, 0])
                z[0 if r["dir"] > 0 else 1] += w
                z[2] += 1
        if on[max(on)] and max(on) >= B.BC.add_months(last_month, -4):      # a series that stopped says nothing about today
            now.append((w, r))
    return month, sorted(now, key=lambda x: -x[0])


def judge(month, target, data, tg, last_month):
    """months when more of his signs said up than down, against the other months."""
    on = {m: a > b for m, (a, b, n) in month.items() if n >= LEAST and a != b}
    t = tg.get(target) or {}
    if len(on) < 100 or not t:
        return None
    onsets = [m for m in sorted(on) if on[m] and not on.get(B.BC.add_months(m, -1))]
    verdict, _, full = B.BC.verdict_of(on, onsets, t, {"target": target, "dir": 1}, last_month)
    p = None
    if verdict in ("held", "held_thin"):
        with_ = B.R2._fire
        B.R2._fire = lambda r, d: (None, on, onsets, 0)
        try:
            p = N.luck({"target": target, "dir": 1}, data, tg)
        finally:
            B.R2._fire = with_
    ks = [m for m in on if m in t and m >= B.BC.START]
    up = np.array([on[m] for m in ks])
    y = np.array([t[m] for m in ks])
    return {"works": bool(verdict in ("held", "held_thin") and p is not None and p < .05 / len(MARKETS)), "luck": p, "months": len(ks), "up": None if not up.any() else round(float(y[up].mean()), 2), "down": None if up.all() else round(float(y[~up].mean()), 2), "gain": full.get("diff")}


def board(links, data, tg, last_month):
    """[{market, name, for, against, says, record, signs}] for the page."""
    rules, weight, own, videos = {}, {}, {}, {}
    for a in links:
        if a["rule"]:
            f = B.fingerprint(a["rule"])
            rules[f] = a["rule"]
            weight[f] = weight.get(f, 0) + FO.voice(a)
            own[f] = own.get(f, 0) + a["n"]
            videos[f] = max(videos.get(f, 0), a["videos"])
    out = []
    for name, targets, main in MARKETS:
        rs = [r for r in rules.values() if r["target"] in targets]
        if len(rs) < LEAST:
            continue
        month, now = count(rs, weight, data, last_month)
        a, b = sum(w for w, r in now if r["dir"] > 0), sum(w for w, r in now if r["dir"] < 0)
        n = [sum(r["dir"] > 0 for _, r in now), sum(r["dir"] < 0 for _, r in now)]
        out.append({"id": name, "name": K.cap(K.BOOK[name][2]), "ideas": len(rs), "for": n[0], "against": n[1], "share": round(a / (a + b), 3) if a + b else None, "record": judge(month, main, data, tg, last_month),
                    "signs": [[r["words"], r["dir"], own[B.fingerprint(r)], videos[B.fingerprint(r)]] for _, r in now[:6]]})
    return out
