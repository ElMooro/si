"""cm_options 1.0.0 - Bitcoin and ether options read from Deribit's public book: what traders expect, what a fall costs to insure, where the
big bets sit, and whether dear or cheap options ever told you what the price did next (pure)."""
import math
from datetime import date, datetime, timezone

import crypto_study as S

MON = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}


def cdf(x):
    return .5 * (1 + math.erf(x / math.sqrt(2)))


def black(f, k, t, v, call):
    """price of an option on the forward, in dollars, no interest"""
    if t <= 0 or v <= 0:
        return max(0.0, f - k if call else k - f)
    s = v * math.sqrt(t)
    a = math.log(f / k) / s + s / 2
    return f * cdf(a) - k * cdf(a - s) if call else k * cdf(s - a) - f * cdf(-a)


def parse(rows, now):
    """[(expiry iso, years left, strike, call?, open interest in coins, implied swing, forward, dollar volume)]"""
    out = []
    for r in rows or []:
        p = (r.get("instrument_name") or "").split("-")
        if len(p) != 4:
            continue
        try:
            d = p[1]
            e = datetime(2000 + int(d[-2:]), MON[d[-5:-2]], int(d[:-5]), 8, tzinfo=timezone.utc)
            k = float(p[2])
        except (KeyError, ValueError):
            continue
        t = (e - now).total_seconds() / 86400 / 365
        f = r.get("underlying_price")
        if t <= 0 or not f:
            continue
        out.append((e.date().isoformat(), t, k, p[3] == "C", r.get("open_interest") or 0.0, (r.get("mark_iv") or 0) / 100, f, r.get("volume_usd") or 0.0))
    return out


def smile(rows, x, f):
    """implied swing at a strike, between the strikes there are"""
    pts = {}
    for _, _, k, call, _, iv, _, _ in rows:
        if iv > 0 and ((k >= f) == call):   # the side with no value inside: the traded one
            pts[k] = iv
    ks = sorted(pts)
    if not ks:
        return None
    if x <= ks[0]:
        return pts[ks[0]]
    if x >= ks[-1]:
        return pts[ks[-1]]
    for a, b in zip(ks, ks[1:]):
        if a <= x <= b:
            return pts[a] + (pts[b] - pts[a]) * (x - a) / (b - a)


def pain(rows):
    """the price at expiry at which all option holders together get the least"""
    ks = sorted({r[2] for r in rows})
    best = None
    for s in ks:
        pay = sum(o * max(0.0, (s - k) if c else (k - s)) for _, _, k, c, o, _, _, _ in rows)
        if best is None or pay < best[0]:
            best = (pay, s)
    return best[1] if best else None


def book(rows, spot):
    exp = {}
    for r in rows:
        exp.setdefault(r[0], []).append(r)
    out = []
    for e, rs in sorted(exp.items()):
        t, f = rs[0][1], S.med([r[6] for r in rs])
        atm = smile(rs, f, f)
        co, po = sum(r[4] for r in rs if r[3]), sum(r[4] for r in rs if not r[3])
        if not atm or co + po <= 0:
            continue
        move = 2 * black(f, f, t, atm, True) / f   # the price of a bet on a move either way
        row = {"e": e, "days": round(t * 365, 1), "calls": round(co), "puts": round(po), "usd": round((co + po) * spot), "pc": round(po / co, 2) if co else None, "iv": round(atm, 4), "move": round(move, 4), "pain": pain(rs), "vol": round(sum(r[7] for r in rs)), "fwd": round(f, 2)}
        if t * 365 >= 5:
            # 25-delta skew: what calls above cost against puts below
            s = atm * math.sqrt(t)
            up, dn = f * math.exp(.6745 * s + s * s / 2), f * math.exp(-.6745 * s + s * s / 2)
            row["skew"] = round(smile(rs, up, f) - smile(rs, dn, f), 4)
        out.append(row)
    return out


def near(exps, days):
    c = [x for x in exps if x["days"] >= 5]
    return min(c, key=lambda x: abs(x["days"] - days)) if c else None


def insure(rows, exps, spot):
    """what it costs to be paid for every dollar of fall beyond 10, 20 or 30 in 100, for about one, three and six months"""
    out, seen = [], set()
    for want in (30, 90, 180):
        x = near(exps, want)
        if not x or x["e"] in seen:
            continue
        seen.add(x["e"])
        rs = [r for r in rows if r[0] == x["e"]]
        t = rs[0][1]
        r = {"e": x["e"], "days": x["days"]}
        for d in (10, 20, 30):
            k = spot * (1 - d / 100)
            v = smile(rs, k, x["fwd"])
            r["p%d" % d] = round(black(x["fwd"], k, t, v, False) / spot, 4)
        for d in (20, 50):   # what the market gives for a rise: chance of ending above
            k = spot * (1 + d / 100)
            v = smile(rs, k, x["fwd"])
            r["up%d" % d] = round(cdf((math.log(x["fwd"] / k) - v * v * t / 2) / (v * math.sqrt(t))), 4)
        k = spot * .8
        v = smile(rs, k, x["fwd"])
        r["dn20"] = round(1 - cdf((math.log(x["fwd"] / k) - v * v * t / 2) / (v * math.sqrt(t))), 4)
        out.append(r)
    return out


def strikes(rows, spot, least=.4, most=2.2):
    """open interest by strike, steps joined so that a chart can show them"""
    raw = spot / 20
    ten = 10 ** math.floor(math.log10(raw))
    step = min((1, 2.5, 5, 10), key=lambda q: abs(q * ten - raw)) * ten
    b = {}
    for _, _, k, c, o, _, _, _ in rows:
        if least * spot <= k <= most * spot:
            q = round(k / step) * step
            x = b.setdefault(q, [0.0, 0.0])
            x[0 if c else 1] += o
    return [[k, round(v[0]), round(v[1])] for k, v in sorted(b.items())]


def doc(days, books, px, dvol, skews, gex, now):
    """books: {"BTC": Deribit rows}, px and dvol on days, skews: the system's own daily skew since June 2026"""
    out = {"as_of": days[-1], "coins": {}}
    for c, rows in books.items():
        ps, dv = px[c], dvol.get(c)
        rs = parse(rows, now)
        if not rs:
            continue
        spot = S.med([r[6] for r in rs if r[1] * 365 < 10] or [r[6] for r in rs])
        ex = book(rs, spot)
        m1 = near(ex, 30)
        o = {"spot": round(spot, 2), "expiries": ex, "insure": insure(rs, ex, spot), "strikes": strikes(rs, spot), "calls": round(sum(r[4] for r in rs if r[3])), "puts": round(sum(r[4] for r in rs if not r[3])),
             "usd": round(sum(r[4] for r in rs) * spot), "month": m1, "week": near(ex, 7), "series": {}}
        o["pc"] = round(o["puts"] / o["calls"], 2) if o["calls"] else None
        g = (gex or {}).get(c.lower()) or {}
        if g.get("gamma_flip"):
            o["flip"], o["net_gamma"] = g["gamma_flip"], g.get("net_gex_usd")
        if skews:
            k = "%s_rr_30d" % c.lower()
            q = [(r["date"], r[k]) for r in skews if r.get(k) is not None]
            if q:
                o["series"]["skew"] = {"d": [a for a, _ in q], "v": [b for _, b in q]}
        if dv and any(v is not None for v in dv):
            rv = realized(ps)
            i0 = next(i for i, v in enumerate(dv) if v is not None)
            gap = [None if a is None or b is None else a - b for a, b in zip(dv, rv)]
            later = [None if i + 30 >= len(dv) or dv[i] is None or rv[i + 30] is None else dv[i] - rv[i + 30] for i in range(len(dv))]
            w = [v for v in later if v is not None]
            o["paid"] = {"share": round(sum(1 for v in w if v > 0) / len(w), 3), "avg": round(sum(w) / len(w), 1), "n": len(w)} if w else None
            r1 = S.rank_window(dv, 365, 180)
            o["now"] = {"dvol": round(dv[-1], 1), "rank": round(100 * (r1[-1] or 0)), "real": round(rv[-1], 1), "gap": round(gap[-1], 1), "y": None if dv[-366] is None else round(dv[-1] - dv[-366], 1)}
            o["series"].update(dvol=S.pack(days, dv, i0), real=S.pack(days, rv, i0))
            sp = "2024-01-01"
            sk = c.lower()
            o["tests"] = [S.test_row("dear", "Options dear", "Expected swings in the top tenth of their past year: fear is high. Does the price rise next?", [None if v is None else v >= .9 for v in r1], ps, days, sp, 1, sk, i0),
                          S.test_row("cheap", "Options cheap", "Expected swings in the bottom tenth of their past year: nobody worries. Does it fall next?", [None if v is None else v <= .1 for v in r1], ps, days, sp, -1, sk, i0),
                          S.test_row("calmer", "Expected swings above real ones", "Options cost 10 points more than the last month's real swings: does the price rise next?", [None if v is None else v > 10 for v in gap], ps, days, sp, 1, sk, i0)]
        out["coins"][c] = o
    b = out["coins"].get("BTC")
    if b and b["month"]:
        out["line"] = "Bitcoin may move %.0f%% either way in %.0f days; a 20%% fall costs %.1f%% to insure" % (100 * b["month"]["move"], b["month"]["days"], 100 * b["insure"][0]["p20"])
    return out


def realized(ps, n=30):
    r = [None] + [math.log(b / a) if a and b else None for a, b in zip(ps, ps[1:])]
    out = [None] * len(ps)
    for i in range(n, len(ps)):
        w = r[i - n + 1:i + 1]
        if None not in w:
            m = sum(w) / n
            out[i] = 100 * math.sqrt(sum((x - m) ** 2 for x in w) / (n - 1) * 365)
    return out


def tape(trades, spot, now, keep=None, n=25):
    """the last day's option trades: what buyers and sellers paid for calls and for puts, and the largest single trades. trades: Deribit's own rows"""
    T, seen = {}, {"cb": 0.0, "cs": 0.0, "pb": 0.0, "ps": 0.0}
    for x in trades:
        p = str(x.get("instrument_name") or "").split("-")
        try:
            e = datetime.strptime(p[1], "%d%b%y").date()
            k, amt = float(p[2].replace("d", ".")), float(x["amount"])
            usd = amt * float(x["price"]) * float(x.get("index_price") or spot)
        except (IndexError, KeyError, TypeError, ValueError):
            continue
        call, buy = p[3] == "C", x.get("direction") == "buy"
        seen[("c" if call else "p") + ("b" if buy else "s")] += usd
        b = x.get("block_trade_id")
        i = (b, x["instrument_name"], buy) if b else (x.get("trade_id") or len(T), x["instrument_name"], buy)
        q = T.setdefault(i, {"e": e.isoformat(), "k": k, "call": call, "buy": buy, "n": 0.0, "usd": 0.0, "iv": x.get("iv"), "block": bool(b), "t": x.get("timestamp")})
        q["n"] += amt
        q["usd"] += usd
    if not T:
        return None
    big = sorted(T.values(), key=lambda q: -q["usd"])[:n]
    for q in big:
        q.update(n=round(q["n"], 1), usd=round(q["usd"]), size=round(q["n"] * spot), away=round(q["k"] / spot - 1, 3), days=(date.fromisoformat(q["e"]) - now.date()).days)
    tot = sum(seen.values())
    keep = dict(keep or {})
    keep[now.date().isoformat()] = [round(seen[k]) for k in ("cb", "cs", "pb", "ps")]
    return {"n": len(T), "usd": round(tot), "block": round(100 * sum(q["usd"] for q in T.values() if q["block"]) / tot) if tot else None, **{k: round(v) for k, v in seen.items()}, "big": big, "keep": {k: keep[k] for k in sorted(keep)[-1500:]}}
