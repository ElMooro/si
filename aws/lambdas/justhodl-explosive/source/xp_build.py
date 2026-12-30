"""data/explosive.json from the names' last 880 sessions: how far each one's pumps and dumps run, how the year compares with the one before,
what is moving now, and the market's pumps and dumps a month. Pure: no reading, no clock."""
import datetime
import math
import re
import struct
from array import array
from zlib import crc32

import xp_core as X

ETFS_KEY = "data/smart-money-footprints/etfs.json"
SHARDS = 64
MONTH_FIELDS = ["month", "stock pumps started per 100 names", "stock dumps", "stocks", "fund pumps started per 100 names", "fund dumps", "funds"]
RULES = {"pump_stock": X.TRIG["stock"], "pump_fund": X.TRIG["etf"], "pump_geared": X.TRIG["geared"], "look": X.LOOK, "quiet": X.QUIET, "give_back": X.GIVE,
         "window": X.WINDOW, "min_sessions": X.MIN_SESSIONS, "move_dollars": X.MOVE_DOLLARS, "rank_dollars": X.RANK_DOLLARS}
GEAR = re.compile(r"\b(-?\d(\.\d+)?x|ultrapro|ultrashort|inverse|leveraged|bull|bear|microsectors)\b|\bultra\b(?![\s-]*short)|(?<!long/)(?<!long-)(?<!long )\bshort\b"
                  r"(?![\s-]*(term|duration|maturity|dated|income|bond|treasury|treasuries|muni|municipal|high yield|corporate|credit))", re.I)
FIELDS = ["t", "kind", "name", "sector", "cap", "dollars", "leader", "score", "pump", "dump", "pumps", "dumps", "top_pump", "top_pump_day", "top_dump", "top_dump_day",
          "year", "year_ago", "year_n", "year_ago_n", "swing", "sessions", "now", "now_size", "now_best", "now_start", "now_days", "last", "last_size", "last_day"]


def universe(tickers, etfs):
    """{(table, ticker): {k: stock | etf | geared, nm, se, x}}: common shares and exchange-traded funds, the ones that no longer trade too"""
    C = {n: i for i, n in enumerate(tickers["columns"])}
    E = {n: i for i, n in enumerate(etfs["columns"])}
    known = {r[E["t"]]: r for r in etfs["rows"]}
    out = {}
    for r in tickers["rows"]:
        tb, cat, t, name = r[C["table"]], r[C["category"]] or "", r[C["ticker"]], r[C["name"]] or ""
        if tb == "SEP" and "Common Stock" in cat and "Warrant" not in cat:
            out["sep", t] = {"k": "stock", "nm": name, "se": r[C["sector"]], "x": r[C["exchange"]]}
        elif tb == "SFP" and (cat in ("ETN", "ETD", "ETC") or "ETF" in cat):
            f = known.get(t) if r[C["isdelisted"]] != "Y" else None
            if f:
                name = f[E["n"]] or name
            lev = f and f[E["lev"]]
            geared = bool(f and f[E["bear"]]) or (isinstance(lev, (int, float)) and abs(lev) >= 1.25) or bool(GEAR.search(name) or GEAR.search(r[C["name"]] or ""))
            out["sfp", t] = {"k": "geared" if geared else "etf", "nm": name, "se": None, "x": r[C["exchange"]]}
    return out


def unpack(blob):
    """live.bin -> (head, {ticker: (row, closes, dollars)})"""
    import json
    n = int.from_bytes(blob[:4], "little")
    head = json.loads(blob[4:4 + n])
    at, out = 4 + n, {}
    for r in head["names"]:
        c, d = array("f"), array("f")
        c.frombytes(blob[at:at + 4 * r["n"]])
        d.frombytes(blob[at + 4 * r["n"]:at + 8 * r["n"]])
        at += 8 * r["n"]
        out[r["t"]] = [r, c.tolist(), d.tolist()]
    return head, out


def pack(head, names):
    """the reverse, for the tests"""
    import json
    h = json.dumps(dict(head, names=[r for r, _, _ in names.values()])).encode()
    return len(h).to_bytes(4, "little") + h + b"".join(struct.pack("<%df" % len(v), *v) for _, c, d in names.values() for v in (c, d))


def extend(live, days, tail, splits, divs, renames):
    """the sessions after the monthly record: days = their dates, tail = {date: {ticker: [open, high, low, close, volume, closeadj, close as
    traded]}}; splits = {ticker: [(date, value)]}, divs = {ticker: {date: value}} in the share count of today, both dated after the record; renames = {new: old}. Changes live in place."""
    for new, old in renames.items():
        if old in live and new not in live and days and new in tail[days[-1]]:
            live[new] = live.pop(old)
            live[new][0].update(t=new, was=old)
    last = days[-1] if days else ""
    for t, (r, c, d) in live.items():
        sp = [(q, v) for q, v in splits.get(t, ()) if q <= last]
        pay = dict(divs.get(t, ()))
        p = r["p"]
        for _, v in sp:
            p /= v
        seen = 0
        for day in days:
            x = tail[day].get(t) or tail[day].get(r.get("was"))
            if x is None or not x[3] or x[3] <= 0:
                c.append(c[-1]), d.append(0.0)
                continue
            px = x[3]
            if len(x) > 6 and x[6]:                             # the close as traded, in today's share count
                px = x[6]
                for q, v in sp:
                    if q > day:
                        px /= v
            v = pay.get(day, 0.0)
            base = p - v if 0 < v < 0.9 * p else p
            c.append(c[-1] * px / base), d.append(x[3] * (x[4] or 0))
            p, seen = px, len(c)
        r["silent"] = len(c) - seen if days else 0
        r["all"] += len(days)
        r["n"] = len(c)
    return live


def r4(v):
    return None if v is None else round(v, 4)


def size(logs):
    return None if not logs else math.exp(sum(logs) / len(logs)) - 1


def ordinal(day):
    return datetime.date.fromisoformat(day).toordinal() - 729389            # days since December 31, 1997


def name_read(r, c, d, market):
    """one name -> (row without score, five readings or None, moves with indexes on its own window)"""
    c, _, steps = X.clean(c, d, r["k"] != "stock", market)
    adv = X.usual_dollars(d + [0.0])[1:]                    # the 20 sessions up to each one ...
    before = [d[0]] + adv[:-1]                              # ... and up to the one before
    n = len(c)
    ev = X.moves(c, before, steps, X.TRIG[r["k"]])
    lr = [0.0] + [math.log(c[i] / c[i - 1]) for i in range(1, n)]
    for q in steps:
        lr[q] = 0.0
    past = [x for x in ev if x[2] > n - 1 - X.WINDOW]
    return c, adv[-1], ev, past, lr[max(1, n - X.YEAR):]


def build(live, days, moves_before, order, months_before, as_of):
    """live = {ticker: [row, closes, dollars]} up to the last of days (every session since 1997-12-31, the record's own list plus the new
    ones). moves_before = the record's {ticker: moves on the index of days}. order = data/stock-order.json. Returns (doc, {ticker: moves})"""
    ND = len(days)
    spy = live["SPY"]
    sp = [0.0] + [abs(spy[1][i] / spy[1][i - 1] - 1) for i in range(1, len(spy[1]))]
    caps, leaders = order.get("caps_musd") or {}, set(order.get("leaders") or ())
    rows, parts, hist, months = {}, {"stock": {}, "etf": {}, "geared": {}}, {}, {}
    first_month = months_before[-1][0] if months_before else days[0][:7]
    for t, (r, c, d) in live.items():
        n = len(c)
        if r.get("silent", 0) > 5 or n < 60:
            continue
        market = sp[-n:] if n <= len(sp) else [0.0] * (n - len(sp)) + sp
        c, adv, ev, past, lr = name_read(r, c, d, market)
        g = ND - n
        if adv >= X.MOVE_DOLLARS and r["k"] != "geared":
            for i in range(n - 1, -1, -1):
                m = days[g + i][:7]
                if m < first_month:
                    break
                w = months.setdefault(m, {"stock": [0, 0, 0], "etf": [0, 0, 0], "days": set()})
                w["days"].add(g + i)
                w[r["k"]][2] += 1
            for x in ev:
                m = days[g + x[2]][:7]
                if m >= first_month:
                    months[m][r["k"]][0 if x[0] > 0 else 1] += 1
        seam = g + 120 if r["all"] > n else g
        long_ = [m for m in moves_before.get(r.get("was", t), ()) if m[2] < seam] + [[x[0], g + x[1], g + x[2], g + x[3], None if x[4] is None else g + x[4], x[5], x[6]] for x in ev if g + x[2] >= seam]
        hist[t] = [[ordinal(days[m[1]]), ordinal(days[m[3]]), int(round(1000 * m[5]))] + ([1] if m[4] is None else []) for m in long_]
        if adv < X.RANK_DOLLARS:
            continue
        up, dn = [x for x in past if x[0] > 0], [x for x in past if x[0] < 0]
        if n >= X.MIN_SESSIONS:
            parts[r["k"]][t] = X.parts([(x[0], x[5]) for x in past], lr)
        yr, ago = [x for x in ev if x[2] > n - 1 - 252], [x for x in ev if n - 1 - 504 < x[2] <= n - 1 - 252]
        lg = lambda v: [abs(math.log(1 + x[5])) for x in v]  # noqa: E731
        now = [x for x in past if x[4] is None]
        now = now[-1] if now else None
        over = [x for x in past if x[4] is not None]
        over = over[-1] if over else None
        hi, lo = max(up, key=lambda x: x[5], default=None), min(dn, key=lambda x: x[5], default=None)
        at = lambda i: days[g + i]  # noqa: E731
        rows[t] = {"t": t, "kind": r["k"], "name": r["nm"], "sector": r["se"], "cap": caps.get(t) or caps.get(t.replace(".", "-")), "dollars": round(adv / 1e6, 1), "leader": 1 if t in leaders else 0, "score": None,
                   "pump": r4(X.median([x[5] for x in up])), "dump": r4(X.median([x[5] for x in dn])), "pumps": len(up), "dumps": len(dn),
                   "top_pump": r4(hi and hi[5]), "top_pump_day": hi and at(hi[3]), "top_dump": r4(lo and lo[5]), "top_dump_day": lo and at(lo[3]),
                   "year": r4(size(lg(yr))), "year_ago": r4(size(lg(ago))) if n > 504 + X.LOOK else None, "year_n": len(yr), "year_ago_n": len(ago) if n > 504 + X.LOOK else None,
                   "swing": r4(X.swing(lr)), "sessions": min(r["all"], X.WINDOW), "now": now[0] if now else 0, "now_size": r4(c[-1] / c[now[1]] - 1) if now else None, "now_best": r4(now[5]) if now else None,
                   "now_start": at(now[1]) if now else None, "now_days": n - 1 - now[1] if now else None, "last": over[0] if over else 0, "last_size": r4(over[5]) if over else None, "last_day": at(over[3]) if over else None}
    for k, P in parts.items():
        for t, v in X.scores(P).items():
            rows[t]["score"] = round(v, 1)
    table = []
    for m in sorted(months):
        w, q = months[m], len(months[m]["days"])
        row = [m]
        for k in ("stock", "etf"):
            per = w[k][2] / q
            row += [round(100 * w[k][0] / per, 2), round(100 * w[k][1] / per, 2), int(round(per))] if per >= 40 else [None, None, int(round(per))]
        table.append(row)
    top = sorted(rows.values(), key=lambda x: -(x["score"] or -1))
    doc = {"engine": "justhodl-explosive", "version": X.VERSION, "as_of": as_of, "benchmark": "SPY", "fields": FIELDS, "rules": RULES,
           "rows": [[x[f] for f in FIELDS] for x in top], "month_fields": MONTH_FIELDS, "months": [m for m in months_before if m[0] < first_month] + table, "shards": SHARDS,
           "counts": {k: {"ranked": sum(1 for x in top if x["kind"] == k and x["score"] is not None), "new": sum(1 for x in top if x["kind"] == k and x["score"] is None),
                          "pumping": sum(1 for x in top if x["kind"] == k and x["now"] > 0), "dumping": sum(1 for x in top if x["kind"] == k and x["now"] < 0)} for k in parts}}
    return doc, hist


def shards(hist):
    """{number: {ticker: moves}}: 64 files instead of one a name"""
    out = {i: {} for i in range(SHARDS)}
    for t, v in hist.items():
        out[crc32(t.encode()) % SHARDS][t] = v
    return out
