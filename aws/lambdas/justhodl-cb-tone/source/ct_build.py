"""Pure building blocks of the central bank tone book: scored speeches + BIS policy rates -> each bank's tone month by month, the
global tone, and a test of whether tone came before rate moves. No network here."""
from __future__ import annotations

from collections import defaultdict

import ct_words as W

MIN_PHRASES = 3          # a single speech with fewer policy phrases gets no score of its own
MIN_POOL = 6             # a bank's month (or months) needs this many phrases across its speeches
AHEAD = 6                # months ahead for the rate test
BASE = 36                # months of the bank's own past the tone is held against
SPLIT = "2011-01"


def tone(h, d, floor=MIN_PHRASES):
    return round((h - d) / float(h + d), 3) if h + d >= floor else None


def month(d):
    return d[:7]


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7])
    k = y * 12 + mo - 1 + n
    return "%04d-%02d" % (k // 12, k % 12 + 1)


def score_rows(rows):
    """[{url,title,description,date,text,author}] -> bank entries without text"""
    out = []
    for r in rows:
        h, d, words = W.count(r.get("text") or "")
        b = W.bank_of(r.get("description"), r.get("title"), r.get("author"))
        out.append({"u": r.get("url"), "d": (r.get("date") or "")[:10], "b": b, "a": (r.get("author") or "")[:80], "t": (r.get("title") or "")[:200],
                    "h": h, "v": d, "w": words, "s": tone(h, d)})
    return out


def monthly(speeches):
    """{bank: {month: [tone of the month's phrases pooled, speeches, hawkish, dovish]}} and the global {month: [mean of bank tones, banks]}"""
    acc = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))
    for s in speeches:
        if s.get("b") and len(s.get("d") or "") >= 7:
            x = acc[s["b"]][month(s["d"])]
            x[0] += 1
            x[1] += s.get("h") or 0
            x[2] += s.get("v") or 0
    out = {b: {m: [tone(x[1], x[2], MIN_POOL), x[0], x[1], x[2]] for m, x in ms.items()} for b, ms in acc.items()}
    g = defaultdict(list)
    for b, ms in out.items():
        for m, x in ms.items():
            if x[0] is not None:
                g[m].append(x[0])
    glob = {m: [round(sum(v) / len(v), 3), len(v)] for m, v in g.items()}
    return out, glob


def roll(ms, m, k=3):
    """tone of all the bank's phrases over the k months to m; None with fewer than MIN_POOL phrases or 2 speeches"""
    h = d = n = 0
    for i in range(k):
        x = ms.get(madd(m, -i))
        if x:
            n += x[1]
            h += x[2]
            d += x[3]
    return (tone(h, d, MIN_POOL), n) if n >= 2 else (None, n)


def rate_at(rates, m):
    for i in range(3):
        v = rates.get(madd(m, -i))
        if v is not None:
            return v
    return None


def test(mon, rates_by_area):
    """for every bank month: tone over 3 months minus the bank's own 36-month average, against the policy rate 6 months later"""
    out = {}
    for per, lo, hi in (("early", "0000", SPLIT), ("late", SPLIT, "9999")):
        right = n = ups = moves = 0
        banks = set()
        for b, ms in mon.items():
            area = W.INFO[b]["area"]
            rates = rates_by_area.get(area)
            if not rates or area == "XM" and b != "ECB":
                continue
            for m in sorted(ms):
                if not (lo <= m < hi):
                    continue
                t3, k = roll(ms, m)
                past = [roll(ms, madd(m, -j))[0] for j in range(3, BASE + 3)]
                past = [x for x in past if x is not None]
                r0, r6 = rate_at(rates, m), rate_at(rates, madd(m, AHEAD))
                if t3 is None or len(past) < 12 or r0 is None or r6 is None:
                    continue
                ch = r6 - r0
                if abs(ch) < 0.01:
                    continue
                moves += 1
                ups += ch > 0
                lean = t3 - sum(past) / len(past)
                if abs(lean) < 0.02:
                    continue
                n += 1
                right += (lean > 0) == (ch > 0)
                banks.add(b)
        base = round(100.0 * max(ups, moves - ups) / moves) if moves else None
        out[per] = {"n": n, "right": right, "share": round(100.0 * right / n) if n else None, "moves": moves, "guess_share": base, "banks": len(banks)}
    e, l = out["early"], out["late"]
    out["verdict"] = ("held up in both periods" if e["share"] and l["share"] and e["share"] > (e["guess_share"] or 0) + 5 and l["share"] > (l["guess_share"] or 0) + 5
                      else "no edge" if e["share"] is not None else "too few")
    return out


def pack(ms, first="1996-01"):
    """{month: [v, n]} -> [first month, [v or None]] up to the newest month"""
    ms = {m: x for m, x in (ms or {}).items() if x[0] is not None}
    if not ms:
        return None
    ks = sorted(ms)
    m, vals = ks[0], []
    while m <= ks[-1]:
        x = ms.get(m)
        vals.append(x[0] if x else None)
        m = madd(m, 1)
    return [ks[0], vals]


def banks_table(mon, speeches, rates_by_area, today_m):
    count = defaultdict(int)
    last = {}
    for s in speeches:
        if s.get("b"):
            count[s["b"]] += 1
            last[s["b"]] = max(last.get(s["b"], ""), s.get("d") or "")
    rows = []
    for b, ms in mon.items():
        newest = max(ms)
        if not any(x[0] is not None for x in ms.values()):
            continue
        t3, k = roll(ms, newest)
        t3y, _ = roll(ms, madd(newest, -12))
        t12 = roll(ms, newest, 12)[0]
        info = W.INFO[b]
        rates = rates_by_area.get(info["area"]) or {}
        rk = sorted(rates)
        r_now = rates[rk[-1]] if rk else None
        r_y = rate_at(rates, madd(rk[-1], -12)) if rk else None
        rows.append({"b": b, "n": info["name"], "area": info["area"], "group": info["group"], "speeches": count[b], "last": last.get(b),
                     "month": newest, "tone3": t3, "tone3_n": k, "tone3_y": t3y, "chg": round(t3 - t3y, 3) if t3 is not None and t3y is not None else None,
                     "tone12": t12, "rate": r_now, "rate_month": rk[-1] if rk else None,
                     "rate_chg": round(r_now - r_y, 2) if r_now is not None and r_y is not None else None, "stale": madd(newest, 12) < today_m})
    first = [r for r in rows if r["b"] == "FED"]
    rest = sorted([r for r in rows if r["b"] != "FED"], key=lambda r: (r["stale"], r["tone3"] is None, -(r["tone3"] or -9), r["n"]))
    return first + rest


def years(mon, glob):
    out = {"global": {}}
    for m, (v, n) in glob.items():
        out["global"].setdefault(m[:4], []).append(v)
    out["global"] = {y: round(sum(v) / len(v), 3) for y, v in out["global"].items()}
    for b, ms in mon.items():
        yy = defaultdict(lambda: [0, 0])
        for m, x in ms.items():
            yy[m[:4]][0] += x[2]
            yy[m[:4]][1] += x[3]
        out[b] = {y: tone(h, d, MIN_POOL) for y, (h, d) in yy.items() if tone(h, d, MIN_POOL) is not None}
    return out


def read_line(rows, glob):
    fed = next((r for r in rows if r["b"] == "FED"), None)
    s = ""
    if fed and fed["tone3"] is not None:
        s += "The Fed's speeches lean %s (%+.2f over the 3 months to %s%s)." % (
            "hawkish" if fed["tone3"] > 0.05 else "dovish" if fed["tone3"] < -0.05 else "neutral", fed["tone3"], fed["month"],
            ", %s than a year earlier" % ("more hawkish" if fed["chg"] > 0 else "more dovish") if fed.get("chg") is not None and abs(fed["chg"]) >= 0.05 else "")
    live = [r for r in rows if not r["stale"] and r["tone3"] is not None and r["b"] != "FED"]
    if live:
        s += " Most hawkish now: %s; most dovish: %s." % (live[0]["n"], live[-1]["n"])
    return s.strip()


def build(speeches, rates_by_area, today):
    mon, glob = monthly(speeches)
    tm = today.isoformat()[:7]
    rows = banks_table(mon, speeches, rates_by_area, tm)
    scored = [s for s in speeches if s.get("s") is not None]
    recent = sorted([s for s in speeches if s.get("b")], key=lambda s: s.get("d") or "", reverse=True)[:80]
    hist = {b: pack(ms) for b, ms in mon.items()}
    hist["global"] = pack(glob)
    rates_pack = {}
    for r in rows:
        rr = rates_by_area.get(r["area"])
        if rr and r["area"] not in rates_pack:
            rates_pack[r["area"]] = pack({m: [v, 1] for m, v in rr.items() if m >= "1996-01"})
    return {"today": today.isoformat(), "newest": max((s.get("d") or "" for s in speeches), default=None), "rows": rows, "hist": hist, "rates": rates_pack,
            "years": years(mon, glob), "test": test(mon, rates_by_area), "read": read_line(rows, glob),
            "recent": [{"d": s["d"], "b": s["b"], "a": s["a"], "t": s["t"], "s": s["s"], "u": s["u"]} for s in recent],
            "counts": {"speeches": len(speeches), "scored": len(scored), "banks": len(rows), "unplaced": sum(1 for s in speeches if not s.get("b"))},
            "words": {"hawkish": W.HAWK, "dovish": W.DOVE}, "rules": {"min_phrases": MIN_PHRASES, "ahead_months": AHEAD, "base_months": BASE, "split": SPLIT}}
