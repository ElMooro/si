"""breadth - his breadth rows counted from every US stock's own closes since 1998: how many stand above their 5- to 200-day
averages, how many are at a 52-week high or low, how many rose or fell. The S&P 500 is counted with the members of each day (joined
and left dates), so companies that failed are in it. No free feed publishes these with history; the arithmetic is ours, on the
Sharadar day files the warehouse already holds, so a figure tracks the vendor's and is not it. The first run reads every day file
once; after that one or two a day."""
from __future__ import annotations

import datetime as D
import io
import json
from concurrent.futures import ThreadPoolExecutor

import numpy as np

import grid as G
import store as ST

PANEL = "watch-barometers/v1/panel.npz"
WINDOWS = {"FD": 5, "TW": 20, "FI": 50, "OH": 100, "OF": 150, "TH": 200}
EXCH = {"NYSE": "NY", "NASDAQ": "NQ", "NYSEMKT": "AM", "AMEX": "AM", "NYSEAMERICAN": "AM"}
SECTOR = {"Basic Materials": "SB", "Energy": "SE", "Financial Services": "SF", "Industrials": "SI", "Technology": "SK",
          "Communication Services": "SL", "Consumer Defensive": "SP", "Real Estate": "SS", "Utilities": "SU", "Healthcare": "SV", "Consumer Cyclical": "SY"}
LETTER = {"NY": "N", "NQ": "Q", "AM": "A"}
YEAR, KEEP = 252, 262
NAMES = {"S5": "S&P 500 members (of each day)", "MM": "US stocks", "NC": "Nasdaq-listed stocks"}


def rolling(C, n, up=True):
    """The highest (or lowest) of the last n closes, by blocks, so a year of days costs no more than a week."""
    A = np.where(np.isfinite(C), C if up else -C, -np.inf)
    T = A.shape[1]
    pad = (-T) % n
    B = np.concatenate([A, np.full((A.shape[0], pad), -np.inf, A.dtype)], 1).reshape(A.shape[0], -1, n)
    left = np.maximum.accumulate(B, 2).reshape(A.shape[0], -1)[:, :T]
    right = np.maximum.accumulate(B[:, :, ::-1], 2)[:, :, ::-1].reshape(A.shape[0], -1)[:, :T]
    out = left.copy()
    out[:, n - 1:] = np.maximum(left[:, n - 1:], right[:, :T - n + 1])
    return out if up else -out


def count(C, exch, member, sector, first=0):
    """C closes [ticker, day]; exch NY/NQ/AM/''; member bool [ticker, day]; sector code. {id: values from column `first` on}."""
    n, T = C.shape
    ok = np.isfinite(C)
    big = ok & (C >= 1)
    ex = {e: (exch == e)[:, None] & ok for e in ("NY", "NQ", "AM")}
    groups = {"S5": member & ok, "MM": (exch != "")[:, None] & big, "NC": ex["NQ"] & big}
    for s in set(SECTOR.values()):
        groups[s] = groups["S5"] & (sector == s)[:, None]
    cs = np.cumsum(np.where(ok, C, 0), 1, dtype=np.float64)
    cn = np.cumsum(ok, 1, dtype=np.int32)
    out = {}
    for suf, w in WINDOWS.items():
        if T < w:
            continue
        s, k = cs.copy(), cn.copy()
        s[:, w:] -= cs[:, :-w]
        k[:, w:] -= cn[:, :-w]
        full = ok & (k >= w - w // 40)                       # a day or two missing in 200 does not drop a stock
        full[:, :w - 1] = False
        with np.errstate(all="ignore"):
            above = full & (C > s / k)
        for g, m in groups.items():
            a, b = (above & m).sum(0), (full & m).sum(0)
            with np.errstate(all="ignore"):
                out["INDEX:" + g + suf] = np.where(b >= (10 if len(g) == 2 and g[0] == "S" and g != "S5" else 100), 100 * a / b, np.nan)[first:]
        del s, k, full, above
    prev = np.full_like(C, np.nan)
    prev[:, 1:] = C[:, :-1]
    both = ok & np.isfinite(prev)
    seen = cn.copy()
    seen[:, YEAR:] -= cn[:, :-YEAR]
    old = seen >= YEAR - 12
    hi, lo = old & ok & (C >= rolling(C, YEAR)), old & ok & (C <= rolling(C, YEAR, False))
    up, dn = both & (C > prev), both & (C < prev)
    ex["US"] = ex["NY"] | ex["NQ"] | ex["AM"]
    for g, m in ex.items():
        H, L, A, F, N = ((x & m).sum(0).astype(float)[first:] for x in (hi, lo, up, dn, old & ok))
        H, L = (np.where(N >= 100, x, np.nan) for x in (H, L))
        A, F = (np.where(A + F >= 50, x, np.nan) for x in (A, F))
        for k, v in (("YRHI", H), ("YRLO", L), ("ADVN", A), ("DECL", F), ("ADVDEC", A - F)):
            out["USI:%s.%s" % (k, g)] = v
        x = LETTER.get(g)
        if x:
            with np.errstate(all="ignore"):
                out.update({"INDEX:HIG" + x: H, "INDEX:LOW" + x: L, "INDEX:ADV" + x: A, "INDEX:DEC" + x: F, "INDEX:ADD" + x: A - F,
                            "INDEX:ADR" + x: np.where(F > 0, A / F, np.nan)})
        else:
            out["INDEX:HLUS"] = H - L
    return out


def label(i):
    p, k = i.split(":")
    if p == "INDEX" and k[2:] in WINDOWS:
        who = NAMES.get(k[:2]) or "S&P 500 members in " + next(a for a, b in SECTOR.items() if b == k[:2]).lower()
        return "Share of %s above their %d-day average (JustHodl count since 1998)" % (who, WINDOWS[k[2:]]), "Percent"
    return "JustHodl count since 1998 over US-listed stocks: " + k, None


def members(days, tickers):
    """S&P 500 membership of every day, from the dated list of joins and exits."""
    doc = ST.get("sharadar-bank/sp500.json") or {}
    ix = {t: i for i, t in enumerate(tickers)}
    M = np.zeros((len(tickers), len(days)), bool)
    now = set(doc.get("current") or [])
    ch = sorted((x[0][:10], x[1], x[2]) for x in doc.get("changes") or [])
    for j in range(len(days) - 1, -1, -1):
        d = G.iso(days[j])
        while ch and ch[-1][0] > d:
            _, a, t = ch.pop()
            (now.discard if a == "added" else now.add)(t)
        at = [ix[t] for t in now if t in ix]
        M[at, j] = True
    return M


def update(b, today, full=False, ids=()):
    """Adds the days since the last run to the bank's breadth rows. The first run (and a full one) counts everything since 1998."""
    full = full or b.m.get("INDEX:S5TH", {}).get("p") != "jh-breadth"
    raw = None if full else ST.private(PANEL)
    if raw:
        z = np.load(io.BytesIO(raw), allow_pickle=False)
        days, tick, C = list(z["days"]), [str(t) for t in z["tick"]], z["C"]
    else:
        days, tick, C = [], [], np.zeros((0, 0), np.float32)
    last = days[-1] if days else 0
    y = D.date.fromisoformat(G.iso(today)).year
    files = sorted((G.dn(k.split("/")[-1][:10]), k) for q in range(int(G.iso(last)[:4]) if last else 1997, y + 1)
                   for k in ST.names("sharadar-bank/sep/d/%d/" % q, ST.BUCKET))
    files = [f for f in files if f[0] > last]
    if not files:
        return {"files": 0}

    def rd(f):
        j = json.loads(ST.raw(f[1]))
        q = [(t, v[3]) for t, v in j.items() if v[3] and v[3] > 0]
        return f[0], np.array([t for t, _ in q]), np.array([v for _, v in q], np.float32)       # arrays: a whole read as dicts fills the machine
    with ThreadPoolExecutor(24) as ex:
        new = [x for x in ex.map(rd, files) if len(x[1]) > 2000]
    if not new:
        return {"files": len(files), "days": 0}
    allt = sorted(set(tick).union(np.unique(np.concatenate([t for _, t, _ in new])).tolist()))
    ix = {t: i for i, t in enumerate(allt)}
    P = np.full((len(allt), len(days) + len(new)), np.nan, np.float32)
    if days:
        cut = np.ones(len(tick), np.float32)
        a = ST.get("sharadar-bank/actions.json.gz") or {}
        c = {n: i for i, n in enumerate(a.get("columns") or [])}
        at = {t: i for i, t in enumerate(tick)}
        for r in a.get("rows") or []:
            if r[c["action"]] == "split" and r[c["value"]] and r[c["ticker"]] in at and last < G.dn(r[c["date"]][:10]) <= new[-1][0]:
                cut[at[r[c["ticker"]]]] *= float(r[c["value"]])
        P[[ix[t] for t in tick], :len(days)] = C / cut[:, None]
    for j, (_, t, v) in enumerate(new):
        P[[ix[x] for x in t.tolist()], len(days) + j] = v
    first, read = len(days), len(new)
    days = [int(x) for x in days] + [d for d, _, _ in new]
    del new
    doc = ST.get("sharadar-bank/tickers.json.gz") or {}
    c = {n: i for i, n in enumerate(doc.get("columns") or [])}
    info = {r[c["ticker"]]: (EXCH.get(str(r[c["exchange"]] or "").upper().replace(" ", ""), ""), SECTOR.get(r[c["sector"]], "")) for r in doc.get("rows") or []
            if r[c["table"]] == "SEP"}
    exch = np.array([info.get(t, ("", ""))[0] for t in allt])
    sect = np.array([info.get(t, ("", ""))[1] for t in allt])
    got = {}
    span = 1500                                              # days counted at a time, each with a year of lead-in
    for s in range(first, len(days), span):
        a0, a1 = max(0, s - KEEP), min(len(days), s + span)
        for k, v in count(P[:, a0:a1], exch, members(days[a0:a1], allt), sect, s - a0).items():
            got.setdefault(k, []).append(v)
    import feeds
    import sizes
    log = sizes.update(b, ids, today, P, days, allt, doc, full)
    for k, v in got.items():
        v = np.concatenate(v)
        d, w = feeds.weekly(days[first:], v)
        if not len(d):
            continue
        if k in b.h and b.m.get(k, {}).get("p") == "jh-breadth" and not full and first:
            d0, w0 = b.h[k]
            keep = (d0 + 5) // 7 < (d[0] + 5) // 7
            d, w = np.concatenate([d0[keep], d]), np.concatenate([w0[keep], w])
        elif len(d) < 60:
            continue
        b.h[k] = (d.astype(np.int32), w)
        n, u = label(k)
        b.m[k] = {"name": n, "unit": u, "p": "jh-breadth", "via": "breadth", "mode": None, "sp": 7.0, "tried": today}
    keep = np.isfinite(P[:, -KEEP:]).any(1)
    f = io.BytesIO()
    np.savez_compressed(f, days=np.array(days[-KEEP:], np.int32), tick=np.array([t for t, k in zip(allt, keep) if k]), C=P[keep][:, -KEEP:])
    ST.put(PANEL, f.getvalue(), ST.PRIVATE)
    return {"files": len(files), "days": read, "stocks": len(allt), "ids": len(got), "sizes": log, "to": G.iso(days[-1])}
