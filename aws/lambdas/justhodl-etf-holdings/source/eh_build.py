"""Pure arithmetic of justhodl-etf-holdings: what a fund holds, by sector, how concentrated, what it added and cut, and
how much it shares with other funds. No input or output here: lambda_function.py reads and writes.

A fund's line is [ticker, name, weight %, shares, value, what the line is, 1 if the US security its ticker names, key],
as justhodl-etf-universe keeps it (data/warm/etf-universe/holdings/<FUND>.json.gz). The key is what two publications of
the same fund are compared by (the ticker, or the name where a line has none).

What a fund "did" between two publications is told apart from what its own creations and redemptions did: when money
comes in, an index fund buys more of every line in the same proportion. The common scale k is the median of shares now
over shares before across the lines held both times; a line's decision is shares now less k times shares before. A
line whose shares moved by a plain split ratio while its weight stayed is a split, not a trade.
"""
from collections import Counter
from datetime import date, timedelta
import math

VERSION = "1.0.2"
KEEP_RECENT_DAYS = 10          # every publication of the last 10 days is kept
KEEP_MONTHS = 40               # and the last publication of each month for 40 months before that
SNAP_TICKERS = 5000            # lines with a ticker kept in a snapshot
SNAP_NAMED = 300               # lines without a ticker kept (a bond fund's largest)
NOISE = 0.005
SAME_LINES = 0.4        # two files must share at least this share of the larger one's lines to be compared
SCALE = (0.25, 4.0)     # the flow scale between two files outside this means the units changed, not the money
ODD = (0.02, 50.0)      # a line kept that moved beyond this against the fund's own scale is a misread line, left out                  # a decision smaller than half a percent of the line is not a decision
WINDOWS = (("last", 0), ("m1", 28), ("m3", 85), ("y1", 360))   # the previous publication, then about a month, a quarter, a year before
TOP_CHANGES = 120
SPLITS = (2.0, 3.0, 4.0, 5.0, 10.0, 20.0, 1 / 2, 1 / 3, 1 / 4, 1 / 5, 1 / 10, 1 / 20, 1.5, 2 / 3)
SP500 = ("SPY", "IVV", "VOO", "SPYM", "SPLG")          # the S&P 500 funds, first in every list (Khalid, 2026-12-11)
BENCH = "SPY"


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def lines_of(doc):
    """[(key, ticker, name, w, q, mv, cls, us)] from a kept lines document; rows without a key are left out."""
    out = []
    for r in (doc or {}).get("rows") or []:
        r = list(r) + [None] * (8 - len(r))
        key = r[7] or r[0] or r[1]
        if not key:
            continue
        out.append((str(key), r[0], r[1], num(r[2]), num(r[3]), num(r[4]), r[5], bool(r[6])))
    return out


def sector_of(line, secmap):
    """What a line is for the sector mix: a US stock's sector from the profile file, else what the line is."""
    _k, t, _n, _w, _q, _mv, cls, us = line
    if us and t and cls in ("US stocks", None):
        s = secmap.get(t)
        if s:
            return s
        return "US stocks, sector not told"
    if cls == "Other funds" and us and t and secmap.get(t):
        return "Other funds"
    return cls or "Not told"


def mix(lines, secmap):
    """[(sector or class, share %)], largest first, over the lines' positive weights."""
    tot = Counter()
    for ln in lines:
        w = ln[3]
        if w and w > 0:
            tot[sector_of(ln, secmap)] += w
    whole = sum(tot.values())
    if whole <= 0:
        return []
    return [(k, round(100.0 * v / whole, 2)) for k, v in sorted(tot.items(), key=lambda kv: -kv[1]) if 100.0 * v / whole >= 0.01]


def concentration(lines):
    """(share of the ten largest lines %, effective number of lines) over positive weights."""
    ws = sorted((ln[3] for ln in lines if ln[3] and ln[3] > 0), reverse=True)
    whole = sum(ws)
    if whole <= 0:
        return None, None
    top10 = 100.0 * sum(ws[:10]) / whole
    eff = whole * whole / sum(w * w for w in ws)
    return round(top10, 2), round(eff, 1)


def snapshot(lines):
    """{key: [shares, weight %, value, 1 if a US security]} of a publication: every line with a ticker (up to SNAP_TICKERS) and the largest
    named lines; a key that appears twice (a bond fund's many lines under one name) cannot be compared and is left out."""
    seen = Counter(ln[0] for ln in lines)
    out = {}
    named = 0
    for ln in sorted(lines, key=lambda x: -(x[3] or 0.0)):
        k, t = ln[0], ln[1]
        if seen[k] > 1 or ln[4] is None:
            continue
        if t:
            if len(out) - named >= SNAP_TICKERS:
                continue
        else:
            if named >= SNAP_NAMED:
                continue
            named += 1
        q, w, mv = ln[4], ln[3], ln[5]
        out[k] = [round(q, 3) if abs(q) < 1e6 else round(q), None if w is None else round(w, 4), None if mv is None else round(mv), 1 if ln[7] and ln[1] else 0]
    return out


def keep(snaps, as_of, snap):
    """The fund's kept publications after adding one: every publication of the last KEEP_RECENT_DAYS days and the last
    of each month for KEEP_MONTHS months before; a publication of the same day replaces the one kept."""
    by = {s["as_of"]: s for s in snaps if s.get("as_of")}
    if as_of:
        by[as_of] = {"as_of": as_of, "q": snap}
    days = sorted(by)
    if not days:
        return []
    newest = date.fromisoformat(days[-1][:10])
    recent_from = (newest - timedelta(days=KEEP_RECENT_DAYS)).isoformat()
    month_last = {}
    for d in days:
        if d < recent_from:
            month_last[d[:7]] = d
    months = sorted(month_last)[-KEEP_MONTHS:]
    kept = sorted(set(d for d in days if d >= recent_from) | {month_last[m] for m in months})
    return [by[d] for d in kept]


def then_of(snaps, as_of, back_days):
    """The kept publication to compare against: the one before as_of (back_days 0), or the newest at least back_days
    before as_of (and not more than twice that), or None."""
    if not as_of:
        return None
    before = [s for s in snaps if s.get("as_of") and s["as_of"] < as_of]
    if not before:
        return None
    if back_days <= 0:
        return max(before, key=lambda s: s["as_of"])
    now = date.fromisoformat(as_of[:10])
    lo, hi = (now - timedelta(days=int(back_days * 2.2))).isoformat(), (now - timedelta(days=back_days)).isoformat()
    cands = [s for s in before if lo <= s["as_of"][:10] <= hi]
    return max(cands, key=lambda s: s["as_of"]) if cands else None


def _median(xs):
    xs = sorted(xs)
    n = len(xs)
    if not n:
        return None
    return xs[n // 2] if n % 2 else 0.5 * (xs[n // 2 - 1] + xs[n // 2])


def _split(ratio, k, w0, w1):
    """A plain split: shares moved by a split ratio against the fund's own scale while the line's weight held."""
    if not ratio or not k or w0 is None or w1 is None or w0 <= 0:
        return False
    r = ratio / k
    return any(abs(r / s - 1.0) < 0.04 for s in SPLITS) and abs(w1 / w0 - 1.0) < 0.25


def diff(now, then, names=None):
    """What moved between two publications ({key: [shares, weight, value]}), flow-adjusted. Returns None when there is
    nothing to compare, else {scale, lines: [key, name, shares now, shares before, shares change, decision (shares),
    decision $, weight now, weight before, kind, 1 if a US security], counts, bought / sold $}; kinds: new, added, cut,
    closed. A publication kept before the US mark was kept counts its lines as the newer one marks them."""
    if not now or not then:
        return None
    names = names or {}
    ratios = [now[k][0] / then[k][0] for k in now if k in then and now[k][0] and then[k][0] and now[k][0] > 0 and then[k][0] > 0]
    big = max(sum(1 for v in now.values() if v[0] and v[0] > 0), sum(1 for v in then.values() if v and v[0] and v[0] > 0))
    if big >= 10 and len(ratios) < SAME_LINES * big:
        return None                           # two files that share too few lines are not the same kind of file
    k = _median(ratios) if len(ratios) >= 5 else 1.0
    if not k or k <= 0:
        k = 1.0
    if not SCALE[0] <= k <= SCALE[1]:
        return None                           # no fund's money moves that much between two files: units changed
    out, splits, odd = [], 0, 0
    for key, v1 in now.items():
        q1, w1, mv1 = v1[:3]
        us = v1[3] if len(v1) > 3 else 0
        q0, w0, mv0 = (list(then.get(key) or []) + [None, None, None])[:3]
        px = (mv1 / q1) if mv1 and q1 else ((mv0 / q0) if mv0 and q0 else None)
        if q0 is None or q0 <= 0:
            if not q1 or q1 <= 0:
                continue
            dec = q1
            kind = "new"
        else:
            if q1 is None:
                continue
            if _split(q1 / q0 if q0 else None, k, w0, w1):
                splits += 1
                continue
            if q1 > 0 and not ODD[0] <= q1 / (k * q0) <= ODD[1]:
                odd += 1                      # a line kept at a sliver of, or many times, its size is a misread file line
                continue
            dec = q1 - k * q0
            if abs(dec) <= NOISE * k * q0:
                continue
            kind = "added" if dec > 0 else "cut"
        out.append([key, names.get(key), q1, q0, (q1 or 0.0) - (q0 or 0.0), dec, dec * px if px else None, w1, w0, kind, us])
    for key, v0 in then.items():
        q0, w0, mv0 = (list(v0) + [None, None, None])[:3]
        if key in now or not q0 or q0 <= 0:
            continue
        px = (mv0 / q0) if mv0 else None
        dec = -k * q0
        out.append([key, names.get(key), 0.0, q0, -q0, dec, dec * px if px else None, 0.0, w0, "closed", v0[3] if len(v0) > 3 else 0])
    out.sort(key=lambda x: -abs(x[6] if x[6] is not None else 0.0))
    kinds = Counter(x[9] for x in out)
    return {"scale": round(k, 6), "n": len(out), "kinds": dict(kinds), "splits": splits, "odd": odd,
            "bought_usd": round(sum(x[6] for x in out if x[6] and x[6] > 0)), "sold_usd": round(sum(x[6] for x in out if x[6] and x[6] < 0)),
            "lines": out}


def tilt(fund_mix, bench_mix):
    """[(sector, fund %, S&P 500 %, difference)], the largest difference first."""
    f, b = dict(fund_mix or []), dict(bench_mix or [])
    rows = [(s, f.get(s, 0.0), b.get(s, 0.0), round(f.get(s, 0.0) - b.get(s, 0.0), 2)) for s in set(f) | set(b)]
    return sorted(rows, key=lambda r: -abs(r[3]))


def overlap(weights, inverse, n_peers):
    """Weighted overlap of one fund with each peer: sum over shared lines of the smaller weight (both in % of their own
    fund). weights {ticker: w %}; inverse {ticker: [(peer index, w %)]}. Returns (overlap list, shared-line counts)."""
    acc = [0.0] * n_peers
    cnt = [0] * n_peers
    for t, wa in weights.items():
        for j, wb in inverse.get(t, ()):
            acc[j] += wa if wa < wb else wb
            cnt[j] += 1
    return acc, cnt


def fund_order(rows, key="aum"):
    """The S&P 500 funds first in their fixed order, then the rest by key, largest first."""
    first = {t: i for i, t in enumerate(SP500)}
    return sorted(rows, key=lambda r: (0, first[r["t"]]) if r.get("t") in first else (1, -(r.get(key) or 0.0)))
