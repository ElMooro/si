"""Pure building blocks of the earnings-call half of the filing word trends: the same 22 words counted in the S&P 500's earnings-call
transcripts (FMP, his plan, personal use) quarter by quarter since 2022. Only counts are kept, never the words of a call. Calls are counted
apart from filings, so the filing line since 2001 does not jump when calls join. No network here."""
from __future__ import annotations

import re

FIRST_DAY = "2022-01-01"
COUNT_V = 2                # raise it when the way a call is counted changes: every call is then read again once
# words a call says more ways than a filing writes them: the short "AI" (capitals, a word of its own) beside the spelled-out words
CALL_EXTRA = {"ai": r"(?<![A-Za-z0-9.])A\.?I\.?(?![A-Za-z0-9])"}
PHRASE = re.compile(r'"([^"]+)"')


def phrases(query):
    """'"layoffs" OR "reduction in force"' -> ['layoffs', 'reduction in force']"""
    return [p.strip().lower() for p in PHRASE.findall(query or "") if p.strip()]


def pattern(query):
    ps = phrases(query)
    if not ps:
        return None
    return re.compile(r"(?<![a-z0-9])(?:" + "|".join(re.escape(p).replace(r"\ ", r"[\s\-]+") for p in ps) + r")(?![a-z0-9])", re.I)


def patterns(terms):
    """{id: compiled pattern} for calls: each term's phrases (any case) and, where CALL_EXTRA has one, its short form (case kept)"""
    out = {}
    for t in terms:
        p = pattern(t[2])
        extra = CALL_EXTRA.get(t[0])
        if extra:
            p = re.compile("(?:" + (p.pattern if p else "(?!x)x") + ")|(?-i:" + extra + ")", re.I) if p else re.compile(extra)
        out[t[0]] = p
    return out


def count(text, pats):
    """{id: times the word or phrase is said} for one call, only the ones said at least once"""
    t = text or ""
    out = {}
    for tid, p in pats.items():
        if p is None:
            continue
        n = len(p.findall(t))
        if n:
            out[tid] = n
    return out


def quarter(day):
    d = str(day or "")
    if len(d) < 7:
        return None
    return "%sQ%d" % (d[:4], (int(d[5:7]) - 1) // 3 + 1)


def quarters(a, b):
    out, y, q = [], int(a[:4]), int(a[5])
    while "%dQ%d" % (y, q) <= b:
        out.append("%dQ%d" % (y, q))
        q += 1
        if q > 4:
            y, q = y + 1, 1
    return out


def build(seen, members, terms, today):
    """seen: {symbol: {"YYYYQn" fiscal key: {"d": call day, "h": {id: times}}}}; members: S&P 500 symbols today; terms: fw_build.TERMS.
    Quarters are calendar quarters of the call day, from 2022 to the last whole quarter."""
    this = quarter(today.isoformat())
    qs = quarters("2022Q1", this)
    if qs and qs[-1] == this:
        qs = qs[:-1]
    mem = set(members)
    by_q = {q: [] for q in qs}
    for sym, calls in seen.items():
        if sym not in mem:
            continue
        for key, c in calls.items():
            q = quarter(c.get("d"))
            if q in by_q:
                by_q[q].append((sym, c.get("h") or {}))
    n = [len(by_q[q]) for q in qs]
    rows = {}
    for tid, name, query, group, kind in terms:
        series = []
        for q in qs:
            calls = by_q[q]
            series.append(round(100.0 * sum(1 for s, h in calls if h.get(tid)) / len(calls), 1) if len(calls) >= 50 else None)
        now = series[-1] if series else None
        yago = series[-5] if len(series) >= 5 else None
        last = by_q[qs[-1]] if qs else []
        top = sorted(((s, h[tid]) for s, h in last if h.get(tid)), key=lambda x: (-x[1], x[0]))[:10]
        rows[tid] = {"now": now, "yago": yago, "chg": round(now - yago, 1) if now is not None and yago is not None else None,
                     "series": series, "top": [[s, k] for s, k in top],
                     "times": sum(h.get(tid, 0) for s, h in last)}
    return {"quarters": qs, "n": n, "rows": rows, "through": qs[-1] if qs else None,
            "note": "Share of S&P 500 earnings calls in each calendar quarter that said the word or phrase at least once, from the calls' own transcripts; a quarter with fewer than 50 calls read is left blank."}
