"""ue_build - pure: one US session, whole market, in the envelope the warehouse's daily files have.

The warehouse's whole-market daily files (data/warm/polygon-full/grouped/<year>/<date>.json.gz) are Massive's own
answers: {"results": [{"T", "v", "vw", "o", "c", "h", "l", "t", "n"}, ...], "resultsCount", ...}, one row a ticker,
t = the session's 16:00 New York close in milliseconds.  This module builds the same envelope for a session from
  - FMP's whole-market end-of-day file (/stable/eod-bulk?date=: symbol, date, open, low, high, close, adjClose, volume
    for every listing in the world), and
  - a list of the tickers listed in the United States, in the warehouse's spelling: Nasdaq Trader's symbol directory
    (nasdaqtraded.txt), or the tickers of the sessions the warehouse already holds.
FMP's file has no volume-weighted price and no count of trades: the rows carry neither (readers treat both as
optional), and the envelope says so.  Nothing is estimated, and a row that does not hold together is left out.
"""
from datetime import datetime
import csv
import hashlib
import io
import json
import re
from zoneinfo import ZoneInfo

SCHEMA = "us-eod.v1"
VERSION = "1.0.1"
NY = ZoneInfo("America/New_York")
MIN_ROWS = 8000             # a US session has about 12,000 names; fewer than this is not a session
MIN_SHARE = 0.85            # of the names the session before had
_PREF = re.compile(r"^([A-Z]+)p([A-Z]*)$")


def norm(sym):
    """One spelling across vendors for a class share or a preferred: BRK.B = BRK-B = BRK/B, HPEpC = HPE-PC."""
    s = str(sym or "").strip()
    m = _PREF.match(s)
    if m:
        return m.group(1) + "-P" + m.group(2)
    return re.sub(r"[./ ]", "-", s.upper())


def close_stamp(date_iso):
    """The session's 16:00 New York close, in milliseconds: the stamp the warehouse's daily rows carry."""
    y, m, d = (int(x) for x in date_iso.split("-"))
    return int(datetime(y, m, d, 16, 0, tzinfo=NY).timestamp() * 1000)


def universe_from_directory(text):
    """Nasdaq Trader's nasdaqtraded.txt -> {norm: ticker in the warehouse's spelling}, test issues left out.

    The consolidated tape's symbol (CQS Symbol: BRK.B, HPEpC) is the warehouse's spelling; a Nasdaq-listed name
    has none and goes by its own symbol."""
    out, etf = {}, set()
    lines = [x for x in (text or "").splitlines() if x.strip()]
    if not lines or "|" not in lines[0]:
        return out, etf
    head = [h.strip() for h in lines[0].split("|")]
    need = ("Symbol", "Test Issue")
    if any(n not in head for n in need):
        return out, etf
    ix = {h: i for i, h in enumerate(head)}
    for line in lines[1:]:
        cells = line.split("|")
        if len(cells) < len(head) or line.startswith("File Creation Time"):
            continue
        if cells[ix["Test Issue"]].strip().upper() == "Y":
            continue
        t = (cells[ix["CQS Symbol"]].strip() if "CQS Symbol" in ix else "") or cells[ix["Symbol"]].strip()
        if not t or " " in t:
            continue
        out[norm(t)] = t
        if "ETF" in ix and cells[ix["ETF"]].strip().upper() == "Y":
            etf.add(t)
    return out, etf


def universe_from_sessions(docs):
    """The tickers of sessions the warehouse already holds -> {norm: ticker}; a later session's spelling wins."""
    out = {}
    for doc in docs:
        for r in (doc or {}).get("results") or []:
            t = r.get("T")
            if t:
                out[norm(t)] = str(t)
    return out


def _num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def holds_together(o, h, l, c, v):
    """A day's row: every price above zero, the high the highest and the low the lowest, volume not negative."""
    if None in (o, h, l, c) or min(o, h, l, c) <= 0 or v is None or v < 0:
        return False
    eps = 1e-6 * max(h, 1.0)
    return h + eps >= max(o, c, l) and l - eps <= min(o, c, h)


def parse_bulk(text, date_iso):
    """FMP's file -> ({norm(symbol): (o, h, l, c, v)} for rows dated date_iso that hold together, counts)."""
    rows, counts = {}, {"lines": 0, "dated": 0, "other_dates": 0, "broken": 0}
    rd = csv.DictReader(io.StringIO(text or ""))
    cols = rd.fieldnames or []
    if any(c not in cols for c in ("symbol", "date", "open", "high", "low", "close", "volume")):
        counts["columns"] = cols
        return rows, counts
    for x in rd:
        counts["lines"] += 1
        if (x.get("date") or "")[:10] != date_iso:
            counts["other_dates"] += 1
            continue
        counts["dated"] += 1
        o, h, l, c, v = _num(x.get("open")), _num(x.get("high")), _num(x.get("low")), _num(x.get("close")), _num(x.get("volume"))
        if not holds_together(o, h, l, c, v):
            counts["broken"] += 1
            continue
        rows[norm(x.get("symbol"))] = (o, h, l, c, v)
    return rows, counts


def session(rows, universe, date_iso, pulled_at, universe_source, by_name=None):
    """-> the session in the warehouse's envelope.  rows / by_name: {norm: (o, h, l, c, v)}; by_name are the names
    asked one by one because the whole-market file lacked them."""
    stamp, results, named = close_stamp(date_iso), [], 0
    for key in sorted(universe, key=lambda k: universe[k]):
        row = rows.get(key)
        if row is None and by_name and key in by_name:
            row, named = by_name[key], named + 1
        if row is None:
            continue
        o, h, l, c, v = row
        results.append({"T": universe[key], "v": v, "o": o, "c": c, "h": h, "l": l, "t": stamp})
    body = json.dumps(results, sort_keys=True, separators=(",", ":"))
    return {
        "adjusted": True, "queryCount": len(results), "resultsCount": len(results), "count": len(results), "status": "OK",
        "results": results,
        "stand_in": {
            "schema": SCHEMA, "version": VERSION, "session": date_iso, "pulled_at": pulled_at,
            "source": "FMP /stable/eod-bulk, the whole-market end-of-day file",
            "universe": universe_source, "universe_names": len(universe), "names": len(results), "asked_by_name": named,
            "not_carried": ["vw", "n"],
            "note": "This session is not Massive's own answer. Prices and volume are FMP's for the tickers listed in the United States; the volume-weighted price and the count of trades are not in FMP's file and are not estimated.",
            "content_sha256": hashlib.sha256(body.encode()).hexdigest(),
        },
    }


def copy_share(doc, prior):
    """The share of names whose whole row equals the session before: a file that repeats yesterday is not a session."""
    old = {r.get("T"): r for r in (prior or {}).get("results") or []}
    both = [r for r in doc.get("results") or [] if r["T"] in old]
    if not both:
        return 0.0
    same = sum(1 for r in both if all(r[k] == old[r["T"]].get(k) for k in ("o", "h", "l", "c")) and abs(r["v"] - (old[r["T"]].get("v") or 0)) < 1)
    return same / len(both)


def check(doc, prior_count=None, prior=None):
    """Reasons this session must not be written; empty when it may."""
    why, res = [], doc.get("results") or []
    if res and sum(1 for r in res if r["v"] > 0) < 0.6 * len(res):
        why.append("fewer than six names in ten traded: not a session")
    if prior is not None and copy_share(doc, prior) > 0.5:
        why.append("more than half the names repeat the session before, figure for figure: not a new session")
    if len(res) < MIN_ROWS:
        why.append("%d names, fewer than the %d a US session has at the least" % (len(res), MIN_ROWS))
    if prior_count and len(res) < MIN_SHARE * prior_count:
        why.append("%d names against %d the session before (under %.0f%%)" % (len(res), prior_count, 100 * MIN_SHARE))
    if len({r["T"] for r in res}) != len(res):
        why.append("a ticker twice")
    if any(not holds_together(r["o"], r["h"], r["l"], r["c"], r["v"]) for r in res):
        why.append("a row that does not hold together")
    if len({r["t"] for r in res}) > 1:
        why.append("more than one stamp")
    return why


def compare(doc, other):
    """This session against the warehouse's other file of the same day (Massive's own): how alike they are."""
    mine = {r["T"]: r for r in doc.get("results") or []}
    theirs = {r.get("T"): r for r in (other or {}).get("results") or [] if r.get("T") and isinstance(r.get("c"), (int, float)) and r["c"] > 0}
    both = [t for t in theirs if t in mine]
    if not theirs or not both:
        return {"theirs": len(theirs), "mine": len(mine), "both": len(both)}
    dollars = sum(r["c"] * (r.get("v") or 0) for r in theirs.values()) or 1.0
    dc = [abs(mine[t]["c"] / theirs[t]["c"] - 1) for t in both]
    whole = sum(1 for t in both if all(abs(mine[t][k] / (theirs[t].get(k) or 1e-12) - 1) < 0.002 for k in ("o", "h", "l", "c")))
    vr = sorted(mine[t]["v"] / theirs[t]["v"] for t in both if (theirs[t].get("v") or 0) > 0 and mine[t]["v"] > 0)
    missing = sorted(((theirs[t]["c"] * (theirs[t].get("v") or 0)), t) for t in theirs if t not in mine)
    stamps = {r.get("t") for r in theirs.values()}
    return {
        "theirs": len(theirs), "mine": len(mine), "both": len(both),
        "names_pct": round(100.0 * len(both) / len(theirs), 2),
        "dollars_pct": round(100.0 * sum(theirs[t]["c"] * (theirs[t].get("v") or 0) for t in both) / dollars, 3),
        "close_within_0_1_pct": round(100.0 * sum(1 for x in dc if x < 1e-3) / len(dc), 2),
        "close_within_1_pct": round(100.0 * sum(1 for x in dc if x < 1e-2) / len(dc), 2),
        "ohlc_within_0_2_pct": round(100.0 * whole / len(both), 2),
        "volume_ratio_median": round(vr[len(vr) // 2], 4) if vr else None,
        "same_stamp": stamps == {(doc.get("results") or [{}])[0].get("t")},
        "missing": len(missing), "missing_most_traded": [t for _d, t in missing[-12:]][::-1],
        "only_mine": len([t for t in mine if t not in theirs]),
    }
