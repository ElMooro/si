"""The Season documents from the banked month returns.  Pure: no network, no clock."""
from __future__ import annotations

import re

import sn_core as C

RULE = (0.0, 1.3)              # held up: 1.3 or more in each half of its years (about 1 in 10 by luck, each); set on 2008-2016, checked on 2017 on (scripts/season/)
SHARDS = 48
SP = "S&P 500"
GEARED = re.compile(r"\b(-?\d(\.\d+)?x|ultrapro|ultrashort|inverse|leveraged|bull|bear|double (?:long|short)|triple (?:long|short))\b|\bultra\b(?![\s-]*short)|\bproshares\b[\s-]*short\b(?![\s-]*term)|\bvix\b|\bshort (bitcoin|ether|qqq|s&p|dow|russell)", re.I)
SKIP_CLS = ("leveraged", "volatility", "cash")
MIN_CAP, MIN_ADV = 1e9, 5e6
# the calendar at the top of the page: the S&P 500, then what each kind of asset does (funds with their own records)
CALENDAR = (("QQQ", "Nasdaq 100", "Stocks"), ("DIA", "Dow Jones Industrials", "Stocks"), ("IWM", "Small companies", "Stocks"),
            ("XLK", "Technology", "Sectors"), ("XLF", "Financials", "Sectors"), ("XLY", "Consumer discretionary", "Sectors"), ("XLV", "Health care", "Sectors"),
            ("XLI", "Industrials", "Sectors"), ("XLP", "Consumer staples", "Sectors"), ("XLE", "Energy", "Sectors"), ("XLU", "Utilities", "Sectors"),
            ("XLB", "Materials", "Sectors"), ("SMH", "Chip makers", "Sectors"), ("XHB", "Home builders", "Sectors"), ("XRT", "Retailers", "Sectors"), ("IYT", "Transport", "Sectors"),
            ("EFA", "Developed markets outside the US", "World"), ("EEM", "Emerging markets", "World"), ("FXI", "China", "World"), ("EWJ", "Japan", "World"),
            ("TLT", "Treasuries 20+ years", "Bonds"), ("LQD", "Investment-grade company bonds", "Bonds"), ("HYG", "High-yield company bonds", "Bonds"),
            ("GLD", "Gold", "Commodities"), ("SLV", "Silver", "Commodities"), ("USO", "Crude oil", "Commodities"), ("UNG", "Natural gas", "Commodities"),
            ("DBC", "Commodity basket", "Commodities"), ("VNQ", "US real estate", "Real estate"), ("UUP", "US dollar", "Currencies"))
ROW = ("t", "name", "kind", "cls", "sector", "cap", "adv", "sp") + C.CELL + ("now",)


def shard(t):
    h = 0
    for ch in t:
        h = (h * 31 + ord(ch)) % 1000003
    return h % SHARDS


def universe(wide):
    """{ticker: its facts} from the strength desk's whole-market table: companies worth $1B and more, plain funds trading $5M a day and more"""
    out = {}
    for row in wide["rows"]:
        x = dict(zip(wide["cols"], row))
        stock = x["kind"] == "stock"
        if stock and (x.get("mcap") or 0) < MIN_CAP:
            continue
        if not stock and ((x.get("adv") or 0) < MIN_ADV or x.get("cls") in SKIP_CLS or GEARED.search(x.get("name") or "")):
            continue
        out[x["t"]] = {"name": x.get("name") or x["t"], "kind": "stock" if stock else "etf", "cls": x.get("cls"), "sector": x.get("sector"), "industry": x.get("industry"),
                       "cap": x.get("mcap"), "adv": x.get("adv"), "sp": 1 if x.get("sp") else 0}
    for t, name, _ in CALENDAR:
        out.setdefault(t, {"name": name, "kind": "etf", "cls": None, "sector": None, "industry": None, "cap": None, "adv": None, "sp": 0})
    return out


def sessions_left(d):
    """trading days from d (one itself) to the end of its month"""
    import flow_calendar as CAL
    from datetime import timedelta
    return sum(1 for i in range(31) if (d + timedelta(days=i)).month == d.month and CAL.is_open(d + timedelta(days=i)))


def unbroken(rows, gap=45):
    """a long hole means the ticker belonged to someone else before: keep what came after it"""
    from datetime import date
    start = 0
    for i in range(1, len(rows)):
        a, b = rows[i - 1][0], rows[i][0]
        if a[:7] != b[:7] and (date.fromisoformat(b) - date.fromisoformat(a)).days > gap:
            start = i
    return rows[start:]


def bank_row(rows, first_month, last_month, one_owner=True):
    """what is kept of one name's whole history: month returns to the last finished month, and its average year"""
    rows = unbroken(rows) if one_owner else rows
    r = {k: v for k, v in C.month_returns(rows, first_month).items() if k <= last_month}
    w = C.weekly(rows)
    done = [y for y in sorted(w) if int(rows[0][0][:4]) < y and first_month <= y * 12 and y * 12 + 11 <= last_month]      # whole years only
    ks = sorted(r)
    return {"k0": ks[0] if ks else None, "r": [None if r.get(k) is None else round(r[k], 3) for k in range(ks[0], ks[-1] + 1)] if ks else [],
            "path": C.path(w, done), "path10": C.path(w, done[-10:]) if len(done) > 12 else None, "years": len(done), "from": rows[0][0] if rows else None}


def returns(b):
    return {b["k0"] + i: v for i, v in enumerate(b["r"]) if v is not None} if b and b.get("r") else {}


def mended(row, fix):
    """a history whose payouts were counted twice, with the months worked out again (scripts/season/mend.py); newer months stay as read"""
    if not row or not row.get("r") or not fix or not fix.get("r"):
        return row
    r = {**returns(row), **returns(fix)}
    a, b = min(r), max(r)
    return dict(row, k0=a, r=[r.get(k) for k in range(a, b + 1)], path=fix["path"], path10=fix["path10"], years=fix["years"], **{"from": fix["from"]})


def running(rows, month):
    """{ now: percent so far in the running month, year: this year's path by week } from this year's closes (last year's last close first)"""
    if not rows:
        return {"now": None, "year": None, "day": None}
    before = [v for d, v in rows if C.ym(d) == month - 1]
    inside = [v for d, v in rows if C.ym(d) == month]
    y = int(rows[-1][0][:4])
    w = C.weekly(rows).get(y)
    out = None
    if w:
        full = C.path({y: w}, [y])
        out = full[:C.week_of(rows[-1][0], C.doy(rows[-1][0])) + 1]
    return {"now": C.rd(100 * (inside[-1] / before[-1] - 1)) if before and inside else None, "year": out, "day": rows[-1][0]}


def month_rows(m, facts, cell, live, month_now):
    """every judged name's row for one calendar month; `now` only for the running month"""
    out = []
    for t, f in facts.items():
        c = cell.get(t)
        if not c or not c[m] or c[m][0] < C.MIN_YEARS:
            continue
        out.append([t, f["name"], f["kind"], f["cls"], f["sector"], f["cap"], f["adv"], f["sp"], *c[m], (live.get(t) or {}).get("now") if m == month_now % 12 else None])
    at = {k: i for i, k in enumerate(ROW)}
    out.sort(key=lambda x: (-(x[at["cap"]] or 0), -(x[at["adv"]] or 0), x[0]))
    return out


def sp_row(m, c, live, month_now):
    return [SP, "S&P 500 with dividends", "index", None, None, None, None, 1, *c[m], live.get("now") if m == month_now % 12 else None]


def counts(rows):
    i = ROW.index("verdict")
    out = {}
    for r in rows:
        out[r[i]] = out.get(r[i], 0) + 1
    return out


def held(rows, side):
    """[ticker, average, times up, years] of the seasons that held up, for the live record: written before the month starts"""
    at = {k: i for i, k in enumerate(ROW)}
    return [[r[0], r[at["avg"]], r[at["up"]], r[at["n"]]] for r in rows if r[at["verdict"]] == "held_" + side]


def grade(entry, got, sp, everyone):
    """what the month did to the names that were on the list before it began.  got: {ticker: percent}; everyone: [percent]"""
    out = {"sp": C.rd(sp), "all": C.rd(C.mean(everyone)), "middle": C.rd(C.med(everyone))}
    for side in ("up", "down"):
        v = [got[x[0]] for x in entry[side] if x[0] in got]
        mid = out["middle"]
        out[side] = {"n": len(v), "avg": C.rd(C.mean(v)), "rose": sum(1 for x in v if x > 0), "ahead": sum(1 for x in v if mid is not None and x > mid)} if v else None
    return out
