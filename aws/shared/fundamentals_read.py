"""fundamentals_read - the one reader of the fundamentals history (justhodl-fundamentals-history): every US filer's
financial statements by fiscal year and by quarter as far back as it has filed them with the SEC, each figure as it
was first filed (with the day) and as it stands now.

    data/warm/fundamentals-history/t/<TICKER>.json.gz   one company   -> load()
    data/warm/fundamentals-history/panel.json.gz        every company's fiscal years x fourteen lines -> panel(), panel_first()
    data/fundamentals-history.json                      the index (depth of each company, counts) -> index()

An engine that wants a company's history asks here; it never names the bank's keys and never reads the SEC's raw
documents for this itself.  The figures are the companies' own filings (public domain); the bank works nothing out
beyond margins, growth and the like, and gives no score.

Two ways to read a figure, and the difference matters:
    as it stands now  ("newest")  what a later filing says the period was; share counts and per-share figures on
                                  today's shares.  For a trend you look at today.
    as first filed    ("first")   what the market was told on the day.  For a rule you test on the past: use
                                  as_of(), which also hides a period not yet filed on the day you ask about.

No network.  S3 is read through the client the caller hands in.
"""
import gzip
import json

VERSION = "1.0.0"
SCHEMA = "fundamentals-history.v1"
ROOT = "data/warm/fundamentals-history/"
COMPANY = ROOT + "t/%s.json.gz"
PANEL = ROOT + "panel.json.gz"
DOCUMENT = "data/fundamentals-history.json"
PAGE = "/fundamentals-history.html"
SOURCE = "companies' own 10-K and 10-Q filings with the SEC (justhodl-fundamentals-history)"


def spell(ticker):
    """The bank writes a share class with a dash, as the SEC's list does (BRK-B); a caller may write a dot."""
    return str(ticker or "").strip().upper().replace(".", "-").replace("/", "-")


def _read(s3, bucket, key):
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def parse(raw):
    """A company's history as the bank keeps it, or None when it is not one."""
    doc = raw
    if isinstance(raw, (bytes, bytearray)):
        try:
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception:                            # noqa: BLE001
            return None
    if not isinstance(doc, dict) or doc.get("schema") != SCHEMA or not isinstance(doc.get("years"), list) or not isinstance(doc.get("items"), dict):
        return None
    return doc


def load(s3, bucket, ticker):
    """One company's history, or None (a foreign filer, a fund, a ticker the bank does not hold)."""
    return parse(_read(s3, bucket, COMPANY % spell(ticker)))


def panel(s3, bucket):
    """{ticker: {"fy": [...], "end": [...], "filed": [...], line: [...]}} for every company, or {}."""
    doc = _read(s3, bucket, PANEL)
    got = doc.get("tickers") if isinstance(doc, dict) else None
    return got if isinstance(got, dict) else {}


def index(s3, bucket):
    """The bank's index document, or None."""
    doc = _read(s3, bucket, DOCUMENT)
    return doc if isinstance(doc, dict) and isinstance(doc.get("rows"), list) else None


# ------------------------------------------------------------------------------------------------- one company
def newest(cell):
    """A cell's value as it stands now."""
    return None if not cell else (cell[2] if len(cell) == 4 else cell[0])


def first_filed(cell):
    return None if not cell else cell[0]


def restated(cell):
    return bool(cell) and len(cell) == 4


def known(cell, day):
    """A cell's value as it was known on a day (YYYY-MM-DD): None before it was first filed."""
    if not cell or cell[1] > day:
        return None
    return cell[2] if len(cell) == 4 and cell[3] <= day else cell[0]


def places(doc, axis="y"):
    """The fiscal years ("y") or the quarters ("q") of a history, oldest first."""
    return doc["years"] if axis == "y" else doc["quarters"]


def column(doc, line, axis="y", basis="newest"):
    """One line across the years or quarters: as it stands now, on today's shares where shares come into it
    ("newest"), or as first filed ("first")."""
    row = (doc.get("items") or {}).get(line)
    n = len(places(doc, axis))
    if not row:
        return [None] * n
    if basis == "first":
        return [first_filed(c) for c in row[axis]]
    if axis + "a" in row:
        return list(row[axis + "a"])
    return [newest(c) for c in row[axis]]


def metric(doc, name, axis="y"):
    """One of the bank's worked-out columns (revenue_growth_pct, gross_margin_pct, free_cash_flow, ...)."""
    got = ((doc.get("metrics") or {}).get(axis) or {}).get(name)
    return list(got) if isinstance(got, list) else [None] * len(places(doc, axis))


def worked_out(doc, line, axis="y"):
    """The places of a line that were worked out from other filed figures rather than filed (a fourth quarter)."""
    return set(((doc.get("items") or {}).get(line) or {}).get(axis + "d") or [])


def as_of(doc, day, axis="y"):
    """What was known on a day: the newest year (or quarter) that had been filed by then, every line as it stood in
    the filings up to that day (as filed: on the shares of the day, not today's).  None when nothing had been filed.

    {"fy", "q" (quarters), "end", "filed", "lines": {line: value}}"""
    rows = places(doc, axis)
    for i in range(len(rows) - 1, -1, -1):
        filed = rows[i].get("filed")
        if filed and filed <= day:
            lines = {}
            for name, row in (doc.get("items") or {}).items():
                v = known(row[axis][i], day)
                if v is not None:
                    lines[name] = v
            out = {"fy": rows[i]["fy"], "end": rows[i]["end"], "filed": filed, "lines": lines}
            if axis == "q":
                out["q"] = rows[i]["q"]
            return out
    return None


def growth(doc, line, years):
    """A line's compound growth a year over the last `years` fiscal years, percent; None when either end is missing
    or not positive, or the years are not that far apart."""
    col, rows = column(doc, line), doc["years"]
    if len(col) <= years or col[-1] is None or col[-1 - years] is None or col[-1 - years] <= 0 or col[-1] <= 0:
        return None
    if rows[-1]["fy"] - rows[-1 - years]["fy"] != years:
        return None
    return round(100.0 * ((col[-1] / col[-1 - years]) ** (1.0 / years) - 1), 2)


def brief(doc):
    """A company's history in a few figures, for an engine's context block: how deep it goes, the newest year's main
    lines, growth over five and ten years, how often its figures were changed after they were filed."""
    if not doc:
        return None
    d, last = doc.get("depth") or {}, doc["years"][-1]
    pick = lambda name: column(doc, name)[-1]                                                # noqa: E731
    m = lambda name: metric(doc, name)[-1]                                                   # noqa: E731
    return {"ticker": doc.get("ticker"), "name": doc.get("name"), "fiscal_years": d.get("years"), "first_fiscal_year": d.get("first_fy"),
            "newest_fiscal_year": last["fy"], "year_ended": last["end"], "filed": last.get("filed"), "newest_period_ended": d.get("last_end"),
            "revenue": pick("revenue"), "net_income": pick("net_income"), "eps_diluted": pick("eps_diluted"), "free_cash_flow": m("free_cash_flow"),
            "gross_margin_pct": m("gross_margin_pct"), "operating_margin_pct": m("operating_margin_pct"), "net_margin_pct": m("net_margin_pct"),
            "return_on_equity_pct": m("return_on_equity_pct"),
            "revenue_growth_5y_pct": growth(doc, "revenue", 5), "revenue_growth_10y_pct": growth(doc, "revenue", 10),
            "eps_growth_5y_pct": growth(doc, "eps_diluted", 5), "eps_growth_10y_pct": growth(doc, "eps_diluted", 10),
            "restated_cells": d.get("restated"), "cells": d.get("cells"), "splits": len(doc.get("splits") or []),
            "source": SOURCE, "page": PAGE + "?ticker=" + str(doc.get("ticker"))}


def headline(doc):
    b = brief(doc)
    if not b:
        return None
    return "%s: %s fiscal years from %s as filed with the SEC; fiscal %s revenue $%.1fbn" % (
        b["ticker"], b["fiscal_years"], b["first_fiscal_year"], b["newest_fiscal_year"], (b["revenue"] or 0) / 1e9) if b.get("revenue") is not None else \
        "%s: %s fiscal years from %s as filed with the SEC" % (b["ticker"], b["fiscal_years"], b["first_fiscal_year"])


# ------------------------------------------------------------------------------------------------- every company by year
def year_known(row, day):
    """The place of the newest fiscal year in a panel row that had been filed by a day, or None: a screen run on the
    past must not see a year before it was filed."""
    filed = row.get("filed") or []
    for i in range(len(filed) - 1, -1, -1):
        if filed[i] and filed[i] <= day:
            return i
    return None


def panel_first(row, line):
    """A line of a panel row as first filed (as filed: on the shares of the day, not today's)."""
    was = (row.get("first") or {}).get(line) or {}
    return [was.get(str(i), v) for i, v in enumerate(row.get(line) or [])]


def panel_growth(row, line, years, at=None):
    """A line's compound growth a year over `years` fiscal years ending at place `at` (default: the newest), percent."""
    col, fy = row.get(line) or [], row.get("fy") or []
    i = len(col) - 1 if at is None else at
    if i < years or i >= len(col) or col[i] is None or col[i - years] is None or col[i - years] <= 0 or col[i] <= 0 or fy[i] - fy[i - years] != years:
        return None
    return round(100.0 * ((col[i] / col[i - years]) ** (1.0 / years) - 1), 2)


def source(doc=None):
    return SOURCE
