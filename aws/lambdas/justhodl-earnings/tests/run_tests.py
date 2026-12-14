#!/usr/bin/env python3
"""Offline tests for justhodl-earnings: the calendar is read in 7-day windows and merged (ops 7549)."""
import os
import sys
from datetime import date
from pathlib import Path

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
import lambda_function as L  # noqa: E402

FAILS = []


def check(ok, what):
    print(("ok   " if ok else "FAIL ") + what)
    if not ok:
        FAILS.append(what)


def test_windows():
    w = L.calendar_windows(date(2026, 11, 6), date(2026, 12, 12))
    check(w[0][0] == "2026-11-06" and w[-1][1] == "2026-12-12", "windows cover the whole span")
    check(all(a <= b for a, b in w) and len(w) == 6, "six windows of at most 7 days (%d)" % len(w))
    days = sum((date.fromisoformat(b) - date.fromisoformat(a)).days + 1 for a, b in w)
    check(days == 37, "no day is skipped or repeated (%d days)" % days)


def test_fetch_merges_windows():
    asked = []

    def fake(url):
        asked.append(url)
        frm = url.split("from=")[1][:10]
        return [{"symbol": "AAA", "date": frm, "epsActual": 1.2, "epsEstimated": 1.0, "revenueActual": 110, "revenueEstimated": 100},
                {"symbol": "BBB.L", "date": frm, "epsActual": 1, "epsEstimated": 1},
                {"symbol": "CCC" + frm[-2:], "date": frm, "epsActual": 0.5, "epsEstimated": 1.0}]
    orig = L.http_json
    L.http_json = fake
    try:
        rows = L.fetch_reporters("k", date(2026, 12, 11))
    finally:
        L.http_json = orig
    check(len(asked) == 6, "one request per window (%d)" % len(asked))
    syms = {r["t"] for r in rows}
    check("AAA" in syms and not any("." in t for t in syms), "foreign listings left out, reporters kept")
    aaa = [r for r in rows if r["t"] == "AAA"][0]
    check(aaa["date"] == max(u.split("from=")[1][:10] for u in asked), "a ticker keeps its latest report")
    check(rows[0]["beat_score"] >= rows[-1]["beat_score"], "beat league sorted best first")


def test_cap_split_and_upcoming():
    asked = []

    def fake(url):
        frm, to = url.split("from=")[1][:10], url.split("to=")[1][:10]
        asked.append((frm, to))
        if frm == "2026-11-07" and to == "2026-11-13":
            return [{"symbol": "X", "date": to}] * L.FMP_ROW_CAP
        return [{"symbol": "Y", "date": frm}]
    orig = L.http_json
    L.http_json = fake
    try:
        got = L.calendar_rows("k", "2026-11-07", "2026-11-13")
    finally:
        L.http_json = orig
    check(("2026-11-07", "2026-11-10") in asked and ("2026-11-11", "2026-11-13") in asked, "a capped window is split in two")
    check(len(got) == 2, "the halves replace the capped answer (%d rows)" % len(got))

    def fake2(url):
        frm = url.split("from=")[1][:10]
        if frm != "2026-12-14":
            return []
        return [{"symbol": "SMALL", "date": "2026-12-15", "epsActual": None, "epsEstimated": 1, "revenueEstimated": 2e8},
                {"symbol": "ORCL", "date": "2026-12-14", "epsActual": None, "epsEstimated": 1.89, "revenueEstimated": 21.3e9},
                {"symbol": "MU", "date": "2026-12-17", "epsActual": None, "epsEstimated": 38.3, "revenueEstimated": 61.8e9},
                {"symbol": "DONE", "date": "2026-12-14", "epsActual": 1.0, "epsEstimated": 1},
                {"symbol": "BIG", "date": "2026-12-16", "epsActual": None, "epsEstimated": 1},
                {"symbol": "AB.TO", "date": "2026-12-16", "epsActual": None}]
    L.http_json = fake2
    try:
        uni = {"ORCL": {"mcap_b": 600}, "MU": {"mcap_b": 900}, "BIG": {"mcap_b": 2000}, "SMALL": {"mcap_b": 1}}
        up = L.fetch_upcoming("k", date(2026, 12, 14), uni, {"ORCL", "MU"}, {("MU", "2026-12-17"): "AMC"})
    finally:
        L.http_json = orig
    order = [u["t"] for u in up]
    check(order == ["MU", "ORCL", "BIG", "SMALL"], "S&P 500 members first, largest first, reported and foreign rows out (%s)" % order)
    check(up[0]["time"] == "AMC" and up[1]["time"] is None, "time joined from finviz only where it is known")
    check(up[0]["rev_e_b"] == 61.8, "revenue estimate in billions")


def test_sp500_members_block():
    orig = L._g
    try:
        L._g = lambda key: {"member_fields": ["mcap", "sector"], "members": {"aapl": [1, "IT"], "MSFT": [2, "IT"]}}
        check(L.load_sp500() == {"AAPL", "MSFT"}, "members keyed by ticker are read")
        L._g = lambda key: {"members": [{"ticker": "NVDA"}, ["AMZN", 1]]}
        check(L.load_sp500() == {"NVDA", "AMZN"}, "members as rows are read")
    finally:
        L._g = orig


if __name__ == "__main__":
    test_windows()
    test_fetch_merges_windows()
    test_cap_split_and_upcoming()
    test_sp500_members_block()
    print("%d failed" % len(FAILS))
    sys.exit(1 if FAILS else 0)
