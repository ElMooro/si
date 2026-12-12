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


if __name__ == "__main__":
    test_windows()
    test_fetch_merges_windows()
    print("%d failed" % len(FAILS))
    sys.exit(1 if FAILS else 0)
