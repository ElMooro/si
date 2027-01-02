"""tests for ni_build (pure)"""
import os
import sys
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import ni_build as B  # noqa: E402

IDX = """Description: Master Index of EDGAR Dissemination Feed
CIK|Company Name|Form Type|Date Filed|Filename
--------------------------------------------------------------------------------
320193|Apple Inc.|FWP|2026-05-05|edgar/data/320193/0001193125-26-111111.txt
320193|Apple Inc.|424B2|2026-05-06|edgar/data/320193/0001193125-26-111112.txt
320193|Apple Inc.|10-Q|2026-05-02|edgar/data/320193/0000320193-26-000010.txt
19617|JPMORGAN CHASE & CO|424B2|2026-05-05|edgar/data/19617/0001213900-26-000001.txt
789019|MICROSOFT CORP|FWP|2025-05-07|edgar/data/789019/0001193125-25-000001.txt
"""

SHEET = """<html><body><p>Filed Pursuant to Rule 433</p><p>Apple Inc.</p>
<p>Pricing Term Sheet</p><p>$1,250,000,000 4.200% Notes due 2031</p><p>$750,000,000 4.850% Notes due 2036</p>
<p>Trade Date: May 5, 2026</p><p>Spread to Benchmark Treasury: +45 bps</p><p>Yield to Maturity: 4.236%</p>
<p>Expected Ratings (Moody's/S&amp;P)*: Aaa / AA+</p></body></html>"""


def t_idx():
    rows = list(B.idx_rows(IDX))
    assert len(rows) == 4, rows
    assert {r["form"] for r in rows} == {"FWP", "424B2"}
    assert rows[0]["cik"] == "320193" and rows[0]["date"] == "2026-05-05"


def t_part_and_weeks():
    rows = list(B.idx_rows(IDX))
    p = B.quarter_part(rows, keep_from="2026-05-01")
    assert p["w"]["320193"] == {"2026-05-04": 2}
    assert p["last"] == "2026-05-06"
    assert B.days_after("2026-12-10", date(2026, 12, 15)) == ["2026-12-11", "2026-12-14", "2026-12-15"]
    assert [r["path"] for r in p["recent"]] == ["edgar/data/320193/0001193125-26-111111.txt"]
    wk = B.merged_weeks([p], {"320193", "789019"})
    assert wk == [["2025-05-05", 1, 1], ["2026-05-04", 2, 1]], wk
    y = B.yearly(wk, date(2026, 12, 30))
    assert y[0] == [2025, 1, None, False] and y[1][:2] == [2026, 2] and y[1][2] == 100.0 and y[1][3] is True


def t_sheet():
    t = B.term_sheet(SHEET)
    assert t["amount"] == 1.25e9, t
    assert t["tranches"] == [{"coupon": 4.2, "due": 2031}, {"coupon": 4.85, "due": 2036}], t
    assert t["spread_bp"] == 45 and t["yield"] == 4.236
    assert t["ratings"].startswith("Aaa"), t["ratings"]
    assert B.term_sheet("<p>Free writing prospectus about our ETF shares</p>") is None


def t_money_words():
    t = B.term_sheet("<p>$2.5 billion aggregate principal amount of 5.125% Senior Notes due 2034, T+95 bps</p>")
    assert t["amount"] == 2.5e9 and t["spread_bp"] == 95 and t["tranches"][0]["due"] == 2034


def t_make_whole_is_not_the_spread():
    t = B.term_sheet("<p>$1,000,000,000 4.500% Notes due 2034</p><p>Make-Whole Call: T+15 bps</p><p>Benchmark Treasury: 4.25% due 2034, spread T+85 bps</p>")
    assert t["spread_bp"] == 85, t
    t = B.term_sheet("<p>$600,000,000 5.000% Notes due 2031</p><p>Spread to Benchmark Treasury: +92 basis points</p><p>Optional Redemption: T+15 bps</p>")
    assert t["spread_bp"] == 92, t
    t = B.term_sheet("<p>$900,000,000 4.125% Notes due 2030</p><p>Make-Whole Call: T+10 bps</p><p>Spread to Benchmark Treasury: T+45 basis points</p>")
    assert t["spread_bp"] == 45, t


def t_issuer_filter():
    assert B.is_bond_issuer("Apple Inc.", "Information Technology")
    assert not B.is_bond_issuer("JPMorgan Chase & Co.", "Financials")
    assert not B.is_bond_issuer("Goldman Sachs Group", "Industrials")


def t_deals_and_sectors():
    rows = list(B.idx_rows(IDX))
    p = B.quarter_part(rows, keep_from="2026-05-01")
    info = {"320193": ("AAPL", "Apple Inc.", "Information Technology")}
    d = B.deal_rows(p["recent"], {p["recent"][0]["path"]: B.term_sheet(SHEET)}, info)
    assert d[0]["t"] == "AAPL" and d[0]["amount"] == 1.25e9 and d[0]["link"].startswith("https://www.sec.gov/Archives/edgar/")
    sw, weeks = B.sector_weeks([p], info, 4, date(2026, 5, 20))
    assert weeks[-1] == "2026-05-18" and sw["Information Technology"] == [0, 2, 0, 0], (sw, weeks)
    top = B.top_issuers([p], info, date(2026, 5, 20))
    assert top == [["AAPL", "Apple Inc.", "Information Technology", 2]]
    s = B.summary(d, B.merged_weeks([p], set(info)), date(2026, 5, 20))
    assert s["deals_30d"] == 1 and s["median_spread_30d"] == 45


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("t_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
