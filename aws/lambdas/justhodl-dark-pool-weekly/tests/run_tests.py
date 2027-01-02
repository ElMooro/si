"""Tests for justhodl-dark-pool-weekly's arithmetic, on rows shaped as FINRA's weekly summary gives them (ops 7093).
Run: python run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import dp_build as B  # noqa: E402


def row(sym, week, kind, sh, usd, trades, tier="T1", venue=None, name=None, updated="2026-11-30"):
    return {"issueSymbolIdentifier": sym, "issueName": name or (sym and sym + " Corp Common Stock"), "tierIdentifier": tier, "summaryTypeCode": kind, "weekStartDate": week,
            "totalWeeklyShareQuantity": sh, "totalNotionalSum": usd, "totalWeeklyTradeCount": trades, "marketParticipantName": venue, "MPID": venue and venue[:4], "lastUpdateDate": updated}


WEEKS = ["2026-10-12", "2026-10-19", "2026-10-26", "2026-11-02", "2026-11-09"]


def folded():
    f = B.Fold()
    for i, wk in enumerate(WEEKS):
        f.add(row("NVDA", wk, "ATS_W_SMBL", 100e6 + 10e6 * i, 15e9 + 2e9 * i, 1e6))
        f.add(row("NVDA", wk, "OTC_W_SMBL", 400e6, 60e9, 9e6))
        f.add(row("SMLL", wk, "ATS_W_SMBL", 1e6, 1e7, 5e3, tier="T2"))
        f.add(row(None, wk, "ATS_W_FIRM", 5e8, 4e10 + 1e9 * i, 3e6, venue="UBSA UBS ATS"))
        f.add(row(None, wk, "ATS_W_FIRM", 3e8, 2e10, 2e6, venue="SGMT SIGMA X2"))
        f.add(row("NVDA", wk, "ATS_W_SMBL_FIRM", 60e6, 9e9, 5e5, venue="UBSA UBS ATS"))
        f.add(row("NVDA", wk, "ATS_W_SMBL_FIRM", 40e6, 6e9, 5e5, venue="SGMT SIGMA X2"))
        f.add(row("PENNY", wk, "ATS_W_SMBL", 9e6, 9e5, 100, tier="OTCE"))
    return f


def test_a_row_is_read_whatever_envelope_the_bank_kept_it_in():
    r = row("NVDA", "2026-11-09", "ATS_W_SMBL", 1, 2, 3)
    assert B.row_of(r) is r and B.row_of({"row": r}) is r and B.row_of({"record": r, "page": 3}) is r
    assert B.row_of({"weekStartDate": "2026-11-09"}) is None and B.row_of({"summaryTypeCode": "ATS_W_SMBL", "weekStartDate": "soon"}) is None and B.row_of([1]) is None
    assert B.num("12.5") == 12.5 and B.num("NaN") is None and B.num(None) is None and B.week_of("2026-11-09T00:00:00") == "2026-11-09"


def test_a_stocks_week_carries_dark_pools_and_the_rest_of_off_exchange_side_by_side():
    f = folded()
    assert sorted(f.sym) == ["NVDA", "SMLL"]                                     # unlisted stocks are counted in their tier's total, not ranked
    assert f.sym["NVDA"]["w"]["2026-11-09"] == [140e6, 23e9, 1e6, 400e6, 60e9, 9e6]
    assert f.newest[("T1", "ATS_W_SMBL")] == "2026-11-09" and f.oldest[("T1", "ATS_W_SMBL")] == "2026-10-12" and f.updated == "2026-11-30"
    assert f.tier_week[("OTCE", "ats")]["2026-11-09"][0] == 9e6
    f.add(row("NVDA", "2026-11-09", "ATS_W_SMBL", 150e6, 24e9, 1e6))               # FINRA restates a week: the later figure stands, it is not added
    assert f.sym["NVDA"]["w"]["2026-11-09"][:2] == [150e6, 24e9]


def test_share_of_volume_is_held_against_everything_the_stock_traded_that_week():
    f = folded()
    weeks = set(B.weeks_wanted(f))
    volumes = {wk: {"NVDA": [1200e6, 180e9]} for wk in WEEKS}
    volumes["2026-10-19"] = {"NVDA": [300e6, 45e9]}                                # a week whose tape file misses days: smaller than what traded off it
    s = B.series_of("NVDA", f.sym["NVDA"], volumes, weeks)
    assert [r[0] for r in s] == WEEKS and s[-1][1:8] == [140000000, 23000000000, 1000000, 400000000, 60000000000, 9000000, 180000000000]
    assert s[-1][8] == 12.78 and s[-1][9] == 46.11                                 # $23bn of $180bn in dark pools; $83bn of $180bn off exchange
    assert s[1][8] is None and s[1][9] is None and s[1][7] == 45000000000          # that week keeps its figures and claims no share
    after_split = {wk: {"NVDA": [12000e6, 180e9]} for wk in WEEKS}                 # the tape read after a ten-for-one split: ten times the shares, the same dollars
    assert B.series_of("NVDA", f.sym["NVDA"], after_split, weeks)[-1][8:] == [12.78, 46.11]
    r = B.stock_row("NVDA", f.sym["NVDA"], s)
    assert r["ats"] == 23e9 and r["ats_4w"] == 18e9 and r["ats_chg"] == 27.8 and r["otc"] == 60e9 and r["off"] == 83e9 and r["ats_of_off"] == 27.71
    assert r["trade"] == 140 and r["weeks"] == 5 and r["wk"] == "2026-11-09" and r["tier"] == "T1"
    assert r["ats_pct"] == 12.78 and r["ats_pct_chg"] == round(12.78 - (8.33 + 10.56 + 11.67) / 3, 2) and r["vol"] == 180e9      # against the weeks that have a share
    assert B.series_of("SMLL", f.sym["SMLL"], {}, weeks)[-1][7:] == [None, None, None]


def test_venues_are_summed_over_the_newest_four_reported_weeks():
    f = folded()
    assert sorted(f.venue["T1"]) == WEEKS[1:]                                      # the fifth week back has been let go
    v = B.venues_of(f, "NVDA", "T1")
    assert v == [["UBSA UBS ATS", 36000000000, 240000000, 60.0], ["SGMT SIGMA X2", 24000000000, 160000000, 40.0]]
    assert B.venues_of(f, "SMLL", "T2") == []
    week, rows = B.firms_board(f, "ats")
    assert week == "2026-11-09" and [x["name"] for x in rows] == ["UBSA UBS ATS", "SGMT SIGMA X2"] and rows[0]["share"] == 68.75 and rows[0]["chg"] == 6.0
    assert B.firms_board(f, "otc") == (None, [])


def test_totals_list_a_week_once_both_listed_tiers_have_reported_it():
    f = folded()
    f.add(row("NVDA", "2026-11-16", "ATS_W_SMBL", 1e6, 1e8, 10))                   # tier 1 is two weeks ahead of tier 2
    weeks = set(B.weeks_wanted(f))
    t = B.totals(f, {wk: {"NVDA": [1, 180e9], "SMLL": [1, 1e9], "OTHER": [1, 5e12]} for wk in WEEKS}, weeks)
    assert [x[0] for x in t] == WEEKS and t[-1][1] == 23e9 + 1e7 and t[-1][2] == 60e9 and t[-1][5] == 181e9 and t[-1][6] == round(100 * (23e9 + 1e7) / 181e9, 2)
    assert B.sessions_of("2026-11-09") == ["2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13"]


def test_boards_rank_stocks_of_size_against_their_own_four_weeks():
    rows = [{"t": "A", "ats": 9e9, "ats_4w": 6e9, "ats_chg": 50.0, "ats_pct": 12.0, "off_pct": 40.0, "ats_pct_chg": 2.0, "trade": 150, "weeks": 9},
            {"t": "B", "ats": 3e7, "ats_4w": 1e7, "ats_chg": 200.0, "ats_pct": 30.0, "off_pct": 60.0, "ats_pct_chg": 9.0, "trade": 900, "weeks": 9},      # its four weeks were too small to rank a rise
            {"t": "C", "ats": 1e6, "ats_4w": 1e6, "ats_chg": 900.0, "ats_pct": 55.0, "off_pct": 70.0, "ats_pct_chg": 20.0, "trade": 50, "weeks": 9},      # too small to rank at all
            {"t": "D", "ats": 5e9, "ats_4w": 8e9, "ats_chg": -37.5, "ats_pct": 8.0, "off_pct": 35.0, "ats_pct_chg": -4.0, "trade": 120, "weeks": 3}]       # too few weeks to compare
    b = B.boards(rows)
    assert [r["t"] for r in b["largest"]] == ["A", "D", "B", "C"] and [r["t"] for r in b["share"]] == ["B", "A", "D"]
    assert [r["t"] for r in b["rise"]] == ["A"] and [r["t"] for r in b["fall"]] == ["A"] and [r["t"] for r in b["blocks"]] == ["B", "A", "D"]


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
