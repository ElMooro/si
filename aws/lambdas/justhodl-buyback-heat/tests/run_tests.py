"""Tests for justhodl-buyback-heat's pure logic (bh_build). Run: python3 tests/run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import bh_build as B  # noqa: E402


def sec_doc(fys, shares, bb=None, adj=True):
    years = [{"fy": y, "end": "%d-12-31" % y} for y in fys]
    items = {"shares_basic": {"ya": shares} if adj else {"ya": [], "y": [[v, "x"] for v in shares]},
             "buybacks": {"y": [[-v, "x"] if v is not None else None for v in (bb or [None] * len(fys))]},
             "net_income": {"y": [[100.0, "x"]] * len(fys)}}
    return {"years": years, "items": items}


def test_sec_rows_reads_today_shares_and_falls_back_without_splits():
    r = B.sec_rows(sec_doc([2020, 2021], [100.0, 95.0], [10.0, 20.0]))
    assert r[2021]["sh"] == 95.0 and r[2021]["bb"] == 20.0 and r[2020]["ni"] == 100.0
    r = B.sec_rows(sec_doc([2020, 2021], [100.0, 95.0], adj=False))
    assert r[2020]["sh"] == 100.0, r


def test_units_repair_puts_thousands_back_in_shares():
    r = B.sec_rows(sec_doc([2008, 2009, 2010, 2011], [22004.32, 21900.0, 22000000.0, 22100000.0]))
    assert abs(r[2008]["sh"] - 22004320) < 1 and r[2008].get("unit_fix")
    assert r[2010]["sh"] == 22000000.0


def test_fmp_rows_name_years_like_the_sec_bank_and_check_shares():
    sec = B.sec_rows(sec_doc([2010, 2011], [1000.0, 980.0]))
    cf = [{"date": "2005-12-31", "fiscalYear": "2005", "commonStockRepurchased": -50, "commonStockIssuance": 5},
          {"date": "2010-12-30", "fiscalYear": "2010", "commonStockRepurchased": -40}]
    inc = [{"date": "2005-12-31", "fiscalYear": "2005", "weightedAverageShsOut": 1200, "netIncome": 80},
           {"date": "2010-12-30", "fiscalYear": "2010", "weightedAverageShsOut": 1010, "netIncome": 90}]
    rows, note = B.fmp_rows(cf, inc, sec)
    assert rows[2005]["sh"] == 1200 and rows[2005]["bb"] == 50 and rows[2005]["iss"] == 5, rows
    assert rows[2010]["sh"] == 1010 and "checked" in note
    inc[1]["weightedAverageShsOut"] = 4040          # 4x off: an unadjusted split somewhere
    rows, note = B.fmp_rows(cf, inc, sec)
    assert rows[2005]["sh"] is None and "do not meet" in note


def test_merge_and_share_change_prefer_sec_unless_fmp_disagrees():
    sec = {2010: {"sh": 100.0, "bb": 1.0}, 2011: {"sh": 90.0, "bb": None}, 2012: {"sh": 9000.0}}
    fmp = {2009: {"sh": 110.0, "bb": 3.0}, 2010: {"sh": 100.0}, 2011: {"sh": 90.0, "bb": 2.0}, 2012: {"sh": 88.2}}
    m = B.merge(sec, fmp)
    assert m[2009]["src"] == "fmp" and m[2011]["bb"] == 2.0 and m[2011]["src"] == "sec+fmp"
    y = B.company_years(m, [2010, 2011, 2012])
    assert y["chg"][0] == -9.09 and y["chg"][1] == -10.0 and y["chg"][2] == -2.0, y
    assert y["src"] == "mmm", y["src"]          # 2010 and 2012 changes from FMP, 2011 dollars filled by FMP
    y = B.company_years(B.merge(sec, {}), [2011])
    assert y["src"] == "s" and y["chg"] == [-10.0]


def test_aggregate_weights_by_market_value_and_skips_big_moves():
    years = [2020]
    cs = [{"t": "A", "y": {"chg": [-2.0], "bb": [10.0], "iss": [1.0], "sbc": [2.0], "ni": [20.0], "net": [9.0], "payout": [50.0]}},
          {"t": "B", "y": {"chg": [4.0], "bb": [None], "iss": [None], "sbc": [None], "ni": [None], "net": [None], "payout": [None]}},
          {"t": "C", "y": {"chg": [90.0], "bb": [0.0], "iss": [0.0], "sbc": [0.0], "ni": [5.0], "net": [0.0], "payout": [0.0]}}]
    a = B.aggregate(cs, years, {"A": 3.0, "B": 1.0, "C": 100.0})
    assert a["n"] == [2] and a["mcw"] == [-0.5] and a["median"] == [1.0]
    assert a["shrinking_pct"] == [50.0] and a["diluting_pct"] == [50.0]
    assert a["bb"] == [10.0] and a["net"] == [9.0] and a["payout"] == [40.0]


def test_z1_turns_issuance_into_buybacks_and_sums_years():
    q = [("2023-01-01", -100000.0), ("2023-04-01", -100000.0), ("2023-07-01", -100000.0), ("2023-10-01", -100000.0),
         ("2024-01-01", -50000.0), ("2024-04-01", -50000.0), ("2024-07-01", -50000.0), ("2024-10-01", 10000.0)]
    z = B.z1_block(q)
    assert z["years"][0] == [2023, 400.0, 4, None] and z["years"][1] == [2024, 140.0, 4, -260.0]
    assert z["last4"] == 140.0 and z["prev4"] == 400.0 and z["through"] == "2024-10-01"


def test_build_puts_sp500_leaders_first_and_reads_the_day():
    members = {"BIG": {"s": "Technology", "mc": 3e12}, "MID": {"s": "Energy", "mc": 1e11}, "SML": {"s": "Technology", "mc": 2e10}}
    cols = ["ticker", "name", "read", "flags", "sh_yoy_pct", "sh_3y_cagr_pct", "buyback_ttm_usd", "issuance_ttm_usd",
            "sbc_ttm_usd", "buyback_yield_pct", "buyback_net_yield_pct", "sbc_pct_mcap", "issuance_pct_mcap",
            "div_yield_pct", "total_shareholder_yield_pct", "market_cap", "through", "data_suspect", "extreme"]
    row = lambda t, y, bb: [t, t + " Inc", "SHRINKING", ["SBC_WASH"], y, y, bb, 1e9, 2e9, 1.0, 0.9, 0.1, 0.05, 1.0, 2.0, None, "2026-09-30", False, False]
    table = {"cols": cols, "rows": [row("SML", 3.0, 0.0), row("BIG", -2.0, 9e10), row("MID", -1.0, 3e9), row("OTH", 0.5, 1e9)]}
    table["rows"][3][15] = 5e10
    rows = {"BIG": {2024: {"sh": 100.0, "bb": 5.0, "ni": 10.0}, 2025: {"sh": 98.0, "bb": 6.0, "ni": 10.0}},
            "MID": {2024: {"sh": 50.0}, 2025: {"sh": 51.0}}}
    issuers = [{"symbol": "ZZZ", "company_name": "Zed", "share_count_reduction_yoy": 4.0, "market_cap": 1e9},
               {"symbol": "MID", "company_name": "Mid"}]
    doc, yd = B.build(members, table, issuers, rows, [], "2026-12-16")
    assert [r[0] for r in doc["now"]["sp500"]] == ["BIG", "MID", "SML"]
    assert [r[0] for r in doc["now"]["issuers"]] == ["MID", "ZZZ"] and doc["now"]["issuers"][1][4] == -4.0
    assert [r[0] for r in doc["now"]["others"]] == ["OTH"]
    sp = doc["headline"]["sp500"]
    assert sp["n_counted"] == 3 and sp["shrinking"] == 2 and sp["diluting"] == 1 and sp["flags"]["SBC_WASH"] == 3
    assert doc["now"]["sectors"][0]["s"] == "Technology"
    assert "S&P 500 share count down" in doc["headline"]["text"]
    assert yd["rows"][0][0] == "BIG" and yd["years"][0] == B.FIRST_YEAR and yd["years"][-1] == 2025
    assert yd["chg"][0][-1] == -2.0 and yd["payout"][0][-1] == 60.0


def test_pure_module_reads_nothing():
    src = open(os.path.join(HERE, "..", "source", "bh_build.py")).read()
    for word in ("urllib", "boto3", "os.environ", "requests", "open("):
        assert word not in src, word


def test_broken_fmp_records_before_listing_are_left_out():
    # GOOGL's FMP record before it listed (ops 8522), then a placeholder repeat; SEC-era years kept
    sh = {1999: 1700000000, 2000: 1340639463, 2001: 13750354499, 2002: 9690000000, 2003: 13750354499,
          2004: 10926051334, 2005: 11033755586, 2006: 11033755586, 2007: 12056115177}
    rows = {y: {"sh": None, "shf": float(v), "src": "fmp"} for y, v in sh.items()}
    rows[2008], rows[2009] = {"sh": 1000.0, "shf": None, "src": "sec"}, {"sh": 700.0, "shf": None, "src": "sec"}
    y = B.company_years(rows, list(range(2000, 2010)))["chg"]
    assert y[:5] == [None] * 5, y   # 2000 -21% undone by +926%; jumps 2001-2003; 2004 -20.5% undoes 2003's +41.9%
    assert y[5] == 0.99, y          # 2005 kept
    assert y[6] is None, y          # 2006: same count as 2005 (placeholder)
    assert y[7] == 9.27, y          # 2007 kept (+9.3%, nothing undoes it)
    assert y[9] == -30.0, y         # a SEC change is never cut here (BIG_MOVE rules the averages)

if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
