"""Tests for justhodl-etf-universe's arithmetic, on figures the issuers and ETF Global published for 2026-11 (ops 7073).
Run: python run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import eu_build as B  # noqa: E402

# iShares' own history of IVV (date, NAV, shares outstanding), newest first
IVV = [["2026-11-27", 731.388835, 1158450000.0, 0], ["2026-11-25", 719.874874, 1157650000.0, 0], ["2026-11-24", 721.692815, 1157550000.0, 0], ["2026-11-23", 715.0, 1158750000.0, 0]]


def test_a_flow_is_the_shares_that_moved_times_the_nav():
    s = B.series_issuer(IVV)
    assert sorted(s) == ["2026-11-24", "2026-11-25", "2026-11-27"]            # the oldest day has no day before it
    assert abs(s["2026-11-27"][0] - 800000 * 731.388835) < 1 and abs(s["2026-11-24"][0] - (-1200000 * 721.692815)) < 1
    gap = [["2026-11-27", 10.0, 200.0, 0], ["2026-11-10", 10.0, 100.0, 0]]
    assert B.series_issuer(gap) == {}                                          # seventeen days apart is not one session: no flow is made of it


def test_etf_global_rows_and_the_later_processed_wins():
    rows = [{"effective_date": "2026-11-25", "processed_date": "2026-11-25", "composite_ticker": "IVV", "shares_outstanding": 1.0, "nav": 2.0, "fund_flow": 5.0},
            {"effective_date": "2026-11-25", "processed_date": "2026-11-26", "composite_ticker": "IVV", "shares_outstanding": 1.0, "nav": 2.0, "fund_flow": 7.0},
            {"effective_date": "bad", "fund_flow": 1.0}, {"effective_date": "2026-11-24", "fund_flow": None}]
    assert B.series_etfg(rows) == {"2026-11-25": [7.0, 1.0, 2.0]}


def test_one_source_a_fund_and_windows_are_the_funds_own_days():
    etfg = {"2026-11-2%d" % i: [float(i), 100.0, 10.0] for i in range(0, 8)}
    short = {"2026-11-27": [70.0, 107.0, 10.0]}
    s, src = B.choose(etfg, short, "2026-11-27")
    assert src == "etfg" and s["2026-11-27"] == [7.0, 100.0, 10.0, "etfg"]          # the issuer has one day: ETF Global's series is the fund's, whole
    long_ = {"2026-10-%02d" % i: [1.0, 100.0, 10.0] for i in range(1, 31)}
    s, src = B.choose(etfg, long_, "2026-11-27")
    assert src == "issuer" and "2026-11-27" not in s and len(s) == 30                # the issuer's reaches back: it is the fund's, and nothing of the other is joined on
    s, src = B.choose({"2026-10-01": [1.0, 1.0, 1.0]}, short, "2026-11-27")
    assert src == "issuer"                                                           # ETF Global's is weeks old: the issuer's, however short
    assert B.choose({}, {}, "2026-11-27") == ({}, None)
    s, _ = B.choose(etfg, {}, "2026-11-27")
    rd = B.read(s, "2026-11-27")
    assert rd["as_of"] == "2026-11-27" and rd["w1"] == 7.0 and rd["w5"] == 7 + 6 + 5 + 4 + 3 and rd["w20"] is None and rd["current"]
    assert rd["aum"] == 1000.0 and rd["source"] == "etfg" and rd["sources"] == {"issuer": 0, "etfg": 8}
    assert rd["run"] == 7                                                             # seven days of inflow in a row; the day of 0 ends the run
    assert B.read({"2026-11-01": [1.0, 1.0, 1.0, "etfg"]}, "2026-11-27")["current"] is False
    out = B.read({"2026-11-26": [-1.0, 1.0, 1.0, "etfg"], "2026-11-27": [-2.0, 1.0, 1.0, "etfg"]}, "2026-11-27")
    assert out["run"] == -2 and B.read({}, "2026-11-27") is None


def test_the_issuers_net_assets_at_fmp_make_a_series_without_rounding_noise():
    # a fund like SCHD: NAV 35.65 to the cent, 3.48 billion shares. A cent of NAV is 0.028% of the shares: less than that is not a flow.
    nav, base = 35.65, 3480000000.0
    steps = [("2026-11-18", 1.0), ("2026-11-19", 1.00008), ("2026-11-20", 0.99994), ("2026-11-23", 1.0010), ("2026-11-24", 1.0011), ("2026-11-25", 1.0030)]
    rows = [[d, nav, base * k, base * k * nav] for d, k in reversed(steps)]
    s = B.series_copy(rows)
    assert sorted(s) == [d for d, _k in steps[1:]]                                                  # the oldest day has no flow
    assert s["2026-11-19"][0] == 0.0 and s["2026-11-20"][0] == 0.0 and s["2026-11-24"][0] == 0.0   # rounding, not money
    assert abs(s["2026-11-23"][0] - base * 0.0010 * nav) < 1.0 and s["2026-11-23"][1] == base * 1.0010
    assert abs(sum(v[0] for v in s.values()) - base * 0.0030 * nav) < 1.0                           # what a day held back is in the next day that passes
    assert s["2026-11-20"][1] == base                                                               # the shares shown are the level held
    gap = B.series_copy([["2026-12-10", nav, base * 1.2, 1.0]] + rows)
    assert "2026-12-10" not in gap                                                                  # after a hole the level starts again: no flow is made across it
    nxt = B.series_copy([["2026-12-11", nav, base * 1.21, 1.0], ["2026-12-10", nav, base * 1.2, 1.0]] + rows)
    assert abs(nxt["2026-12-11"][0] - base * 0.01 * nav) < 1.0
    assert B.series_copy(None) == {} and B.series_copy([]) == {}


def test_an_old_figure_beside_a_new_nav_is_told_and_not_read_as_flows():
    navs = [50.0, 50.6, 50.1, 50.9, 50.3, 51.0, 50.2, 50.8, 51.5, 50.9, 51.4, 50.7]
    days = ["2026-11-%02d" % d for d in (9, 10, 11, 12, 13, 16, 17, 18, 19, 20, 23, 24)]
    shares = 1e8
    sound = [[d, n, shares, shares * n] for d, n in zip(days, navs)]
    assert B.copy_sound(list(reversed(sound))) is True and not any(v[0] for v in B.series_copy(sound).values())
    # the same fund where the page shows the day before's net assets beside the day's NAV: the quotient swings with the market
    mixed = [[days[i], navs[i], shares * navs[i - 1] / navs[i], shares * navs[i - 1]] for i in range(1, len(days))]
    assert B.copy_sound(mixed) is False and sum(1 for v in B.series_copy(mixed).values() if v[0]) >= 8      # read as flows, they would be eight days of money nobody moved
    # real money on some days does not make a sound fund look mixed
    moved = [[d, n, shares * (1.03 if i >= 5 else 1.0) * (0.98 if i >= 9 else 1.0), 1.0] for i, (d, n) in enumerate(zip(days, navs))]
    assert B.copy_sound(moved) is True
    assert B.copy_sound(sound[:7]) is None and B.copy_sound(None) is None and B.copy_sound([]) is None       # too few days to tell: not a series yet
    flat = [[d, 100.0 + 0.01 * (i % 2), shares, 1.0] for i, d in enumerate(days)]
    assert B.copy_sound(flat) is True                                                                         # a NAV that hardly moves cannot be told, nor much hurt
    holes = [sound[0], sound[1]] + [["2027-01-%02d" % (4 + i), 50.0 + i, shares, 1.0] for i in range(6)]
    assert B.copy_sound(holes) is None                                                                        # days either side of a hole tell nothing


def test_a_whole_funds_assets_are_not_the_etfs():
    # DFAC on 2026-11-27 (ops 7077): 85.3bn on the issuer's page as FMP carries it, 49bn at ETF Global - every share class of the fund
    row = lambda aum: ["2026-11-27", 43.58, aum / 43.58, aum]                                      # noqa: E731
    now = {"2026-11-25": [0.0, 2.0e9, 49.0], "2026-11-27": [0.0, 1.0e9, 49.0]}
    assert B.copy_same(row(49.4e9), now, None) == (True, True) and B.copy_same(row(55e9), now, None) == (True, True)     # a day's creations apart is the same fund
    assert B.copy_same(row(85.3e9), now, None) == (False, False)                                    # told, and the verdict is one to keep
    assert B.copy_same(row(49.4e9), {"2026-11-24": [0.0, 1.0e9, 49.0]}, None) == (True, True)       # ETF Global's row a few days back still tells
    # ETF Global's row is weeks old (it stopped): the verdict kept decides; with none, its old figure within half again either way
    old = {"2026-10-02": [0.0, 1.092e9, 44.95]}
    assert B.copy_same(row(85.3e9), old, 46.5e9) == (False, None) and B.copy_same(row(55e9), old, None) == (True, None)
    assert B.copy_same(row(85.3e9), old, None, known=True) == (True, None) and B.copy_same(row(49e9), old, None, known=False) == (False, None)
    # a fund ETF Global never listed: FMP's own market value of it, within half again (DUHP: 19.5bn on the page, 12.4bn there - not read; it stays the estimate it was)
    assert B.copy_same(row(13.9e9), {}, 12.4e9) == (True, None) and B.copy_same(row(19.5e9), {}, 12.4e9) == (False, None) and B.copy_same(row(43.7e9), {}, 3.2e9) == (False, None)
    assert B.copy_same(row(5e9), {}, None) == (True, None) and B.copy_same(row(5e9), {}, 0) == (True, None)             # nothing to hold it against: it stands
    assert B.copy_same(row(5e9), {}, 5e9, known=False) == (False, None)
    assert B.copy_fits(1.49e9, 1e9, 1.5) and not B.copy_fits(1.51e9, 1e9, 1.5) and B.copy_fits(0.67e9, 1e9, 1.5) and not B.copy_fits(0.66e9, 1e9, 1.5)


def test_the_copy_is_read_when_etf_global_has_stopped_and_no_issuer_file_covers_the_fund():
    days = ["2026-11-%02d" % d for d in (19, 20, 23, 24, 25, 27)]
    copy = {d: [1.0, 100.0, 10.0] for d in days}
    current = {"2026-11-27": [5.0, 100.0, 10.0], "2026-11-25": [5.0, 100.0, 10.0]}
    stopped = {"2026-10-01": [5.0, 100.0, 10.0]}
    short = {"2026-11-27": [2.0, 100.0, 10.0]}
    assert B.choose(current, {}, "2026-11-27", copy)[1] == "etfg"                                   # while ETF Global is current nothing changes
    s, src = B.choose(stopped, {}, "2026-11-27", copy)
    assert src == "copy" and s["2026-11-27"] == [1.0, 100.0, 10.0, "copy"] and "2026-10-01" not in s
    assert B.choose(stopped, short, "2026-11-27", copy)[1] == "issuer"                              # the issuer's own file comes first, however short
    assert B.choose(stopped, {}, "2026-11-27", {d: copy[d] for d in days[-3:]})[1] == "etfg"        # three sessions of the copy are not yet a series: ETF Global's as it was left
    assert B.choose({}, {}, "2026-11-27", {d: copy[d] for d in days[-3:]})[1] == "copy"             # ... unless the fund has nothing else
    assert B.choose(stopped, {}, "2026-11-27", {d: copy[d] for d in days[:5]})[1] == "copy" and B.choose(stopped, {}, "2026-12-20", copy)[1] == "etfg"   # a copy that has itself stopped is no better
    rd = B.read(s, "2026-11-27")
    assert rd["source"] == "copy" and rd["sources"] == {"issuer": 0, "etfg": 0, "copy": 6} and rd["w5"] == 5.0
    assert B.choose(current, short, "2026-11-27") == B.choose(current, short, "2026-11-27", None)   # the old callers go on as before


def test_a_split_is_taken_out_and_an_impossible_day_set_aside():
    # QUAL in ETF Global's file, 2026-11: 216.05 million shares, then 865.6 million the day of a 4-for-1 split; the feed's flow that day was $144 billion
    s = {"2026-11-03": [0.0, 216050000.0, 200.0], "2026-11-04": [144369900000.0, 865600000.0, 50.1], "2026-11-05": [10.0, 865600000.0, 50.0]}
    out, notes = B.repair(s)
    assert abs(out["2026-11-04"][0] - (865600000.0 - 4 * 216050000.0) * 50.1) < 1 and notes == [["2026-11-04", "share split 4 for 1 taken out"]]
    assert out["2026-11-05"] == [10.0, 865600000.0, 50.0]
    rev = {"2026-11-03": [0.0, 1000000.0, 5.0], "2026-11-04": [-4500000.0, 100000.0, 50.0]}
    out, notes = B.repair(rev)
    assert out["2026-11-04"][0] == 0.0 and notes == [["2026-11-04", "reverse split 1 for 10 taken out"]]
    odd = {"2026-11-03": [0.0, 10000000.0, 10.0], "2026-11-04": [900000000.0, 100000000.0, 10.0]}
    out, notes = B.repair(odd)
    assert out["2026-11-04"][0] == 0.0 and "set aside" in notes[0][1]
    small = {"2026-11-03": [0.0, 100000.0, 25.0], "2026-11-04": [5000000.0, 300000.0, 25.0]}                # a new fund tripling from $2.5 million is a launch, not an error
    assert B.repair(small)[0]["2026-11-04"][0] == 5000000.0 and B.repair(small)[1] == []


def test_shares_created_and_redeemed_within_days_count_only_for_what_stayed():
    # ARKK in ETF Global's file, 2026-11 (shares outstanding, NAV): 79.35 million shares became 271 million in six days and 82.4 million three days on
    days = [("2026-11-10", 150060148, 79300000, 77.104575), ("2026-11-11", 3855229, 79350000, 78.433216), ("2026-11-12", 1329443011, 96300000, 76.448803),
            ("2026-11-13", 3730701586, 145100000, 74.929107), ("2026-11-16", 0, 160000000, 71.545119), ("2026-11-18", 3445448400, 208600000, 70.964999),
            ("2026-11-19", 4428215938, 271000000, 68.844203), ("2026-11-20", -10336957080, 120850000, 64.273223), ("2026-11-23", -1163345336, 102750000, 69.38371),
            ("2026-11-24", -1411958498, 82400000, 67.419053), ("2026-11-25", -60677148, 81500000, 67.286)]
    s = {d: [float(f), float(sh), nav] for d, f, sh, nav in days}
    out, notes = B.round_trips(*B.repair(s))
    assert [out[d][0] for d, *_ in days[1:9]] == [0.0] * 8, "the days of the trip carry no flow"
    assert abs(out["2026-11-24"][0] - (82400000 - 79300000) * 67.419053) < 1 and out["2026-11-25"][0] == -60677148.0, "its last day carries what stayed; the day after is its own"
    assert out["2026-11-10"][0] == 150060148.0 and out["2026-11-19"][1] == 271000000.0, "the day before is untouched and the shares are as reported"
    assert len(notes) == 1 and notes[0][0] == "2026-11-24" and "191.7 million shares created from 2026-11-11 and redeemed again by 2026-11-24 (a heartbeat trade)" in notes[0][1], notes
    assert B.read({d: v + ["etfg"] for d, v in out.items()}, "2026-11-25")["w5"] == out["2026-11-24"][0] - 60677148.0
    assert B.brief(notes + [["2026-11-25", "a flow of 66% of the fund's assets in one day: set aside"], ["2026-11-04", "share split 3 for 1 taken out"]], "2026-11-27") == \
        "Nov 24 created and redeemed again; Nov 25 a day set aside; Nov 4 split taken out"
    assert B.brief([["2026-09-01", "share split 3 for 1 taken out"]], "2026-11-27") is None and B.brief(None, "2026-11-27") is None, "an old note is the fund page's, not the table's"
    grow = {"2026-11-0%d" % i: [0.0, 1e7 * (1 + 0.3 * i), 50.0] for i in range(1, 8)}                    # shares that rise and stay are money that came
    assert B.round_trips(grow, [])[0] == grow and B.round_trips(grow, [])[1] == []
    tiny = {"2026-11-01": [0.0, 1e5, 20.0], "2026-11-02": [2e6, 2e5, 20.0], "2026-11-03": [-2e6, 1e5, 20.0]}  # a $2 million fund: left alone
    assert B.round_trips(tiny, [])[0] == tiny


def test_a_flows_share_of_assets_is_bounded():
    assert B.share_of(-8.5e9, 5.5e9) == round(100 * -8.5 / 14.0, 3), "money that left is held against what the fund had"
    assert B.share_of(687e6, 717e6) == round(100 * 687 / 717.0, 3), "money that came is held against what the fund has"
    assert B.share_of(None, 1e9) is None and B.share_of(1.0, 0) is None and -100 <= B.share_of(-1e12, 1.0) <= 0


def test_a_holdings_line_carries_a_ticker_or_none_and_no_identifier():
    assert [B.ticker_of(a) for a in ("aapl", "BRK-B", "BF.B", "7203.T", "NOVO-B.CO", "0700.HK", "AGPXX")] == ["AAPL", "BRK-B", "BF.B", "7203.T", "NOVO-B.CO", "0700.HK", "AGPXX"]
    assert [B.ticker_of(a) for a in ("172967424 TRS 032824", "172967424", "US0378331005", "CASH & OTHER", "", None, "-", "B0SWJX3")] == [None] * 8
    assert B.no_ids("912810TM0 SWP") == "SWP" and B.no_ids("CITIGROUP INC SWAP") == "CITIGROUP INC SWAP" and B.no_ids("US0378331005 APPLE") == "APPLE"
    assert B.no_ids("TREASURY BILL 2026") == "TREASURY BILL 2026" and B.no_ids(None) == ""


def test_an_estimate_from_fmp_has_no_one_day_figure():
    rows = [["2026-11-27", 50.0, 1200.0, 0], ["2026-11-20", 49.0, 1100.0, 0], ["2026-10-20", 48.0, 1000.0, 0]]
    e = B.estimate(rows, "2026-11-27")
    assert e["w1"] is None and e["w5"] == (1200 - 1100) * 50.0 and e["w20"] == (1200 - 1000) * 50.0 and e["w60"] is None and e["source"] == "fmp"
    assert B.estimate([["2026-11-27", 50.0, 1200.0, 0]], "2026-11-27")["w5"] is None and B.estimate([], "2026-11-27") is None


def test_classification_comes_from_the_profile_else_from_the_name():
    p = {"issuer": "iShares", "description": "iShares Core S&P 500 ETF", "asset_class": "Equity", "category": "Size and Style", "focus": "Large Cap", "region": "North America",
         "leverage_style": "unleveraged", "management_classification": "passive", "net_expenses": 0.03}
    t = B.tag(p, "x", None)
    assert (t["issuer"], t["cls"], t["lev"], t["active"], t["fee"], t["tagged"]) == ("iShares", "Equity", False, False, 0.03, True)
    t = B.tag(None, "Direxion Daily Semiconductor Bull 3X ETF", B.issuer_of("Direxion Daily Semiconductor Bull 3X ETF"))
    assert (t["issuer"], t["cls"], t["lev"], t["active"], t["tagged"]) == ("Direxion", None, True, None, False)
    assert B.issuer_of("State Street SPDR S&P 500 ETF") == "SSgA" and B.issuer_of("Unknown Fund") is None


def fund(t, cls, aum, w5, lev=False, current=True, **kw):
    return {"t": t, "cls": cls, "aum": aum, "w1": kw.get("w1"), "w5": w5, "w20": kw.get("w20"), "w60": None, "lev": lev, "active": kw.get("active"), "current": current,
            "p5": 100.0 * w5 / aum if aum and w5 is not None else None, "run": kw.get("run", 0)}


def test_groups_and_boards_use_current_funds_only():
    funds = [fund("A", "Equity", 1000.0, 100.0), fund("B", "Equity", 500.0, -50.0), fund("C", "Fixed Income", 200.0, 20.0), fund("OLD", "Equity", 9e9, 9e9, current=False),
             fund("N", None, 10.0, None)]
    g = {x["name"]: x for x in B.grouped(funds, "cls")}
    assert g["Equity"]["n"] == 2 and g["Equity"]["aum"] == 1500 and g["Equity"]["w5"] == 50 and g["Equity"]["in5"] == 1 and g["Equity"]["out5"] == 1
    assert g["Equity"]["top_in"] == ["A"] and g["Equity"]["top_out"] == ["B"] and g["Equity"]["pct5"] == round(100.0 * 50 / 1500, 3)
    assert g["Not classified"]["n"] == 1 and g["Not classified"]["w5"] is None and g["Not classified"]["pct5"] is None, "a window no fund of the group has a reading for is not a zero"
    assert g["Equity"]["w60"] is None and g["Equity"]["w1"] is None
    assert [f["t"] for f in B.board(funds, "w5")] == ["A", "C"] or [f["t"] for f in B.board(funds, "w5")] == ["A", "C", "B"]
    assert [f["t"] for f in B.board(funds, "w5", reverse=False)][0] == "B" and "OLD" not in [f["t"] for f in B.board(funds, "w5")]
    lev = {x["name"]: x["n"] for x in B.grouped(funds + [fund("L", "Equity", 1.0, 1.0, lev=True)], "lev")}
    assert lev == {"Unleveraged": 4, "Leveraged and inverse": 1}


def test_holders_of_a_stock_and_look_through():
    h = B.Holders()
    h.add("IVV", 196461879.0, 8.31, 70439442096.66, (800000 * 731.39, 1e9, 2e9))
    h.add("SOXL", 10.0, 5.0, 4000.0, None)                                    # a leveraged fund's flow is not looked through
    h.add("QQQ", 114647031.0, 9.18, 41000000000.0, (None, -5e8, None))
    assert h.n == 3 and h.shares == 196461879.0 + 10.0 + 114647031.0
    assert abs(h.lt[1] - (1e9 * 0.0831 - 5e8 * 0.0918)) < 1e-3 and abs(h.lt[2] - 2e9 * 0.0831) < 1e-3
    assert [x[1] for x in sorted(h.top, reverse=True)] == ["IVV", "QQQ", "SOXL"]
    was = list(h.lt)
    h.add("HEMI", 305076.0, 305076.0, 0.0, (None, 972081.0, None))            # shares in the weight column: held, but no money read from it
    assert h.lt == was and h.n == 4
    big = B.Holders()
    for i in range(B.TOP_FUNDS + 30):
        big.add("F%d" % i, 1.0, 1.0, float(i), None)
    assert big.n == B.TOP_FUNDS + 30 and len(big.top) == B.TOP_FUNDS and min(x[0] for x in big.top) == 30.0


def test_what_a_fund_bought_and_sold_between_two_publications():
    rows = [{"t": "TSLA", "n": "TESLA INC", "q": 1859330.0, "px": 380.14, "mv": 706805706.2}, {"t": "NEW", "n": "NEWCO", "q": 100.0, "px": 10.0}, {"t": "SAME", "n": "SAME CO", "q": 5.0, "px": 1.0}]
    prev = {"as_of": "2026-11-25", "q": {"TSLA": [1900000.0, 12.0], "SAME": [5.0, 1.0], "GONE": [77.0, 0.5]}}
    c = B.changes(rows, prev)
    assert c["since"] == "2026-11-25" and c["n"] == 3
    first = c["lines"][0]
    assert first[0] == "TSLA" and first[4] == 1859330.0 - 1900000.0 and abs(first[5] - (1859330.0 - 1900000.0) * 380.14) < 1e-6 and first[6] == "cut"
    kinds = {(x[0] or x[1]): x[6] for x in c["lines"]}
    assert kinds == {"TSLA": "cut", "NEW": "new", "GONE": "closed"} and B.changes(rows, None) is None
    assert B.top_rows([{"t": "A", "w": 1.0}, {"t": "B", "w": 9.0}], 1) == [["B", None, 9.0, None, None]]


def test_a_funds_line_is_the_us_stock_only_when_it_is_that_stock():
    airbus = {"t": "AIR", "n": "AIRBUS GROUP", "cls": "Equity", "mv": 973105994.08, "q": 4544935.0, "loc": "France"}
    assert not B.us_line(airbus, 101.5)                                                    # AIR in Paris is not AAR Corp in New York (no exchange on file: the price tells)
    assert not B.us_line({**airbus, "exch": "Nyse Euronext - Euronext Paris"}, 214.0)      # with the exchange on file, a like price abroad does not make it the stock
    assert B.us_line({"cls": "Equity", "mv": 1e6, "q": 1e4, "loc": "United States", "exch": "NYSE Texas"}, 100.0)                # a US exchange written a new way, a line placed here, the same price
    assert not B.us_line({"cls": "Equity", "mv": 1e6, "q": 1e4, "loc": "United States", "exch": "NYSE Texas"}, 300.0)
    assert B.us_line({"cls": "Equity", "mv": 527651109.97, "q": 5966879.0, "loc": "China", "exch": "NASDAQ"}, 88.4)             # an ADR: placed in China, traded in New York
    assert not B.us_line({"cls": "Equity", "mv": 527651109.97, "q": 5966879.0, "loc": "China"}, 88.4)                            # the same line from a file kept before the exchange was: not counted until it says
    assert not B.us_line({"cls": "Equity", "mv": 2595.4e6, "q": 5371547.0, "loc": "Switzerland"}, 483.0)                         # Roche in Zurich is worth a share what Roper is in New York
    assert B.par_line({"mv": 6.1e6, "q": 6207000.0}, 172.0) and not B.par_line({"mv": 1151.0, "q": 1.0}, 85.36)                  # FMP's file: a bond's par is set aside; a price of an old company decides nothing
    assert not B.par_line({"mv": 3.586e7, "q": 1.0}, 358.54) and not B.par_line({"mv": 1e6, "q": 1e4}, None) and not B.par_line({"mv": 4e4, "q": 1e3}, 100.0)
    assert not B.us_line({"cls": "Fixed Income", "mv": 6.1e6, "q": 6207000.0, "loc": "United States"}, 172.0)                    # a bond of the company: its par is not shares
    assert not B.us_line({"cls": "Forwards", "mv": 1.1e6, "q": 2594177000.0, "loc": "United States"}, 11.0)                      # a currency forward named like a stock
    assert B.us_line({"cls": "Equity", "mv": 70439442096.66, "q": 196461879.0, "loc": "United States", "exch": "NASDAQ"}, 12.0)  # on a US exchange it is the stock whatever a stale price says
    assert B.us_line({"mv": 1e6, "q": 1e4}, 100.0) and not B.us_line({"mv": 1e6, "q": 1e6}, 100.0) and B.us_line({"q": 5.0}, None)    # a file that says nothing: only a par amount is told apart
    assert B.us_line({"mv": 1151.0, "q": 1.0}, 85.36)                                                                              # ... and a ticker's price that is an old company's decides nothing
    assert not B.us_line({"cls": "Equity", "mv": 1.0e6, "q": 1.0e5, "exch": "Nasdaq Omx Nordic"}, 55.0) and not B.us_line({"cls": "Equity", "mv": 1e6, "q": 1e5, "exch": "London Stock Exchange"}, 30.0)
    assert B.shown({"t": "AIR", "n": "AIRBUS GROUP", "us": False}) == (None, "AIRBUS GROUP (AIR)") and B.shown({"t": "AAPL", "n": "APPLE", "us": True}) == ("AAPL", "APPLE")
    assert B.shown({"t": "MSFT", "n": "MICROSOFT"}) == ("MSFT", "MICROSOFT") and B.shown({"t": None, "n": "USD CASH", "us": False}) == (None, "USD CASH")
    assert B.top_rows([{"t": "AIR", "n": "AIRBUS GROUP", "w": 0.5, "q": 1.0, "mv": 2.0, "us": False}], 1) == [[None, "AIRBUS GROUP (AIR)", 0.5, 1.0, 2.0]]


def test_a_file_that_gives_no_exchange_is_told_by_currency_and_price():
    us = B.us_by_price
    assert us({"cls": "Equity", "t": "AAPL", "q": 100.0, "mv": 28000.0}, 285.0)                       # worth a share what Apple costs
    assert us({"cls": "Equity", "t": "NVDA", "q": 100.0, "mv": 14000.0}, 190.0)                       # a month-end price a quarter lower: still the stock
    assert not us({"cls": "Equity", "t": "AIR", "q": 100.0, "mv": 17500.0}, 70.0)                     # Airbus in Paris, two and a half times AAR Corp
    assert not us({"cls": "Equity", "t": "ASML", "q": 10.0, "mv": 7000.0, "loc": "EUR"}, 700.0)       # the Amsterdam line, in euros
    assert not us({"cls": "Equity", "t": "SMSN", "q": 10.0, "mv": 500.0, "loc": "JP"}, 50.0)
    assert not us({"cls": "Fixed Income", "t": "F", "q": 1e6, "mv": 1e6}, 11.0) and not us({"cls": "Swaps", "t": "QQQ"}, 500.0)
    assert us({"t": "RRC", "q": None, "mv": None}, 35.0)                                              # nothing to tell it by: it stands


def test_every_line_has_a_class():
    c = B.line_class
    assert c({"cls": "Equity", "t": "AAPL", "n": "APPLE INC"}, True) == "US stocks" and c({"cls": "Equity", "t": "AIR", "n": "AIRBUS SE"}, False) == "Foreign stocks"
    assert c({"cls": "Equity", "t": "VOO", "n": "Vanguard S&P 500 ETF"}, True, ticker_is_fund=True) == "Other funds"
    assert c({"cls": "Fixed Income", "sub": "Treasury", "n": "TREASURY BILL 01/27"}, False) == "Treasuries" and c({"cls": "Fixed Income", "sector": "Treasury", "n": "TREASURY NOTE"}, False) == "Treasuries"
    assert c({"cls": "Fixed Income", "sector": "MBS Pass-Through", "n": "UMBS 30YR TBA"}, False) == "Agency, mortgage and asset-backed"
    assert c({"cls": "Fixed Income", "sub": "Agency and mortgage", "n": "Federal National Mortgage Assn."}, False) == "Agency, mortgage and asset-backed"
    assert c({"cls": "Fixed Income", "sector": "Industrial", "n": "FORD MOTOR CO"}, False) == "Corporate and other bonds"
    assert c({"cls": "Fixed Income", "sector": "State Tax-Backed", "n": "CALIFORNIA ST"}, False, muni=True) == "Municipal bonds"
    for cls in ("Cash", "Money Market", "Cash Collateral and Margins"):
        assert c({"cls": cls, "n": "BLK CSH FND TREASURY SL AGENCY"}, False) == "Cash", cls
    for cls in ("Swaps", "Futures", "Options", "FX"):
        assert c({"cls": cls, "n": "x"}, False) == "Swaps, futures and options", cls
    # FMP's holdings file says nothing of what a line is: it is told by its own words
    assert c({"t": "NVDA", "n": "NVIDIA Corp"}, True) == "US stocks" and c({"t": "7203.T", "n": "Toyota Motor Corp"}, False) == "Foreign stocks"
    assert c({"t": None, "n": "United States Treasury Notes 4.25% 11/15/2034"}, False) == "Treasuries" and c({"t": None, "n": "Ford Motor Credit Co LLC 6.95% 03/06/2026"}, False) == "Corporate and other bonds"
    assert c({"t": None, "n": "Cash"}, False) == "Cash" and c({"t": None, "n": "S&P 500 EMINI FUT DEC26"}, False) == "Swaps, futures and options"
    assert c({"t": None, "n": "Something with no word of what it is"}, False) == "Not told" and c({"cls": "Other", "n": "odd"}, False) == "Not told"
    rows = [{"c": "US stocks", "mv": 60.0}, {"c": "Treasuries", "mv": None, "w": 30.0}, {"c": "Cash", "mv": 10.0}, {"c": "Cash", "mv": -2.0}, {"c": "Not told"}]
    assert B.class_dollars(rows, 100.0) == {"US stocks": 60.0, "Treasuries": 30.0, "Cash": 8.0} and set(B.LINE_CLASSES) >= {"US stocks", "Municipal bonds", "Not told"}


def test_an_estimated_funds_assets_cannot_be_many_times_what_its_whole_holdings_are_worth():
    whole = [{"t": "A", "w": 60.0, "mv": 6e7}, {"t": "B", "w": 39.0, "mv": 4e7}]
    assert B.held_assets(9.27e9, whole) == 1e8                                   # FMP's market value is ninety times the holdings: the holdings are the fund
    assert B.held_assets(2.5e8, whole) is None and B.held_assets(1e8, whole) is None        # within three times: FMP's figure stands
    assert B.held_assets(3.19e9, [{"t": "A", "w": 100.0, "mv": 2.4e10}]) is None            # a share class of a larger portfolio: its own figure stands
    assert B.held_assets(9e9, [{"t": "A", "w": 30.0, "mv": 1e8}]) is None                   # holdings that are not whole (a fund of swaps) decide nothing
    assert B.held_assets(9e9, []) is None and B.held_assets(None, whole) is None


def test_a_ticker_is_read_without_the_signs_a_catalogue_prints_after_it():
    assert B.clean_ticker("GLD\u00ae") == "GLD" and B.clean_ticker(" gldm\u00ae ") == "GLDM" and B.clean_ticker("BRK.B") == "BRK.B" and B.clean_ticker("BF-B") == "BF-B"
    assert B.clean_ticker(None) == "" and B.clean_ticker("SPY\u2122") == "SPY"


def test_a_mutual_funds_share_class_is_told_by_its_ticker():
    for t in ("BSPIX", "WFSPX", "MAIIX", "VFIAX"):
        assert B.share_class(t), t
    for t in ("IVV", "SPY", "QQQ", "SOXL", "IBIT", "IAUM", "XLK", "X", "DAX", "GDX", "GDXJ", "BRK.B", "FBTCX1", None, ""):
        assert not B.share_class(t), t


def test_one_issuers_early_file_does_not_move_the_day_the_universe_is_read_for():
    # Monday 2026-11-30, before the open: 138 Direxion funds carry a file dated that day, 5,869 funds end on Friday
    days = ["2026-11-27"] * 5869 + ["2026-11-30"] * 138 + ["2026-11-25"] * 300 + [""] * 40
    assert B.market_day_of(days) == "2026-11-27"
    assert B.market_day_of(["2026-11-27"] * 5000 + ["2026-11-30"] * 1300) == "2026-11-30", "a day a fifth of the funds have reached is the day"
    assert B.market_day_of(["2026-11-27"] * 5000 + ["2026-11-30"] * 400 + ["2026-12-01"] * 300) == "2026-11-30", "counted with every later day: 700 funds are on or past the 30th"
    assert B.market_day_of(["2026-11-27"] * 9 + ["2026-11-28"] * 2) == "2026-11-27", "with few funds: the day most of them have"
    assert B.market_day_of([]) == "" and B.market_day_of(["", ""]) == ""
    assert B.read({"2026-11-30": [5.0, 1e6, 10.0, "issuer"]}, "2026-11-27")["current"] is True, "a fund ahead of the day is current"


def test_a_whole_funds_file_is_scaled_to_the_etf_and_same_named_bond_lines_are_not_compared():
    """Vanguard's ETF is one share class of a fund and its file is the whole fund's portfolio: counted as it stands, the
    ETFs would own several times what they do. And a bond fund holds many lines under one name: the change between two
    publications cannot be read for those."""
    doc = {"scope": "the whole fund, every share class", "worth": 400e9}
    assert abs(B.share_class_part(doc, 150e9) - 0.375) < 1e-12
    assert B.share_class_part(doc, 500e9) == 1.0 and B.share_class_part(doc, None) == 1.0, "never scaled up, never without the fund's own assets"
    assert B.share_class_part({"worth": 400e9}, 150e9) == 1.0, "an ETF's own file is left as it is"
    rows = [{"t": None, "n": "United States Treasury Note/Bond", "q": 100.0, "mv": 100.0}, {"t": None, "n": "United States Treasury Note/Bond", "q": 300.0, "mv": 300.0},
            {"t": "AAPL", "n": "Apple Inc.", "q": 120.0, "mv": 1200.0, "px": 10.0}]
    got = B.changes(rows, {"as_of": "2026-09-30", "q": {"United States Treasury Note/Bond": [250.0, 1.0], "AAPL": [100.0, 2.0]}})
    assert got["n"] == 1 and got["lines"][0][-1] == "added" and got["lines"][0][-3] == 20.0, got
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source", "lambda_function.py"), encoding="utf-8").read()
    assert "B.share_class_part(d, f[\"aum\"])" in src and "scaled(x.get(\"q\"))" in src and "scaled(x.get(\"mv\"))" in src



def test_every_line_is_kept_for_the_holdings_desk_largest_weight_first():
    rows = [{"t": "AAA", "n": "A co", "w": 1.0, "q": 10.0, "mv": 100.0, "c": "US stocks", "us": True},
            {"t": "BBB", "n": "B co", "w": 5.0, "q": 3.0, "mv": 500.0, "c": "US stocks", "us": True},
            {"t": "RO", "n": "Roche", "w": 2.0, "q": 1.0, "mv": 200.0, "c": "Foreign stocks", "us": False}]
    out = B.all_rows(rows)
    assert [r[0] for r in out] == ["BBB", None, "AAA"]                       # a namesake abroad carries no US ticker
    assert out[1][1] == "Roche (RO)" and out[1][5] == "Foreign stocks" and out[1][6] == 0 and out[1][7] == "RO"
    assert len(B.all_rows(rows, cap=2)) == 2 and B.all_rows(rows, cap=2)[0][0] == "BBB"


def test_a_change_under_a_creation_unit_is_no_flow():
    rows = [["2026-12-15", 89.19, 1990400001.0, 0], ["2026-12-14", 90.84, 1990400000.86, 0], ["2026-12-11", 91.75, 1990400000.0, 0],
            ["2026-12-10", 91.75, 1990350000.0, 0]]
    s = B.series_issuer(rows)
    assert s["2026-12-15"][0] == 0 and s["2026-12-14"][0] == 0                   # iShares' fractions of a share since Dec 14
    assert abs(s["2026-12-11"][0] - 50000 * 91.75) < 1                          # a creation unit is still a flow

if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
