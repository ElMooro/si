"""pure tests of tb_build (no network, no AWS). Run: python3 tests/run_tests.py"""
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import tb_build as B  # noqa: E402

TESTS = []


def t(f):
    TESTS.append(f)
    return f


def quotes():
    q = {}
    for k, (_i, _l, _g, ss, _c) in enumerate(B.INDEXES):
        q[ss[0]] = {"price": 100.0 + k, "chg_pct": 0.3, "time": "2026-12-16T18:00:00Z", "src": "FMP"}
    return q


@t
def sp500_first_and_order():
    q = quotes()
    parts = {"movers": B.movers_items([{"t": "AAA", "c": 5}, {"t": "BBB", "c": -4}], "stock"),
             "rates": B.yield_items({"^TNX": {"price": 4.2, "prev": 4.15}}, {}),
             "indexes": list(reversed(B.index_items(q, {}))),
             "frontier": [B.frontier_item({"markets": [{"group": "frontier", "date": "2026-12-15", "ch": {"1D": 1.0}},
                                                       {"group": "frontier", "date": "2026-12-13", "ch": {"1D": -0.5}}]})]}
    d = B.build(parts, datetime(2026, 12, 16, 18, 5, tzinfo=timezone.utc))
    ids = [x["id"] for x in d["items"]]
    assert ids[0] == "spx", ids
    assert ids.index("frontier") == ids.index("em") + 1, ids
    assert ids.index("us10y") > ids.index("bkx")
    assert d["schema"] == "top-band.v1" and d["n"] == len(ids)
    fr = [x for x in d["items"] if x["id"] == "frontier"][0]
    assert fr["val"] == "2 markets" and abs(fr["chg"] - 0.25) < 1e-9


@t
def flash_rules():
    q = quotes()
    q["^BKX"]["chg_pct"] = 3.0      # 2.5x its usual move -> flashes green
    q["^SOX"]["chg_pct"] = -1.6     # 1.6x, among the top 3 -> flashes red
    q["^NDX"]["chg_pct"] = 0.9      # 1.0x, streak of 4 up days -> flashes green
    q["^HSI"]["chg_pct"] = 0.5      # 0.5x -> nothing
    stats = {s: {"sigma": 1.0, "streak": 0} for s in q}
    stats["^BKX"]["sigma"] = 1.2
    stats["^NDX"]["streak"] = 4
    stats["^NDX"]["sigma"] = 0.9
    d = B.build({"indexes": B.index_items(q, stats)}, datetime(2026, 12, 16, tzinfo=timezone.utc))
    f = {x["id"]: x["flash"] for x in d["items"]}
    assert f["bkx"] == "up" and f["sox"] == "down" and f["ndx"] == "up" and f["hsi"] is None, f
    assert f["dxy"] is None  # the dollar is not in the flashing groups
    # no usual move known: a 2% day flashes
    d2 = B.build({"indexes": B.index_items({"^GSPC": {"price": 1, "chg_pct": -2.2}}, {})}, datetime(2026, 12, 16, tzinfo=timezone.utc))
    assert d2["items"][0]["flash"] == "down"


@t
def stats_sigma_and_streak():
    closes = [["2026-09-%02d" % (i + 1), 100 + (i % 2)] for i in range(25)] + [["2026-10-01", 103], ["2026-10-02", 104], ["2026-10-05", 105]]
    st = B.daily_stats(closes)
    assert st["sigma"] and st["sigma"] > 0.5 and st["streak"] == 3, st
    assert B.daily_stats([["2026-01-01", 1]])["sigma"] is None


@t
def yields_live_then_fred():
    it = B.yield_items({"2YY=F": {"price": 3.5, "chg_pct": 1.0}}, {"DGS10": [["2026-12-14", 4.1], ["2026-12-15", 4.16]]})
    by = {x["id"]: x for x in it}
    assert by["us02y"]["chg_txt"].endswith("bp") and by["us02y"]["dir"] == "up"
    assert by["us10y"]["as_of"] == "2026-12-15" and abs(by["us10y"]["chg"] - 6.0) < 1e-6 and by["us10y"]["src"] == "FRED DGS10"
    assert "us30y" not in by


@t
def stale_live_yield_falls_back_to_treasury_close():
    q = {"2YY=F": {"price": 4.82, "prev": 4.795, "time": "2026-12-10T21:00:00+00:00", "src": "Yahoo"}}
    rows = {"DGS2": [["2026-12-10", 4.78], ["2026-12-11", 4.74], ["2026-12-15", 4.70, "U.S. Treasury par yield"]]}
    it = {x["id"]: x for x in B.yield_items(q, rows, now="2026-12-16T18:00:00+00:00")}
    two = it["us02y"]
    assert two["as_of"] == "2026-12-15" and two["src"] == "U.S. Treasury par yield", two
    assert abs(two["chg"] + 4.0) < 1e-6 and two["dir"] == "down"
    fresh = {x["id"]: x for x in B.yield_items(q, rows, now="2026-12-11T18:00:00+00:00")}
    assert fresh["us02y"]["src"] == "Yahoo"


@t
def newer_official_row_wins_and_names_its_source():
    rows = [["2026-12-11", 4.13], ["2026-12-14", 4.14], ["2026-12-15", 4.12, "New York Fed SOFR release"]]
    it = B.fred_level_item("sofr", "SOFR", rows, "SOFR", "/repo.html", rel=True)
    assert it["as_of"] == "2026-12-15" and it["src"] == "New York Fed SOFR release" and "New York Fed" in it["tip"]
    assert abs(it["chg"] - (4.12 / 4.14 - 1) * 100) < 0.01 and it["dir"] == "down"


@t
def december_payouts_left_out_of_etf_losers():
    tiles = [{"t": "SPY", "c": 1.2, "g2": "us"}, {"t": "IVV", "c": 1.2, "g2": "us"}, {"t": "VOO", "c": 1.1, "g2": "us"},
             {"t": "RSP", "c": 0.9, "g2": "us"}, {"t": "LCTU", "c": -4.84, "g2": "us"}, {"t": "IWD", "c": 0.6, "g2": "us"},
             {"t": "IBIT", "c": -4.62, "g2": "btc"}, {"t": "FBTC", "c": -4.6, "g2": "btc"}, {"t": "ARKB", "c": -4.5, "g2": "btc"},
             {"t": "BITB", "c": -4.6, "g2": "btc"}, {"t": "HODL", "c": -4.55, "g2": "btc"}]
    drops = B.payout_drops(tiles)
    assert "LCTU" in drops and "IBIT" not in drops, drops


@t
def sofr_relative_change_and_fed_balance_sheet():
    s = B.fred_level_item("sofr", "SOFR", [["2026-12-12", 3.60], ["2026-12-15", 3.64]], "SOFR", "/repo.html", rel=True)
    assert s["chg_txt"].startswith("+1.11%") and "+4.0 bp" in s["chg_txt"]
    walcl = [["2025-12-%02d" % (i % 28 + 1), 6_500_000 + i * 1000] for i in range(60)]
    fb = B.fed_balance_items(walcl)[0]
    assert set(fb["parts"]) == {"1W", "1M", "3M", "6M", "1Y"} and "no daily figure" in fb["tip"]
    assert fb["val"].startswith("$6.5")


@t
def fed_buying_day_total_and_pace():
    tb = {"fed": {"as_of": "2026-12-09", "bought_ytd_bn": 365.3, "bought_4w_bn": 14.05, "bought_13w_bn": 39.0,
                  "addons_4w_bn": 211.9, "addons_13w_bn": 566.62},
          "fed_operations": [{"date": "2026-12-15", "direction": "purchase", "accepted_bn": 4.2},
                             {"date": "2026-12-03", "direction": "purchase", "accepted_bn": 1.756}],
          "recent_auctions": [{"auction_date": "2026-12-15", "class": "Bills", "term": "6-Week", "fed_addon_bn": 7.04},
                              {"auction_date": "2026-12-14", "class": "Bills", "term": "26-Week", "fed_addon_bn": 6.42}]}
    by = {x["id"]: x for x in B.fed_buying_items(tb)}
    assert by["fedbuy"]["as_of"] == "2026-12-15" and abs(by["fedbuy"]["day_bn"] - 11.24) < 1e-6
    assert by["fedytd"]["val"] == "$369.5B"
    assert by["fedpace"]["val"] == "ACCELERATING" and by["fedpace"]["chg"] > 5
    tb["fed"]["addons_4w_bn"] = 100.0
    assert {x["id"]: x for x in B.fed_buying_items(tb)}["fedpace"]["val"] == "DECELERATING"


@t
def auction_fails_btp_flows_movers():
    a = B.auction_item({"today": {"date": "2026-12-15", "auctions": [{"term": "6-Week", "type": "Bill", "grade": "C"},
                                                                    {"term": "10-Year", "type": "Note", "grade": "A"}]}}, "2026-12-16")
    assert a["val"] == "6-Week bill C, 10-Year note A" and "(last)" in a["label"]
    f = B.fails_items({"as_of": "2026-11-30", "headline": {"usd": 2.5e9, "usd_change_pct": -10, "securities": 5000},
                       "dealers": {"as_of": "2026-12-02", "classes": [
                           {"key": "treasury", "deliver": {"usd_mn": 900}, "receive": {"usd_mn": 1000}},
                           {"key": "all", "deliver": {"week": "2026-12-02", "usd_mn": 1500, "average_usd_mn": 1000},
                            "receive": {"week": "2026-12-02", "usd_mn": 1600, "average_usd_mn": 1600}}]}})
    by = {x["id"]: x for x in f}
    assert by["fails_deliver"]["val"] == "$1.5B" and by["fails_deliver"]["dir"] == "down"
    assert by["fails_receive"]["dir"] == "flat" and by["ftd_stocks"]["as_of"] == "2026-11-30"
    bb = B.btp_bund_item({"countries": [{"iso3": "ITA", "bond": {"y10": 4.128, "vs_bund_bp": 98.8, "chg": {"1D": 0.6}, "date": "2026-12-15"}},
                                        {"iso3": "DEU", "bond": {"y10": 3.14, "chg": {"1D": -2.0}, "date": "2026-12-15"}}]})
    assert bb["val"] == "99 bp" and abs(bb["chg"] - 2.6) < 1e-9
    cols = ["t", "name", "lev", "as_of", "w1"]
    rows = [["F%d" % i, "Fund", False, "2026-12-15", (i - 150) * 1e7] for i in range(300)] + [["LEV", "x", True, "2026-12-15", 9e12],
                                                                                            ["OLD", "y", False, "2026-12-09", 8e12]]
    fl = B.etf_flow_items({"columns": cols, "rows": rows})
    assert [x["label"] for x in fl] == ["F299", "F298", "F297", "F0", "F1", "F2"] and fl[3]["val"].startswith("-$")
    tiles = [{"t": "E%d" % i, "g2": "Size", "c": 0.2} for i in range(10)] + [{"t": "PAY", "g2": "Size", "c": -11.0},
                                                                          {"t": "DRP", "g2": "Size", "c": -3.0}]
    mv = B.movers_items(tiles, "etf")
    assert "PAY" not in [x["label"] for x in mv] and "DRP" in [x["label"] for x in mv]


@t
def no_network_in_pure_module():
    src = open(B.__file__).read()
    for bad in ("urllib", "boto3", "os.environ", "requests"):
        assert bad not in src, bad


if __name__ == "__main__":
    for f in TESTS:
        f()
    print("%d tests passed" % len(TESTS))
