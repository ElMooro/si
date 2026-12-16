"""Tests for justhodl-smart-money-reads. Run: python run_tests.py"""
import math
import os
import random
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import smr_build as B  # noqa: E402


def market(n_weeks=1500, seed=7):
    """A made-up weekly market since 1990 with two crashes, VIX and credit that rise when prices fall."""
    rnd = random.Random(seed)
    weeks = B.fridays(date(1990, 1, 5), date(1990, 1, 5) + timedelta(weeks=n_weeks - 1))
    spx, vix, credit, nfci, mmf, spec, lev, am, margin = [], [], [], [], [], [], [], [], []
    px, cr, mm = 100.0, 2.0, 500.0
    crash = set(range(560, 580)) | set(range(990, 1010))   # ~2000 and ~2009
    for i in range(len(weeks)):
        r = -0.035 if i in crash else 0.0018 + rnd.gauss(0, 0.018)
        px *= 1 + r
        spx.append(px)
        cr = max(0.8, cr + (0.12 if i in crash else -0.004) + rnd.gauss(0, 0.03))
        credit.append(cr)
        vix.append(max(9.0, 14 + (cr - 2) * 8 + rnd.gauss(0, 1.5) + (25 if i in crash else 0)))
        nfci.append((cr - 2.2) * 0.6 + rnd.gauss(0, 0.05))
        mm *= 1 + (0.01 if i in crash else 0.001)
        mmf.append(mm)
        spec.append(5 * math.sin(i / 40.0) + rnd.gauss(0, 1) - (6 if i in crash else 0))
        lev.append(4 * math.cos(i / 30.0) + rnd.gauss(0, 1))
        am.append(10 + 6 * math.sin(i / 25.0) + rnd.gauss(0, 0.5) + (i - 985) * 0.8 * (985 <= i < 1010))
        margin.append(0.3 if 540 <= i < 556 else (0.05 + rnd.gauss(0, 0.05)))
    series = {"spx": spx, "vix": vix, "vix3m": [v * 0.95 + 1.5 for v in vix], "credit": credit, "nfci": nfci, "mmf": mmf,
              "margin_yoy": margin, "spec_net": spec, "lev_net": [None] * 860 + lev[860:], "am_net": [None] * 860 + am[860:]}
    return weeks, series


def test_fridays_and_weekly_last():
    w = B.fridays(date(2026, 12, 7), date(2026, 12, 20))
    assert w == [date(2026, 12, 11), date(2026, 12, 18)]
    assert B.friday_of(date(2026, 12, 13)) == date(2026, 12, 11) and B.friday_of(date(2026, 12, 14)) == date(2026, 12, 18)
    pts = [("2026-12-08", 1.0), ("2026-12-10", 2.0), ("2026-12-16", 3.0)]
    assert B.weekly_last(pts, w) == [2.0, 3.0]
    assert B.weekly_last(pts, w, lag_days=3) == [1.0, 2.0]          # 10th + 3 days lands after Friday the 11th, 16th + 3 after the 18th
    assert B.weekly_last([("2026-11-01", 1.0)], w, max_age_days=10) == [None, None]


def test_percentiles_never_look_ahead():
    xs = list(range(300))
    p = B.pct_rank_trailing(xs)
    assert p[102] is None and p[103] is not None and p[299] > 99
    ys = xs[:200] + [1000] * 100
    assert B.pct_rank_trailing(ys)[150] == B.pct_rank_trailing(xs)[150]   # what came later changes nothing


def test_panel_and_reads():
    weeks, series = market()
    p = B.build_panel(series, weeks)
    flags = [B.read_flags(p, i) for i in range(len(weeks))]
    assert p["fear"][50] is None and p["fear"][400] is not None
    crash_fear = max(p["fear"][565:580])
    calm = B.mean([p["fear"][i] for i in range(300, 500)])
    assert crash_fear >= 80 and calm < 55
    assert any(flags[i].get("panic") for i in range(560, 585))
    assert any(flags[i].get("extreme_fear") for i in range(560, 585))
    assert any(flags[i].get("risk_off") for i in range(570, 600))
    assert sum(1 for i in range(300, 500) if flags[i].get("risk_on")) > 40
    assert "sm_buying_dip" not in flags[500] and "sm_buying_dip" in flags[1000]   # no asset manager data before week 860
    assert any(flags[i].get("sm_buying_dip") for i in range(995, 1012))
    assert all(set(f) <= set(B.READ_IDS) for f in flags)
    for f in flags:
        for v in f.values():
            assert v is None or 0 <= v <= 100


def test_backtest_and_outlook():
    weeks, series = market()
    p = B.build_panel(series, weeks)
    flags = [B.read_flags(p, i) for i in range(len(weeks))]
    prices = {"S&P 500": series["spx"], "Gold": [100 + i * 0.01 for i in range(len(weeks))]}
    bt = B.backtest(weeks, flags, prices)
    assert bt["baseline"]["from"].startswith("1996") and bt["baseline"]["S&P 500"]["w13"]["n"] > 1000
    pan = bt["reads"]["panic"]
    assert pan["episodes"] >= 1 and pan["weeks"] >= pan["episodes"] and list(pan["assets"])[0] == "S&P 500"
    assert set(pan["halves"]) == {"before", "after"} and pan["recent"][0]["from"] >= pan["recent"][-1]["from"]
    assert B.edge_verdict(pan, bt["baseline"]) in ("tailwind", "headwind", "no edge", "too few")
    ana = B.analogs(p, weeks, series["spx"], len(weeks) - 1)
    assert ana and ana["n"] >= 10 and ana["closest"][0]["distance"] <= ana["closest"][-1]["distance"]
    gaps = sorted(weeks.index(date.fromisoformat(c["week"])) for c in ana["closest"])
    assert all(b - a >= 4 for a, b in zip(gaps, gaps[1:]))
    o = B.outlook([r for r in B.READ_IDS if flags[-1].get(r) is not None], bt, ana)
    assert o["verdict"] in ("TAILWIND", "HEADWIND", "NO CLEAR EDGE", "NOT ENOUGH HISTORY")


def test_heat_grids():
    weeks, series = market()
    p = B.build_panel(series, weeks)
    flags = [B.read_flags(p, i) for i in range(len(weeks))]
    g = B.month_grid(weeks, p["mood"])
    assert g[0]["y"] == 1996 and len(g[0]["m"]) == 12 and g[0]["yoy"] is None and g[1]["yoy"] is not None
    ry = B.read_years(weeks, flags)
    assert ry[0]["y"] == 1996 and all(r["sm_buying_dip"] is None for r in ry if r["y"] < 2006)
    st = B.read_strip(weeks, flags, 156)
    assert len(st["weeks"]) == 156 and all(len(v) == 156 for v in st["reads"].values())
    gz = B.gauges_now(p, len(weeks) - 1)
    assert gz[0]["id"] == "vix" and all(0 <= (x["fear"] or 0) <= 100 for x in gz)


def test_episodes_and_forward():
    assert B.episodes([1, 2, 3, 20, 21, 40]) == [[1, 3], [20, 21], [40, 40]]
    assert B.episodes([1, 9]) == [[1, 9]]
    px = [100, 110, 99, 121]
    assert abs(B.forward(px, 0, 3) - 0.21) < 1e-9 and B.forward(px, 2, 3) is None
    assert abs(B.max_drop(px, 0, 3) - (-0.01)) < 1e-9


def test_caution_needs_two_warnings():
    weeks, series = market()
    p = B.build_panel(series, weeks)
    i = 1200
    p["dd"][i] = -0.01
    p["mood"][i] = 85
    p["p_credit_chg13"][i], p["credit_chg13"][i] = 90, 0.2
    p["p_am_chg8"][i] = 50
    p["p_vix_ratio_chg4"][i] = 10
    p["margin_turn"][i] = 0
    assert B.read_flags(p, i)["caution"] is not None and len(B.caution_warnings(p, i)) == 2
    p["p_credit_chg13"][i] = 10
    assert B.read_flags(p, i)["caution"] is None


def test_handler_pieces():
    import lambda_function as L
    assert L.ASSETS[0][0] == "S&P 500"
    old = [("2020-01-01", 10.0), ("2020-01-02", 11.0), ("2020-01-03", 12.0)]
    new = [("2020-01-02", 22.0), ("2020-01-03", 24.0), ("2020-01-06", 26.0)]
    sp = L.splice(old, new)
    assert sp[0] == ("2020-01-01", 10.0) and sp[2] == ("2020-01-03", 12.0) and abs(sp[3][1] - 13.0) < 1e-9
    assert L.splice([], new) == new and L.splice(old, []) == old
    rows = {"138741": [{"report_date_as_yyyy_mm_dd": "2001-01-02T00:00:00.000", "open_interest_all": "100",
                        "noncomm_positions_long_all": "30", "noncomm_positions_short_all": "10"}],
            "13874A": [{"report_date_as_yyyy_mm_dd": "2001-01-02T00:00:00.000", "open_interest_all": "500",
                        "noncomm_positions_long_all": "100", "noncomm_positions_short_all": "200"}]}
    x, y = L.cot_net(rows, "legacy")
    # (20*250 - 100*50) / (100*250 + 500*50) = 0
    assert x == [("2001-01-02", 0.0)] and y == []
    tff = {"13874A": [{"report_date_as_yyyy_mm_dd": "2010-01-05", "open_interest_all": "1000", "lev_money_positions_long": "100",
                       "lev_money_positions_short": "300", "asset_mgr_positions_long": "500", "asset_mgr_positions_short": "100"}]}
    x, y = L.cot_net(tff, "tff")
    assert x == [("2010-01-05", -20.0)] and y == [("2010-01-05", 40.0)]


def test_build_end_to_end():
    import lambda_function as L
    weeks, series = market(n_weeks=1880)
    to_pts = lambda xs: [(w.isoformat(), v) for w, v in zip(weeks, xs) if v is not None]  # noqa: E731
    px = {"S&P 500": to_pts(series["spx"]), "Nasdaq": to_pts([v * 1.1 for v in series["spx"]]),
          "Gold": to_pts([100 + i * 0.05 for i in range(len(weeks))]), "vix": to_pts(series["vix"]), "vix3m": to_pts(series["vix3m"])}
    L.get_json = lambda key, default=None: default
    L.read_prices = lambda cache, log: (px, {k: {"source": "test", "first": v[0][0], "last": v[-1][0], "days": len(v)} for k, v in px.items()})
    L.read_fred = lambda cache, log: ({"credit": to_pts(series["credit"]), "nfci": to_pts(series["nfci"]), "mmf": to_pts(series["mmf"])}, {})
    L.read_cot = lambda cache, log: {"legacy": (to_pts(series["spec_net"]), []), "tff": (to_pts(series["lev_net"]), to_pts(series["am_net"]))}
    L.read_margin = lambda: (to_pts(series["margin_yoy"]), "1997-01", "2026-11")
    L.todays_tells = lambda: {"as_of": None, "tells": [], "note": ""}
    written = {}
    L.put_json = lambda key, doc, cache="", gz=False: written.setdefault(key, doc) and 1
    out = L.lambda_handler({"no_signal": True})
    doc = written[L.DOCUMENT]
    assert out["ok"] and doc["reads"][0]["id"] == "risk_on" and len(doc["reads"]) == len(B.READS)
    assert doc["assets"][0] == "S&P 500" and doc["mood_years"][0]["y"] == 1996
    assert doc["now"]["mood"] is not None and doc["outlook"]["verdict"]
    assert len(written[L.HISTORY]["weeks"]) == len(written[L.HISTORY]["cols"]["mood"])
    import json
    json.dumps(doc, allow_nan=False)


def test_monthly_bars_are_not_taken_for_daily():
    import lambda_function as L
    from datetime import date, timedelta
    d0 = date(2000, 1, 3)
    daily = [((d0 + timedelta(days=i + 2 * (i // 5))).isoformat(), 100.0 + i) for i in range(400)]
    monthly = [("%d-%02d-01" % (2000 + i // 12, i % 12 + 1), 100.0 + i) for i in range(266)]
    assert L.is_daily(daily) and not L.is_daily(monthly) and not L.is_daily(daily[:50])


def test_rougher_when_drops_come_more_often():
    base = {"S&P 500": {"w13": {"avg": 2.3, "up": 68}, "drop13": {"odds10": 13}}}
    e = {"episodes": 20, "assets": {"S&P 500": {"w13": {"avg": 1.9, "up": 64}, "drop13": {"odds10": 28}}}}
    assert B.edge_verdict(e, base) == "rougher"
    e["assets"]["S&P 500"]["drop13"]["odds10"] = 15
    assert B.edge_verdict(e, base) == "no edge"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
