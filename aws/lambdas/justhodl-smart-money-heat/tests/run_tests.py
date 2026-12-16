"""Tests for justhodl-smart-money-heat. Run: python run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import smh_build as B  # noqa: E402


def etf(t, n, cls, cat, focus, aum, w1=0, w5=0, w20=0, w60=0, score=0, lev=None, bear=None):
    return {"t": t, "n": n, "cls": cls, "cat": cat, "focus": focus, "aum": aum, "w1": w1, "w5": w5, "w20": w20,
            "w60": w60, "score": score, "lev": lev, "bear": bear, "p20": 100.0 * w20 / aum}


def test_buckets():
    assert B.bucket("Equity", "Size and Style", "Large Cap", "SPDR S&P 500 ETF Trust", "SPY") == ("Stocks", "S&P 500 funds")
    assert B.bucket("Fixed Income", "U.S. Government", "Treasury", "iShares 0-3 Month Treasury Bond ETF", "SGOV") == ("Money market", "T-bill and cash funds")
    assert B.bucket("Fixed Income", "U.S. Government", "Treasury", "iShares 20+ Year Treasury Bond ETF", "TLT") == ("Bonds", "Treasuries")
    assert B.bucket("Fixed Income", "Corporate", "High Yield", "iShares iBoxx $ High Yield", "HYG") == ("Bonds", "High yield and loans")
    assert B.bucket("Currency", "Alternative Currency", "Cryptocurrency", "iShares Bitcoin Trust ETF", "IBIT") == ("Crypto", "Bitcoin")
    assert B.bucket("Commodities", "Precious Metals", "Gold", "SPDR Gold Shares", "GLD") == ("Gold and metals", "Gold")
    assert B.bucket("Commodities", "Energy", "Crude Oil", "United States Oil Fund", "USO") == ("Commodities", "Oil, gas and energy")
    assert B.bucket("Equity", "Sector", "Information Technology", "Technology Select Sector SPDR", "XLK") == ("Stocks", "Sector: Information Technology")
    assert B.bucket("Equity", "Size and Style", "Large Cap", "Vanguard FTSE Developed Markets ETF", "VEA") == ("Stocks", "International and emerging")
    assert B.bucket("Equity", "Size and Style", "Large Cap", "ProShares UltraPro QQQ", "TQQQ", lev=True) is None


def sample():
    return [etf("SPY", "SPDR S&P 500 ETF Trust", "Equity", "Size and Style", "Large Cap", 700e9, w5=-14e9, w20=-10e9, w60=11e9, score=-68),
            etf("QQQ", "Invesco QQQ", "Equity", "Size and Style", "Large Cap", 400e9, w5=-2e9, w20=-4e9, w60=3e9, score=-20),
            etf("SGOV", "iShares 0-3 Month Treasury Bond ETF", "Fixed Income", "U.S. Government", "Treasury", 125e9, w5=2e9, w20=7.6e9, w60=14e9, score=79),
            etf("TLT", "iShares 20+ Year Treasury Bond ETF", "Fixed Income", "U.S. Government", "Treasury", 51e9, w5=0.8e9, w20=3.5e9, w60=-1e9, score=56),
            etf("IBIT", "iShares Bitcoin Trust ETF", "Currency", "Alternative Currency", "Cryptocurrency", 33e9, w5=0.04e9, w20=-4.3e9, w60=-4e9, score=-38),
            etf("GLD", "SPDR Gold Shares", "Commodities", "Precious Metals", "Gold", 121e9, w5=-0.7e9, w20=-1.8e9, w60=-3.4e9, score=-26)]


def test_flows_and_risk_off_when_cash_takes_the_money():
    rows = B.flows_by_bucket(sample())
    assert rows[0]["bucket"] == "S&P 500 funds" and rows[0]["top"] == ["SPY"]
    groups = B.groups_from(rows)
    assert [g["group"] for g in groups][:3] == ["Stocks", "Bonds", "Money market"]
    risk = {r["w"]: r for r in B.risk_read(groups)}
    assert risk["w20"]["verdict"] == "RISK OFF" and risk["w20"]["score"] < -25
    assert risk["w60"]["usd"]["Money market"] == 14e9


def test_tilts_to_risk_on_when_stock_funds_take_it():
    s = [etf("SPY", "SPDR S&P 500 ETF Trust", "Equity", "Size and Style", "Large Cap", 700e9, w20=30e9, w5=8e9, w60=60e9, w1=1e9),
         etf("SGOV", "iShares 0-3 Month Treasury Bond ETF", "Fixed Income", "U.S. Government", "Treasury", 125e9, w20=-3e9, w5=-1e9, w60=-2e9, w1=-0.2e9)]
    risk = {r["w"]: r for r in B.risk_read(B.groups_from(B.flows_by_bucket(s)))}
    assert risk["w20"]["verdict"] == "RISK ON" and risk["w1"]["verdict"] == "RISK ON"
    assert risk["w20"]["stocks_share"] == round(100 * 30 / 33, 1) and risk["w20"]["basis"].startswith("against fund sizes")
    past = {"w20": [risk["w20"]["tilt"] + d for d in (-20, -10, 0, 10, 20) * 9]}
    again = {r["w"]: r for r in B.risk_read(B.groups_from(B.flows_by_bucket(s)), past)}
    assert again["w20"]["verdict"] == "BALANCED" and again["w20"]["basis"] == "against its own last 45 days"


def test_crowding_compares_shares_of_managers():
    rows = [{"t": "NVDA", "n": "NVIDIA", "etf": False, "h": 6057, "hb": 6030, "new": 184},
            {"t": "AAPL", "n": "Apple", "etf": False, "h": 6186, "hb": 6200},
            {"t": "SPY", "n": "SPDR S&P 500", "etf": True, "h": 4681, "hb": 4600}]
    c = B.crowding(rows, 8908, 8970, 8024, {"NVDA": 5250}, False)
    assert [x["t"] for x in c] == ["AAPL", "NVDA"]
    nv = c[1]
    assert nv["pct"] == 68.0 and nv["dq"] == round(68.0 - 67.22, 2) and nv["dy"] == round(68.0 - 65.43, 2)
    assert c[0]["dy"] is None
    assert B.year_back(["2025-06-30", "2025-09-30", "2025-12-31", "2026-03-31", "2026-06-30", "2026-09-30"], "2026-09-30") == "2025-09-30"


def test_boards_need_buying_to_last_for_accumulation():
    stocks = [{"t": "A", "score": 60, "prev_score": 55, "mcap": 1e12},
              {"t": "B", "score": 60, "prev_score": -5, "mcap": 5e11},
              {"t": "C", "score": -70, "prev_score": -60, "mcap": 2e11},
              {"t": "D", "score": 30, "prev_score": 28, "mcap": 1e11}]
    inst = {"A": {"net": 5e9, "h": 100, "hb": 90, "new": 5}, "B": {"net": 1e9}, "C": {"net": -2e9, "h": 80, "hb": 90}, "D": {"net": -1e9}}
    b = B.stock_boards(stocks, inst, {})
    assert [x["t"] for x in b["buying"]] == ["A", "B", "D"]
    assert [x["t"] for x in b["accumulating"]] == ["A"]          # D bought but managers sold over the quarter
    assert [x["t"] for x in b["starting"]] == ["B"]
    assert [x["t"] for x in b["distributing"]] == ["C"] and [x["t"] for x in b["selling"]] == ["C"]
    hist = {"B": [["2026-12-%02d" % d, 40] for d in range(1, 12)] + [["2026-12-12", 60]]}
    assert [x["t"] for x in B.stock_boards(stocks, inst, hist)["starting"]] == []   # it has bought for weeks
    small = [dict(stocks[0], t="TINY", mcap=5e8)] + stocks
    assert "TINY" not in [x["t"] for x in B.stock_boards(small, inst, {})["buying"]]   # no microcaps
    assert [x["t"] for x in B.stock_boards(stocks, inst, {}, sp={"D"})["buying"]] == ["D", "A", "B"]   # S&P 500 first


def test_fund_boards_and_starting_inflows():
    e = sample() + [etf("BND", "Vanguard Total Bond", "Fixed Income", "Broad Debt", "Investment Grade", 140e9, w5=1e9, w20=2e9, w60=-1e9, score=30)]
    b = B.etf_boards(e, {})
    assert [x["t"] for x in b["accumulating"]] == ["SGOV"]
    assert {x["t"] for x in b["distributing"]} == {"GLD"}
    assert [x["t"] for x in b["starting"]] == ["BND", "TLT"]   # largest first


def test_z1_years_and_tilt():
    q = lambda y, v: [("%d-%02d-01" % (y, m), v) for m in (1, 4, 7, 10)]   # noqa: E731
    series = {"mmf_flow": q(1995, 100e3) + q(1996, 200e3) + q(1997, -50e3) + [("1998-01-01", 80e3)],
              "mmf_level": [("1995-10-01", 1000e3), ("1996-10-01", 1200e3), ("1997-10-01", 1150e3)],
              "mf_stocks_flow": q(1996, 150e3) + q(1997, 300e3), "mf_stocks_level": [("1995-10-01", 2000e3), ("1996-10-01", 2500e3)],
              "mf_bonds_flow": q(1996, 20e3) + q(1997, 40e3)}
    rows = {r["cls"]: r for r in B.z1_years(series)}
    mm = {c["y"]: c for c in rows["Money market funds"]["years"]}
    assert mm[1996]["flow_b"] == 200.0 and mm[1996]["pct"] == 20.0 and mm[1997]["yoy_b"] == -250.0
    assert mm[1998]["quarters"] == 1 and mm[1998]["flow_b"] == 80.0
    tilt = {c["y"]: c for c in rows["Risk tilt (stocks minus cash and bonds)"]["years"]}
    assert tilt[1996]["verdict"] == "RISK OFF" and tilt[1997]["verdict"] == "RISK ON" and tilt[1997]["flow_b"] == 310.0
    assert B.z1_quarters(series)[0]["q"][-1] == {"d": "1998-01-01", "flow_b": 80.0}


def test_money_fund_months_and_history_kept():
    h = [{"month": "2025-10", "net_assets": 7e12}, {"month": "2026-09", "net_assets": 8.9e12}, {"month": "2026-10", "net_assets": 9.06e12}]
    m = B.monthly_changes(h)
    assert m[-1]["chg_b"] == 160.0 and m[-1]["yoy_pct"] == round(100 * (9.06 / 7 - 1), 2)
    hist = B.keep_history({}, "2026-12-14", {"A": 5})
    B.keep_history(hist, "2026-12-14", {"A": 7})
    B.keep_history(hist, "2026-12-15", {"A": 9, "B": None}, days=1)
    assert hist == {"A": [["2026-12-15", 9]]}


def test_whole_run_in_memory():
    import lambda_function as L
    store = {
        "data/stock-order.json": {"leaders": ["NVDA", "AAPL"]},
        "data/etf-holdings/f/SPY.json": {"holdings": {"columns": ["ticker", "what_the_line_is"], "rows": [["NVDA", "US stocks"], ["AAPL", "US stocks"]]}},
        "data/institutions.json": {"period": "2026-09-30", "prior": "2026-06-30", "quarters": [
            {"period": p, "filers": f} for p, f in (("2025-09-30", 8024), ("2025-12-31", 8625), ("2026-03-31", 8871), ("2026-06-30", 8970), ("2026-09-30", 8908))]},
        "data/institutions/stocks.json": {"columns": ["t", "n", "etf", "h", "hb", "new", "net", "val"], "rows": [
            ["NVDA", "NVIDIA", False, 6057, 6030, 184, 15e9, 3.7e12], ["AAPL", "Apple", False, 6186, 6200, 100, -2e9, 3.9e12],
            ["SPY", "SPDR S&P 500 ETF Trust", True, 4681, 4600, 200, -21e9, 6e11], ["SGOV", "iShares 0-3 Month", True, 1438, 1330, 198, 2.9e9, 2.4e10]]},
        "data/institutions/t/NVDA.json": {"quarters": [["2025-09-30", 5250], ["2026-09-30", 6057]]},
        "data/smart-money-footprints/stocks.json": {"as_of": "2026-12-14", "columns": ["t", "n", "sec", "mcap", "score", "prev_score", "verdict"],
                                                    "rows": [["NVDA", "NVIDIA", "Technology", 5e12, 40, 35, "BUYING"], ["AAPL", "Apple", "Technology", 4.8e12, -30, -25, "SELLING"]]},
        "data/smart-money-footprints/etfs.json": {"columns": list(sample()[0].keys()), "rows": [list(e.values()) for e in sample()]},
        "data/smart-money-footprints/assets.json": {"markets": [{"id": "gold", "name": "Gold", "cls": "metals", "score": -13, "legs": {"positioning": {"s": -0.1, "why": "x"}}},
                                                                {"id": "sp500", "name": "S&P 500", "cls": "stocks", "score": -10, "legs": {}}], "cot_date": "2026-12-08"},
        "data/etf-holdings/stocks.json": {"columns": ["t", "n", "sec", "funds", "val", "net"], "rows": [["AAPL", "Apple", "Technology", 749, 5.6e11, 1.5e8]]},
        "data/ici-flows.json": {"mmf": {"date": "2026-12-09", "total_b": 8090.8, "history": [{"date": "2026-12-02", "value": 8075.6}]},
                                "long_term": {"classes": {"bond": {"date": "2026-12-02", "latest_w_m": -10230.0}}}},
        "data/sec-money-funds.json": {"month": "2026-10", "history": [{"month": "2026-09", "net_assets": 8.9e12}, {"month": "2026-10", "net_assets": 9.06e12}]},
    }
    written = {}
    L.get_json = lambda k, d=None: store.get(k, d)
    L.put_json = lambda k, doc, cache=None: written.__setitem__(k, doc) or 1
    L.fred_key = lambda: ""
    L.time.sleep = lambda s: None
    q = lambda y, v: [("%d-%02d-01" % (y, m), v) for m in (1, 4, 7, 10)]   # noqa: E731
    L.fred = lambda sid, key, log: q(1996, 1000.0) + q(1997, 2000.0) if "FA" in sid else ([("1996-10-01", 50000.0)] if sid.startswith(("BOGZ1FL", "MMM")) else [])
    out = L.lambda_handler({})
    doc = written["data/smart-money-heat.json"]
    assert out["ok"] and doc["crowd"]["stocks"][0]["t"] == "AAPL" and doc["crowd"]["stocks"][1]["dy"] == round(68.0 - 65.43, 2)
    assert doc["crowd"]["etfs"][0]["group"] == "Stocks" and doc["crowd"]["etfs"][1]["group"] == "Money market"
    assert doc["crowd"]["stocks"][0]["sp"] is True and doc["crowd"]["grid"]["quarters"][0] == "2025-09-30"
    assert doc["markets"][0]["id"] == "sp500" and doc["risk"][2]["verdict"] == "RISK OFF"
    assert doc["buckets"][0]["bucket"] == "S&P 500 funds"
    assert [r["cls"] for r in doc["flows_years"]][:3] == ["Money market funds", "Bond funds", "Stock funds"]
    assert written["data/smart-money-heat/history.json"]["ici_weeks"][-1]["bond_flow_b"] == -10.23
    assert written["data/smart-money-heat/_state.json"]["scores"]["NVDA"] == [["2026-12-14", 40]]
    assert doc["boards"]["stocks"]["buying"][0]["t"] == "NVDA" and doc["mmf"]["monthly"][-1]["chg_b"] == 160.0


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
