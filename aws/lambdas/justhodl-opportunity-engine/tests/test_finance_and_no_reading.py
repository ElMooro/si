"""Banks are not judged by the Altman score or a cash flow value, and a company without a fair value gets no reading.
No network, no AWS, no key."""
import importlib.util
import pathlib
import sys
import types

ROOT = pathlib.Path(__file__).resolve().parents[4]


def boot():
    sys.path.insert(0, str(ROOT / "aws/shared"))
    had = sys.modules.get("boto3")
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace())
    try:
        spec = importlib.util.spec_from_file_location("opp_under_test", ROOT / "aws/lambdas/justhodl-opportunity-engine/source/lambda_function.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        if had is None:
            sys.modules.pop("boto3", None)
        else:
            sys.modules["boto3"] = had
    return m


M = boot()
W = dict(M.BASE_WEIGHTS)


def stock(**kw):
    s = {"symbol": "ABC", "price": 100.0, "sector": "Technology", "industry": "Software", "dcfFairValue": 400.0, "priceTargetMean": 110.0, "altmanZ": 0.4, "revenueGrowth": 5.0}
    s.update(kw)
    return M.score_stock(s, {"mr_price": 112.0}, None, None, {}, W)


def test_a_bank_is_not_high_risk_for_its_deposits_and_has_no_cash_flow_value():
    bank = stock(symbol="JPM", sector="Financial Services", industry="Banks - Diversified")
    assert bank["verdict"] != "HIGH RISK" and "DCF" not in bank["valuation_methods"]
    assert not any("bankruptcy" in r for r in bank["risks"])
    assert stock()["verdict"] == "HIGH RISK" and "DCF" in stock()["valuation_methods"], "other companies are judged as before"
    card = stock(symbol="V", sector="Financial Services", industry="Financial - Credit Services")
    assert "DCF" in card["valuation_methods"] and card["verdict"] != "HIGH RISK"
    assert "DCF" in stock(symbol="ICE", sector="Financial Services", industry="Financial - Data & Stock Exchanges")["valuation_methods"]


def test_no_fair_value_is_no_reading_and_no_flip():
    r = M.score_stock({"symbol": "TINY", "price": 9.0, "sector": "Technology"}, None, None, None, {}, W)
    assert r["undervalued_pct"] is None and r["verdict"] == "NO READING" and "no reading" in r["bottom_line"]
    assert M.score_stock({"symbol": "TINY", "price": 9.0, "sector": "Technology", "altmanZ": 0.5}, None, None, None, {}, W)["verdict"] == "HIGH RISK"
    ch = M.compute_changes({"all": [{"ticker": "TINY", "verdict": "HOLD / NEUTRAL"}, {"ticker": "B", "verdict": "EXPENSIVE"}]},
                           [r, {"ticker": "B", "verdict": "FAIR VALUE"}])
    assert [f["ticker"] for f in ch["verdict_flips"]] == ["B"]
