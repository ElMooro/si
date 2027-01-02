"""No network, no AWS."""
import importlib.util, os, sys, types
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "..")


def boot(name):
    sys.path.insert(0, os.path.join(ROOT, "aws/shared"))
    had = sys.modules.get("boto3")
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace())
    try:
        spec = importlib.util.spec_from_file_location("under_test_" + name.replace("-", "_"), os.path.join(ROOT, "aws/lambdas", name, "source/lambda_function.py"))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        if had is None:
            sys.modules.pop("boto3", None)
        else:
            sys.modules["boto3"] = had
    return m



M = boot("justhodl-ipo-pipeline")


def test_funds_are_not_ipos_and_a_reit_is():
    for n in ("NestYield Active Treasury Income ETF", "Tidal Trust II", "Select Sector SPDR Trust", "Leverage Shares MANGOS ETF", "SPDR S&P 500 Buyback ETF"):
        assert M.is_fund({"company": n}), n
    for n in ("Acme Robotics Inc.", "Harbor Real Estate Investment Trust", "Trustmark Holdings", "Northern Trust Corp"):
        assert not M.is_fund({"company": n}), n


def test_one_listing_is_no_boom():
    import json
    held = {}
    M.FMP_KEY = "x"
    M.s3 = types.SimpleNamespace(put_object=lambda **k: held.update(json.loads(k["Body"])))
    M.telegram_alert = lambda t: (_ for _ in ()).throw(AssertionError("no message"))
    M.get_quote = lambda s: {"price": 30.0}
    M.get_ipos_window = lambda a, b: [{"symbol": "AAA", "company": "Alpha Inc", "price": "10", "date": "2026-12-01"}, {"symbol": "MGOL", "company": "Leverage Shares MANGOS ETF", "price": "5", "date": "2026-10-14"}]
    M.lambda_handler({}, None)
    assert held["regime"] == "NO_DATA" and [r["symbol"] for r in held["recent"]] == ["AAA"] and held["n_funds_left_out"] == {"upcoming": 1, "recent": 1}


def test_a_refused_calendar_keeps_the_last_document():
    import json
    m = boot("justhodl-ipo-pipeline")
    m.FMP_KEY = "x"
    m.fmp = lambda path: None
    m.s3 = types.SimpleNamespace(put_object=lambda **k: (_ for _ in ()).throw(AssertionError("nothing is written")))
    out = json.loads(m.lambda_handler({}, None)["body"])
    assert out["ok"] is False and out["kept_last_reading"] is True
