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



M = boot("justhodl-fundamentals-engine")


def row(dcf, geo=None):
    M.fmp_get = lambda path, params=None, **k: {"discounted-cash-flow": [{"price": 2.44, "dcf": dcf}], "financial-scores": [{"altmanZScore": -5.66, "piotroskiScore": 2}],
                                                "revenue-geographic-segmentation": [{"data": geo or {}}]}.get(path)
    return M.analyse("IVF")


def test_a_worth_below_zero_is_no_value():
    r = row(-316.6)
    assert r["ok"] and r["dcf"] is None and r["dcf_gap_pct"] is None and r["valuation_label"] is None and r["dcf_model_raw"] == -316.6 and "below zero" in r["dcf_note"]
    r = row(3.0)
    assert r["dcf"] == 3.0 and r["valuation_label"] == "UNDERVALUED" and r["dcf_note"] is None


def test_a_business_segment_is_not_a_region():
    r = row(3.0, {"Real Estate Operations Segment": 90.0, "UNITED STATES": 60.0, "Europe": 20.0})
    assert r["top_region"] == "UNITED STATES" and r["top_region_pct"] == 75.0
