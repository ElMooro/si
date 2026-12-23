"""A deal that unwinds is no takeover, and days to earnings belong to the company asked about."""
import importlib.util, sys, types
from datetime import date, timedelta
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None, resource=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
sys.modules.setdefault("managed_secret", types.SimpleNamespace(managed_secret=lambda *a, **k: "x"))
spec = importlib.util.spec_from_file_location("readthrough", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def test_a_deal_that_ends_is_not_a_takeover():
    assert L.classify("Jupiter Neurosciences Slides as Psychiatric Drug Deal Unwinds after acquisition of rights")[0] == "UNCLASSIFIED"
    assert L.classify("Alpha and Beta: merger agreement terminated by both sides")[0] == "UNCLASSIFIED"
    assert L.classify("Alpha to acquire Beta for $2 billion")[0] == "MA"


def test_only_the_company_s_own_date_counts():
    L.FMP = "x"; day = lambda n: (date.today() + timedelta(days=n)).isoformat()
    L.jget = lambda *a, **k: [{"symbol": "OTHER", "date": day(0)}, {"symbol": "COGT", "date": day(58)}, {"symbol": "COGT", "date": day(-30)}]
    assert L.fmp_days_to_earnings("COGT") == ("COGT", 58)
    L.jget = lambda *a, **k: [{"symbol": "OTHER", "date": day(0)}]
    assert L.fmp_days_to_earnings("COGT") == ("COGT", None)
