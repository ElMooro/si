"""The brief states what was measured: StockTwits tags, news pace, and no reading where there is none."""
import sys, types
from pathlib import Path
for name in ("boto3",):
    sys.modules.setdefault(name, types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
import importlib.util
spec = importlib.util.spec_from_file_location("hot_digest", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)

STWT = {"trending_equities": ["CMPS", "MP"], "sentiment": {"CMPS": {"n_msgs": 30, "bullish": 10, "bearish": 0, "bull_pct": 100.0}}}
BUZZ = {"all_results": [{"ticker": "VXUS", "score": 47.0, "composite_velocity": 1.88}, {"ticker": "JPM", "score": 20.0, "composite_velocity": 0.9}]}


def test_measured_fields_reach_the_names():
    rows = {h["ticker"]: h for h in L.build_hot_list({}, STWT, BUZZ)}
    assert rows["CMPS"]["bull_pct"] == 100.0 and rows["CMPS"]["tagged"]["bullish"] == 10
    assert rows["VXUS"]["velocity"] == 1.88 and rows["VXUS"]["score"] == 4.7 and rows["JPM"]["score"] == 2.0
    assert rows["MP"]["bull_pct"] is None


def test_brief_says_what_is_known():
    rows = {h["ticker"]: h for h in L.build_hot_list({}, STWT, BUZZ)}
    a, b = L._fallback_brief(rows["CMPS"], set()), L._fallback_brief(rows["MP"], set())
    assert "number 1 on StockTwits" in a["why_hot"] and a["bull"] == "10 of 10 marked StockTwits messages bullish" and a["net"] == "crowd bullish"
    assert b["bull"] == "nothing measured" and b["net"] == "watch"


def test_no_reading_is_said_once_and_without_none():
    docs = {"data/stocktwits.json": STWT, "data/buzz-velocity.json": BUZZ}; out = {}
    L._read = lambda k: docs.get(k)
    L.analyst_pass = lambda *a: {}
    L.s3 = types.SimpleNamespace(put_object=lambda **k: out.update(k))
    L.lambda_handler({"email": False}, None)
    doc = __import__("json").loads(out["Body"])
    assert "None" not in doc["market_context"] and doc["market_read"].startswith("No reading")
    assert "None" not in L.render_email_html(doc)
