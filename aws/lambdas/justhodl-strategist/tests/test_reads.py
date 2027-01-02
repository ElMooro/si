"""A direction needs a stated verdict or a score with a known good side; the strategist never hears itself."""
import importlib.util, io, json, sys, types
from datetime import datetime, timezone
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("strategist", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def side(doc):
    r = L.extract(doc)
    return None if r is None else r["direction"]


def test_words_inside_a_headline_take_no_side():
    assert not side({"headline": "Taiwan's hardware chain billed NT$4,457b in November, growth slowing from October"})
    assert side({"headline": "SNB: NEUTRAL. Franc safe-haven pressure and risk-off flows are contained"}) == 0
    assert side({"headline": "Risk off. Disinflation with growth steady keeps the desk careful today"}) == -1
    assert side({"headline": "Trend regime: BROAD TREND (71% of the universe is above its average)"}) == 1


def test_numbers_need_a_good_side():
    assert side({"percentile": 57.7}) == 0                     # bond volatility above its middle is not good news
    assert side({"composite": 24.6}) == 0                      # a -100..100 scale, once read as 0..100
    assert side({"master_crisis_score": 80}) == -1 and side({"risk_regime_score": 80}) == 1


def test_own_last_verdict_is_left_out():
    now = datetime.now(timezone.utc)
    docs = {"data/engine-manifest.json": {"engines": [{"engine": "justhodl-strategist", "keys": ["data/strategist.json"]},
                                                       {"engine": "justhodl-x", "keys": ["data/x.json"]}]},
            "data/strategist.json": {"fleet": {"consensus": "RISK-OFF"}}, "data/x.json": {"regime": "RISK_ON"}}
    put = {}

    class S3:
        def get_object(self, Bucket, Key):
            if Key not in docs: raise KeyError(Key)
            return {"Body": io.BytesIO(json.dumps(docs[Key]).encode()), "LastModified": now}
        def put_object(self, **k): put[k["Key"]] = json.loads(k["Body"])
    L.S3 = S3()
    L.lambda_handler({}, None)
    out = put["data/strategist.json"]
    assert [r["engine"] for r in out["loudest_engines"]] == ["x"] and out["fleet"]["n_negative"] == 0
