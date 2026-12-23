import importlib.util, io, json, os, sys
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[3] / "shared"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

DOCS = {"data/vix-curve.json": {"current": {"vix": 17.0, "vix9d": 14.8, "vix3m": 19.9, "vvix": 87, "vvix_vix_ratio": 5.1}},
        "data/vix-curve-history.json": {"series": {"vix": [12, 15, 18, 22, 30]}},
        "data/vrp.json": {"regime": None}, "data/credit-stress.json": {"composite_regime": "RESEARCH_ONLY"}, "data/capitulation.json": {"signal": None},
        "data/eurodollar-plumbing.json": {"severity": "UNQUALIFIED", "composite_score": None},
        "data/dix.json": {"current": {"gex_billions": 4.5}}, "data/vol-regime.json": {"composite_regime": "NORMAL"}}


class S3:
    def __init__(self, docs): self.docs, self.puts = docs, {}
    def get_object(self, Bucket, Key): return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}
    def put_object(self, Bucket, Key, Body, **k): self.puts[Key] = json.loads(Body)


def run(docs):
    import boto3
    s3 = S3(docs)
    with mock.patch.object(boto3, "client", lambda *a, **k: s3):
        spec = importlib.util.spec_from_file_location("radar", HERE.parents[1] / "source" / "lambda_function.py")
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
        for n in ("s3", "S3"):
            if hasattr(m, n): setattr(m, n, s3)
        m.lambda_handler({}, None)
    return s3.puts["data/vol-radar.json"]


def test_a_file_without_a_figure_is_not_an_available_feed():
    d = run(DOCS)
    assert d["inputs"]["feeds_available"] == "3/7" and d["posture"] != "INSUFFICIENT DATA"
    assert d["inputs"]["feeds_without_reading"] == ["volatility premium", "credit stress", "dollar funding", "capitulation"]
    assert "No reading today from volatility premium" in d["radar_note"]


def test_two_feeds_are_not_enough_for_a_posture():
    d = run({k: v for k, v in DOCS.items() if k != "data/dix.json"})
    assert d["posture"] == "INSUFFICIENT DATA" and "only 2 of 7" in d["headline"]
