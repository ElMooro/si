"""The report reads the one graded record and the calibrator's own file; no network, no AWS."""
import importlib.util
import io
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "shared"))


def load(name, items=(), objects=None):
    class S3:
        def __init__(self): self.objects = dict(objects or {})
        def get_object(self, Bucket, Key): return {"Body": io.BytesIO(self.objects[Key])}
        def put_object(self, Bucket, Key, Body, **kw): self.objects[Key] = Body
    s3 = S3()
    boto = types.ModuleType("boto3")
    boto.client = lambda *a, **k: s3
    boto.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: types.SimpleNamespace(scan=lambda **kw: {"Items": list(items)}))
    sys.modules["boto3"] = boto
    secret = types.ModuleType("managed_secret"); secret.managed_secret = lambda *a, **k: ""
    sys.modules["managed_secret"] = secret
    spec = importlib.util.spec_from_file_location(name, HERE.parent / "source/lambda_function.py")
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m, s3


CARD = {"generated_at": "2026-12-23T10:32:46+00:00", "n_outcomes_scanned": 400, "outcome_source": {"signals_scanned": 216797}, "scorecard": [
    {"signal_type": "a", "n_total": 40, "n_neutral": 10, "n_scored": 28, "hits": 14, "same_record_as": ["b"], "is_copy_of": None,
     "by_window": {"day_7": {"n": 14, "hit_rate": 0.286}, "day_30": {"n": 14, "hit_rate": 0.714}}, "checked_lately": {"30": {"n": 4, "hit_rate": 0.25}}},
    {"signal_type": "none", "n_total": 5, "n_neutral": 5, "n_scored": 0, "hits": 0}]}


def test_rows_and_counts_come_from_the_scorecard():
    ka = types.ModuleType("ka_aliases"); ka.add_ka_aliases = lambda d: d
    sys.modules.setdefault("ka_aliases", ka)
    g = types.ModuleType("graded_signals"); g.wrap = lambda t: t
    sys.modules["graded_signals"] = g
    weights = {"generated_at": "2026-12-22T22:05:51+00:00", "weights": {"a": 0.9}, "accuracy_by_type": {"a": {"accuracy": 0.5, "n": 30}, "c": {"accuracy": 0.5, "n": 3}}}
    m, s3 = load("rb", objects={"data/signal-scorecard.json": json.dumps(CARD).encode(), "calibration/weights.json": json.dumps(weights).encode()})
    m.compute_morning_archive = lambda *a, **k: []
    m.lambda_handler({}, None)
    d = json.loads(s3.objects["reports/scorecard.json"])
    r = d["signal_scorecard"][0]
    assert len(d["signal_scorecard"]) == 1 and (r["total"], r["scored"], r["correct"], r["hit_rate"]) == (30, 28, 14, 0.5)
    assert r["by_horizon"]["7"]["correct"] == 4 and r["by_horizon"]["30"]["correct"] == 10 and r["trend_30d"] == 0.25 and r["trend_90d"] is None
    assert r["calibrator_weight"] == 0.9 and r["same_record_as"] == ["b"]
    assert d["meta"]["scored_outcomes"] == 28 and d["meta"]["signals_total"] == 216797
    assert d["meta"]["n_calibrated_signals"] == 1 and d["meta"]["is_meaningful"] is True


def test_no_graded_record_leaves_the_last_report_in_place():
    m, s3 = load("rb")
    try:
        m.lambda_handler({}, None); raise AssertionError("published without a record")
    except RuntimeError:
        assert "reports/scorecard.json" not in s3.objects


if __name__ == "__main__":
    for n, f in sorted(globals().items()):
        if n.startswith("test_") and callable(f):
            f(); print("ok", n)
