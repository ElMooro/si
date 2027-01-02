"""Best calls made money, worst calls lost it; no network, no AWS."""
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


def test_four_losses_are_not_the_best_calls():
    cond = types.ModuleType("boto3.dynamodb.conditions"); cond.Key = cond.Attr = object
    sys.modules["boto3.dynamodb"] = types.ModuleType("boto3.dynamodb"); sys.modules["boto3.dynamodb.conditions"] = cond
    m, _ = load("te")
    m.days_since = lambda d: 40
    call = lambda r: {"symbol": "MU", "strategy": "REGIME_PICK", "call_date": "2026-11-02", "call_timestamp": "x", "outcome_30d": {"return_pct": r}}
    doc = m.build_journal_sidecar([call(r) for r in (-23, -26, -28, -30)])
    assert doc["best_calls_60d"] == [] and [c["outcome_30d"]["return_pct"] for c in doc["worst_calls_60d"]] == [-30, -28, -26, -23]
    doc = m.build_journal_sidecar([call(r) for r in (5, 2, -3)])
    assert len(doc["best_calls_60d"]) == 2 and len(doc["worst_calls_60d"]) == 1


if __name__ == "__main__":
    for n, f in sorted(globals().items()):
        if n.startswith("test_") and callable(f):
            f(); print("ok", n)
