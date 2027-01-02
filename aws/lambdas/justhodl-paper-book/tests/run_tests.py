"""Days on which the market did not move are not trading days; no network, no AWS."""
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


def test_weekend_rows_are_not_trading_days():
    m, _ = load("pb")
    h = [{"date": "2026-06-%02d" % (19 + i), "nav": n, "bench": b} for i, (n, b) in enumerate([(100, 100), (101, 101), (101, 101), (101, 101), (102, 103)])]
    assert [r["date"] for r in m.trading_rows(h)] == ["2026-06-19", "2026-06-20", "2026-06-23"] and m.trading_rows([]) == []


if __name__ == "__main__":
    for n, f in sorted(globals().items()):
        if n.startswith("test_") and callable(f):
            f(); print("ok", n)
