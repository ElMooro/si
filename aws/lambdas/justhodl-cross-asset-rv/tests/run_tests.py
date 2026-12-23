"""A gap between two markets counts only where one explains the other (2026-12-23)."""
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))


class _Any:
    def __getattr__(self, name):
        return _Any()

    def __call__(self, *a, **k):
        return _Any()


sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: _Any(), resource=lambda *a, **k: _Any())
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "test")
sys.modules.pop("lambda_function", None)
import lambda_function as L  # noqa: E402


class FakeS3:
    def __init__(self):
        self.put = {}

    def get_object(self, **kw):
        raise KeyError(kw.get("Key"))

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(Body)


def run(breakevens):
    import math
    import random
    from datetime import date, timedelta
    rnd = random.Random(4)
    days = [(date(2025, 1, 1) + timedelta(days=i)).isoformat() for i in range(400)]
    vix = [18 + 4 * math.sin(i / 20) for i in range(400)]
    oil = [70 + 8 * math.sin(i / 35) for i in range(400)]
    data = {"VIXCLS": vix, "BAMLH0A0HYM2": [2 + 0.06 * v + rnd.gauss(0, 0.02) for v in vix],
            "T10YIE": breakevens(oil, rnd), "DFII10": oil, "DGS10": oil, "DGS2": vix}
    L.fetch_fred = lambda sid: dict(zip(days, data[sid]))
    L.fetch_fmp = lambda s: dict(zip(days, oil if s == "USO" else [100.0 + rnd.gauss(0, 1) for _ in days]))
    L.s3 = FakeS3()
    L.lambda_handler({}, None)
    return L.s3.put["data/cross-asset-rv.json"]


def test_a_gap_without_a_link_is_no_dislocation_and_no_trade():
    doc = run(lambda oil, rnd: [2.3 + rnd.gauss(0, 0.03) for _ in oil[:-1]] + [1.9])
    r = {x["key"]: x for x in doc["relationships"]}["breakevens_vs_oil"]
    assert r["abs_z"] > 2 and r["fit_r2"] < 0.2
    assert r["state"] == "NO_LINK" and r["trade"] is None and "says nothing" in r["read"]
    assert all(x["key"] != "breakevens_vs_oil" for x in doc["dislocations"])
    assert doc["n_no_link"] >= 1


def test_a_gap_with_a_link_still_counts():
    doc = run(lambda oil, rnd: [1 + 0.02 * o + rnd.gauss(0, 0.01) for o in oil[:-1]] + [1.9])
    r = {x["key"]: x for x in doc["relationships"]}["breakevens_vs_oil"]
    assert r["fit_r2"] > 0.2 and r["state"] == "DISLOCATED" and r["trade"]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
