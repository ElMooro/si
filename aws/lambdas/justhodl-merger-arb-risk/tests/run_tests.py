"""An unknown loss is not a loss of zero, and no reading is not GREEN (2026-12-23)."""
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
    def __init__(self, docs):
        self.docs, self.put = docs, {}

    def get_object(self, Bucket=None, Key=None):
        import io
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(Body)


def run(deals):
    book = [{"symbol": t, "name": t, "net_pct": 3, "desks": {"Merger-Arb Desk": pos}} for t, pos, _, _ in deals]
    L.s3 = FakeS3({L.FIRM_KEY: {"equity_book": book}, L.ARB_KEY: {"all_priced": [
        {"target": t, "gross_spread_pct": sp, "downside_to_unaffected_pct": dn, "deal_risk": 30} for t, _, sp, dn in deals]}})
    L.lambda_handler({}, None)
    return L.s3.put[L.OUT_KEY]


def test_mostly_unmeasured_has_no_posture():
    d = run([("HHS", 3.1, 13.4, 0.9), ("D", 2.6, 2.0, 3.5), ("LITE", 0.2, 5.0, -12.9)])
    p = {x["symbol"]: x for x in d["positions"]}
    assert p["HHS"]["break_loss_pct"] is None and p["HHS"]["implied_break_prob"] is None and p["HHS"]["break_loss_note"]
    assert p["LITE"]["break_loss_pct"] == -0.026 and p["LITE"]["implied_break_prob"] == 0.279
    assert d["posture"] == "UNKNOWN" and d["summary"]["cluster_break_pct"] is None
    assert d["summary"]["cluster_break_measured_pct"] == -0.03 and "No reading" in d["headline"]
    assert d["summary"]["model_expected_pct"] is None


def test_mostly_measured_keeps_its_posture():
    d = run([("A", 30.0, 3.0, -30.0), ("B", 5.0, 3.0, 2.0)])
    assert d["posture"] == "AMBER" and d["summary"]["cluster_break_pct"] == -9.0
    assert d["summary"]["break_loss_measured_share_pct"] == 85.7


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
