"""The anchor and the bond legs are read from where the feeds keep them today (2026-12-23)."""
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


def test_the_ig_spread_sets_the_anchor():
    docs = {"data/credit-stress.json": {}, "data/systemic-stress.json": {
                "composite": {"score_0_100": 67.4, "regime": "ELEVATED"},
                "systemic_stress": {"euro_area": {"value": 0.01471, "percentile": 22.4}}},
            "data/cds-proxy.json": {"composite_credit_risk": 15, "regime": "CALM", "corporate": {
                "ig_oas": {"oas_pct": 0.96}, "hy_oas": {"oas_pct": 3.57}}},
            "data/canary-grid.json": {"early_warning_level": 44.2, "band": "ELEVATED"}, "data/bank-stress.json": {"regime": "X"}}
    L.s3 = FakeS3(docs)
    L.fred_latest = lambda s: 4.0
    L.time.sleep = lambda s: None
    dds = {}

    def price(tk, nm, group, r):
        dds[tk] = 1.0 if tk in ("F", "GM") else 2.6 + len(dds) * 0.01
        return {"ticker": tk, "name": nm, "group": group, "distance_to_default": dds[tk], "synthetic_cds_bp": 300.0,
                "market_cap_usd_bn": 1, "total_debt_usd_bn": 1, "default_prob_5y_pct": 1}, None
    L.price_name = price
    L.lambda_handler({}, None)
    d = L.s3.put[L.OUT_KEY]
    cal = d["single_name_cds"]["calibration"]
    assert cal["ig_oas_pct"] == 0.96 and cal["bank_anchor_bp"] == 53.0 and cal["corporate_anchor_bp"] == 45.7
    assert d["global_bond_stress"]["hy_oas"] == 3.57 and d["global_bond_stress"]["ig_oas"] == 0.96
    assert d["canary_alarms"]["score"] == 44.2 and d["canary_alarms"]["state"] == "ELEVATED"
    corp = {x["ticker"]: x for x in d["single_name_cds"]["corporates"]}
    assert corp["F"]["at_tilt_cap"] and not corp["AAPL"]["at_tilt_cap"]
    detail = [a["detail"] for a in d["alarm_board"]["alarms"] if a["signal"] == "Systemic stress elevated"][0]
    assert "0.015" in detail and "CISS composite" not in detail


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
