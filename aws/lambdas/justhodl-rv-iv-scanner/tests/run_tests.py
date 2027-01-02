"""A verdict needs both rulers, and three stocks are not the index (2026-12-23)."""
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
sys.modules["botocore"] = types.ModuleType("botocore")
sys.modules["botocore.exceptions"] = types.SimpleNamespace(ClientError=Exception)
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "test")
sys.modules.pop("lambda_function", None)
import lambda_function as L  # noqa: E402


import random


def bars(gap, rng):
    rnd, p, out = random.Random(5), 100.0, []
    for i in range(25):
        o = p * (1 + rnd.gauss(0, gap))
        c = o * (1 + rnd.gauss(0, rng / 3))
        out.append({"date": "d%02d" % i, "o": o, "h": max(o, c) * (1 + rng / 2), "l": min(o, c) * (1 - rng / 2), "c": c})
        p = c
    return out[::-1]


def run(vix, gap, rng, bars_ok=True):
    put = {}
    L.s3 = type("S", (), {"put_object": lambda self, **k: put.update(json.loads(k["Body"]))})()
    L.telegram = lambda m: None
    L.fred_latest = lambda s: {"value": vix if s == "VIXCLS" else 30.0, "date": "2026-12-22"}
    L.fmp_ohlc = lambda t, n=30: bars(gap, rng) if bars_ok else []
    L.main_run()
    return put


def test_the_two_rulers_disagree():
    d = run(17.0, 0.02, 0.008)
    s = d["summary"]
    assert s["vrp_spy_vol_pts"] < -2 < s["vrp_spy_parkinson_vol_pts"], s
    assert d["state"] == "NORMAL" and "do not agree" in d["state_note"] and "No active" in d["recommended_trade"]["primary"]["instrument"]
    assert not d["trigger_conditions"][1]["satisfied"] and d["signal_strength"] == 0


def test_both_agree():
    assert run(12.0, 0.02, 0.03)["state"] == "VRP_CHEAP" and run(60.0, 0.002, 0.004)["state"] == "VRP_RICH"


def test_three_stocks_are_not_the_index():
    d = run(17.0, 0.02, 0.008)
    assert d["summary"]["implied_basket_correlation"] is None and d["summary"]["dispersion_gap"] is None
    assert "too small" in d["summary"]["implied_correlation_note"] and d["summary"]["realized_basket_correlation"] is not None
    assert all(x["expected_return_pct"] is None for x in d["forward_expectations"].values())


def test_no_prices_is_no_reading():
    d = run(17.0, 0, 0, bars_ok=False)
    assert d["state"] == "NO_READING" and "No reading" in d["why_now_explainer"]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
