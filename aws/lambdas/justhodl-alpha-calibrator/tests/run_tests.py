"""A factor whose scores came before worse returns is not raised; overlapping holds have no drawdown (2026-12-23)."""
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


CUR = {"quality": 0.16, "growth": 0.17, "momentum": 0.14, "smart_money": 0.16, "sentiment": 0.10, "analysts": 0.08,
       "insiders": 0.11, "options_flow": 0.08}
IMPLIED = {"quality": 0.18, "growth": 0.0, "momentum": 0.04, "smart_money": 0.48, "sentiment": 0.0, "analysts": 0.0,
           "insiders": 0.30, "options_flow": 0.0}


def test_a_wrong_way_factor_is_never_raised():
    ic = {"insiders": {"30d": {"ic": -0.0871, "significant_05": True}}, "quality": {"30d": {"ic": -0.04, "significant_05": False}}}
    before, _, _ = L.compute_proposed_weights(CUR, {"data_implied_weights": IMPLIED}, 453)
    after, deltas, g = L.compute_proposed_weights(CUR, {"data_implied_weights": IMPLIED}, 453, ic)
    assert before["insiders"] > 0.14
    assert after["insiders"] == 0.11 and deltas["insiders"] == 0 and g["not_raised_wrong_way_30d"] == ["insiders"]
    assert after["quality"] > 0.16 and abs(sum(after.values()) - 1) < 0.001


def test_overlapping_holds_have_no_drawdown():
    calls = [{"strategy": "X", "call_date": "2026-10-%02d" % (i % 28 + 1), "outcome_30d": {"return_pct": r}}
             for i, r in enumerate([-12.0, 5.0, -30.0, 8.0] * 30)]
    s = L.analyze_strategy("X", calls, {})
    assert s["max_drawdown_pct"] is None and "overlap" in s["max_drawdown_note"] and s["worst_pick_30d_pct"] == -30.0


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
