"""The trade text says what the engine's own table says (2026-12-23)."""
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


def eps(week, two=None):
    return [{"fwd_1w_pct": a, "fwd_2w_pct": b} for a, b in zip(week, two or week)]


def test_no_trade_when_the_record_does_not_back_it():
    up = eps([2.0, -1.0, 1.5, -0.5, 0.4, -1.2])
    t = L.build_trade_ticket("PANIC", 700.0, 25.7, up, [])
    assert t["primary"]["direction"] == "WAIT" and "+0.20%" in t["primary"]["thesis"]
    text = L.build_why_now("PANIC", 25.7, 20, 700, 20, 506, up, [])
    for old in ("-2.4%", "76%", "-2% to -8%"):
        assert old not in text and old not in json.dumps(t)
    assert "not a measurement" in text and "does not back" in text


def test_the_figures_come_from_the_table():
    up = eps([-2.0, -1.0, 0.5, -0.5, -0.4])
    t = L.build_trade_ticket("FIRED_UP", 700.0, 21.0, up, [])
    assert "LONG PUT" in t["primary"]["direction"] and "-0.68%" in t["primary"]["expected_return_basis"] and "80%" in t["primary"]["thesis"]
    down = eps([0] * 6, [1.0, 2.0, 1.0, -0.5, 1.0, 1.5])
    assert "+1.00%" in L.build_trade_ticket("FIRED_DOWN", 700.0, 15.0, [], down)["primary"]["thesis"]
    assert L.build_trade_ticket("FIRED_DOWN", 700.0, 15.0, [], [])["primary"]["direction"] == "WAIT"
    assert L.build_trade_ticket("NULL", 700.0, 17.0, [], [])["primary"]["instrument"] == "NO ACTIVE TRADE"


def test_the_basis_names_the_real_first_year():
    assert L.summarize_horizon(eps([1.0]), "fwd_1w_pct", "2021")["basis"].endswith("SPY since 2021")


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
