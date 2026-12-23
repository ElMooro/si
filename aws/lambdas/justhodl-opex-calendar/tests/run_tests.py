"""Holiday expiries, measured averages, and no dealer reading without contracts (2026-12-23)."""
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


import datetime as dt
import random


def hist(up=0.0004, days=1300):
    rnd = random.Random(2)
    d, p, out = dt.date(2021, 12, 20), 450.0, []
    while len(out) < days:
        if d.weekday() < 5 and d != L.good_friday(d.year) and not (d.month == 6 and d.day == 19):
            p *= 1 + up + rnd.gauss(0, 0.01)
            out.append({"date": d.isoformat(), "close": p})
        d += dt.timedelta(days=1)
    return out


def test_expiry_moves_to_thursday_on_a_market_holiday():
    assert L.opex_day(2026, 6) == dt.date(2026, 6, 18) and L.opex_day(2025, 4) == dt.date(2025, 4, 17)
    assert L.opex_day(2022, 4) == dt.date(2022, 4, 14) and L.opex_day(2026, 12) == dt.date(2026, 12, 18)
    assert L.is_quad_witching(dt.date(2026, 6, 18)) and L.good_friday(2024) == dt.date(2024, 3, 29)
    assert L.classify_state(dt.date(2026, 6, 18))["state"] == "QUAD_WITCHING_OPEX_DAY"


def test_no_expiry_is_skipped():
    h = hist()
    b = L.backtest_opex_weeks(h)
    first, last = h[0]["date"], h[-6]["date"]
    want = sum(1 for y in range(2021, 2028) for m in range(1, 13) if first <= L.opex_day(y, m).isoformat() <= last)
    assert b["post_opex_5d"]["n"] == want


def test_expectations_are_measured():
    f = L.forward_after_state(hist(), "POST_OPEX")
    assert f["1m"]["n"] > 200 and "since 20" in f["1m"]["basis"] and f["12m"]["n"] < f["1m"]["n"]
    assert L.forward_after_state([], "POST_OPEX")["1m"] == {"return_pct": None, "win_rate_pct": None, "n": 0, "basis": "no past days to measure"}


def test_the_trade_follows_the_own_record():
    cal = {"prior_opex": "2026-12-18", "next_opex": "2027-01-15", "days_to_next_opex_trading": 17, "is_next_quad_witching": False}
    b = {"post_opex_5d": {"n": 57, "mean": 0.6, "win_rate_pct": 63.0}, "post_quad_witch_5d": {"n": 19, "mean": 0.28, "win_rate_pct": 50.0}}
    t = L.build_trade_ticket("POST_OPEX", None, cal, b)
    assert "Wait" in t["primary"]["instrument"] and "+0.28%" in t["primary"]["thesis"]
    t = L.build_trade_ticket("POST_OPEX", None, dict(cal, prior_opex="2026-11-20"), b)
    assert "SPY shares" in t["primary"]["instrument"] and "+0.60%" in t["primary"]["thesis"] and "1989" not in json.dumps(t)


def test_whole_run_without_contracts():
    put = {}
    L.s3 = type("S", (), {"put_object": lambda self, **k: put.update(json.loads(k["Body"]))})()
    L.load_state = lambda: {"state": "NORMAL"}
    L.save_state = lambda s: None
    L.telegram = lambda m: None
    L.POLYGON_KEY = ""
    L.fetch_spy_history = lambda: hist()
    L.lambda_handler({}, None)
    assert put["dealer_gex_proxy"] is None and "no reading" in put["dealer_gex_note"]
    assert set(put["forward_expectations"]) == {"1m", "3m", "12m"} and "1989" not in put["why_now_explainer"]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
