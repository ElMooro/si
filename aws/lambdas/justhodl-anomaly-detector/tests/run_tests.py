"""Five-year ranks cover five years, a narrowing is no blowout, and no reading is not calm (2026-12-23)."""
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


from datetime import date, timedelta


def series(values, gap, end=date(2026, 12, 21)):
    n = len(values)
    return [{"date": (end - timedelta(days=gap * (n - 1 - i))).isoformat(), "value": v} for i, v in enumerate(values)]


def wave(n, base, amp):
    return [base + amp * ((i * 7) % 11 - 5) / 5 for i in range(n)]


CFG = {"id": "X", "category": "macro", "name": "X", "unit": "%"}


def test_ranks_cover_five_years_and_one_year_by_date():
    vals = [10.0] * 1500 + [1.0] * 300 + [5.0]
    _, m = L.run_fred_detector(CFG, series(vals, 1))
    assert m["pct_rank_1y"] > 80 and m["pct_rank_5y"] < 20 and 4.5 < m["pct_rank_years"] <= 5


def test_a_monthly_series_computes_without_a_weekly_change():
    _, m = L.run_fred_detector(CFG, series(wave(66, 60, 5), 30))
    assert "err" not in m and m["z60"] is not None and m["1w_change"] is None and m["1w_change_z"] is None
    assert L.FRED_LOOKBACK_DAYS / 30.6 > 62


def test_a_week_is_one_step_in_a_weekly_series():
    _, m = L.run_fred_detector(CFG, series(wave(200, 2, 0.1) + [2.0, 2.3], 7))
    assert abs(m["1w_change"] - 0.3) < 1e-9


def credit(hy):
    L.batch_fetch_fred = lambda ids, d: {"BAMLH0A0HYM2": series(hy, 1), "BAMLC0A4CBBB": []}
    return L.detect_credit_spreads()[0]


def test_a_fast_narrowing_is_not_a_blowout():
    fell = credit([3.5 + 0.001 * (i % 3) for i in range(200)] + [3.5, 3.5, 3.5, 3.5, 3.5, 3.2])
    assert fell and "Compression" in fell[0]["name"] and "widening" not in fell[0]["implication"]
    rose = credit([3.5 + 0.001 * (i % 3) for i in range(200)] + [3.5, 3.5, 3.5, 3.5, 3.5, 3.8])
    assert "Blowout" in rose[0]["name"]


def test_a_category_that_cannot_be_read_is_left_out():
    cats = {c: {"m": {"z60": 1.0}} for c in L.STRESS_WEIGHTS}
    full, _ = L.compute_stress_score(cats, [])
    cats["crypto"] = {"m": {"err": "no BTC data"}}
    cats["cross_asset"] = {"m": {"checked": True}}
    s, c = L.compute_stress_score(cats, [])
    assert c["crypto"] is None and c["cross_asset"] == 0.0 and s < full
    assert L.compute_stress_score({}, [])[0] is None and "No reading" in L.stress_interp(None)


def test_net_liquidity_units_and_week():
    n = 210
    L.batch_fetch_fred = lambda ids, d: {"WALCL": series([6.5e6 + 1000.0 * (i % 5) for i in range(n - 1)] + [6.7e6], 7),
                                         "WTREGEN": series([8.0e5] * n, 7), "RRPONTSYD": series([400.0] * n, 7)}
    _, m = L.detect_net_liquidity()
    assert m["rrp_bn"] == 400.0 and m["net_liquidity_bn"] == 5500.0 and 190 < m["1w_change_bn"] < 201


def test_bitcoin_history_is_long_enough():
    import random
    rnd = random.Random(3)
    asked = []

    def bars(sym, days):
        asked.append(days)
        p, out = 50000.0, []
        for i in range(days):
            p *= 1 + rnd.gauss(0, 0.03)
            out.append({"t": i, "c": p})
        return out
    L.fetch_polygon_ohlcv = bars
    _, m = L.detect_crypto_signal()
    assert m["btc_vol_z"] is not None and len(asked) == 1


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
