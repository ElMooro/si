"""pure tests of hl_funding (no network, no AWS). Run: python3 tests/run_tests.py"""
import os
import sys
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import hl_funding as HF  # noqa: E402

TESTS = []
NOW = datetime(2026, 12, 17, 3, 10, tzinfo=timezone.utc)


def t(f):
    TESTS.append(f)
    return f


def meta(names, rates, ois, marks=None):
    uni = [{"name": n} for n in names]
    ctxs = []
    for i, n in enumerate(names):
        m = (marks or {}).get(n, 10.0 + i)
        ctxs.append({"markPx": str(m), "oraclePx": str(m * 0.999), "prevDayPx": str(m / 1.02),
                     "funding": str(rates[i]), "openInterest": str(ois[i]), "premium": "0.0002", "dayNtlVlm": "1000000"})
    return uni, ctxs


def hist(rate, n=480, jitter=0.000002):
    start = int((NOW - timedelta(hours=n)).timestamp() * 1000)
    return [{"coin": "X", "fundingRate": str(rate + (jitter if i % 2 else -jitter)), "premium": "0", "time": start + i * 3600000}
            for i in range(n)]


@t
def shape_matches_the_okx_file_and_readers():
    names = ["BTC", "ETH", "SOL", "PEPE"]
    uni, ctxs = meta(names, [0.0000125, 0.00001, -0.00003, 0.0001], [30000, 400000, 2e6, 1e9])
    rows = HF.coin_rows(uni, ctxs)
    picked = HF.pick_coins(rows, n=4)
    assert picked[:3] == ["BTC", "ETH", "SOL"], picked
    doc = HF.build_doc({c: rows[c] for c in picked}, {c: hist(0.0000125) for c in picked}, [], "BALANCED", NOW, 1.2)
    req = ["by_coin", "composite_regime", "composite_signal", "config", "elapsed_seconds", "generated_at",
           "generated_at_unix", "market_composite", "regime_changed_from_prior", "source", "squeeze_candidates", "version"]
    for k in req:
        assert k in doc, k
    mc = doc["market_composite"]
    for k in ("vw_funding_annualized_pct", "median_funding_annualized_pct", "total_oi_usd_billions",
              "n_highly_bullish_leverage", "n_extreme_long_positioning"):
        assert k in mc, k
    b = doc["by_coin"]["BTC"]
    assert b["funding_interval_hours"] == 1 and b["funding_rate_units"] == "fraction_per_observed_interval"
    assert abs(b["annualized_pct"] - 10.95) < 0.01, b["annualized_pct"]
    assert abs(b["current_funding_pct"] - 0.01) < 1e-6, b["current_funding_pct"]
    assert b["funding_z_score"] is not None and isinstance(b["oi_usd"], int)
    s = doc["squeeze_candidates"][0]
    assert set(("coin", "z_score", "annualized_pct", "oi_usd_b")) <= set(s)
    # ordered by open interest, largest first
    ois = [v["oi_usd"] for v in doc["by_coin"].values()]
    assert ois == sorted(ois, reverse=True)
    assert len(doc["config"]["coins"]) == 4


@t
def regimes_use_the_8h_equivalent():
    assert HF.coin_regime(0.00005 * 8) == "HIGHLY_BULLISH_LEVERAGE"   # 0.04% per 8h
    assert HF.coin_regime(0.0000125 * 8) == "BALANCED"                # 0.01% per 8h exactly
    assert HF.coin_regime(-0.00002 * 8) == "BEARISH_LEVERAGE"
    assert HF.coin_regime(-0.0001 * 8) == "HIGHLY_BEARISH_LEVERAGE"


@t
def euphoric_when_three_coins_run_hot():
    names = ["BTC", "ETH", "SOL", "DOGE"]
    uni, ctxs = meta(names, [0.0001, 0.0001, 0.0001, 0.0], [10, 10, 10, 10])
    rows = HF.coin_rows(uni, ctxs)
    doc = HF.build_doc(rows, {}, [], None, NOW)
    assert doc["composite_regime"] == "EUPHORIC_LEVERAGE"
    assert doc["regime_changed_from_prior"] is False
    assert doc["by_coin"]["BTC"]["funding_z_score"] is None  # no history, no z


@t
def z_score_flags_crowding():
    st = HF.funding_stats([(i, 0.00001 + (0.000001 if i % 2 else -0.000001)) for i in range(200)], 0.00005)
    assert st["funding_z_score"] > 2
    st2 = HF.funding_stats([(i, 0.00001) for i in range(10)], 0.00005)
    assert st2["funding_z_score"] is None  # under 48 hours


@t
def history_dedupes_and_dailies():
    h = HF.history_rates(hist(0.00001, n=72) + hist(0.00001, n=72))
    assert len(h) == 72
    d = HF.daily_history(h)
    assert all(len(x) == 2 for x in d) and d[0][0] < d[-1][0]


@t
def venues_need_a_known_interval():
    pred = [["BTC", [["HlPerp", {"fundingRate": "0.0000125", "nextFundingTime": 1}],
                     ["BinPerp", {"fundingRate": "0.0001", "nextFundingTime": 1, "fundingIntervalHours": 8}],
                     ["BybitPerp", {"fundingRate": "0.0001", "nextFundingTime": 1}]]],
            ["BAD", None]]
    v, missing = HF.venue_rates(pred)
    assert v["BTC"]["Hyperliquid"] == 10.95 and v["BTC"]["Binance"] == 10.95
    assert "Bybit" not in v["BTC"] and missing == 1


@t
def delisted_and_broken_rows_skipped():
    uni = [{"name": "A"}, {"name": "B", "isDelisted": True}, {"name": "C"}]
    ctxs = [{"markPx": "1", "funding": "0.00001", "openInterest": "5"}, {"markPx": "1", "funding": "0", "openInterest": "1"},
            {"markPx": None, "funding": "0.00001", "openInterest": "5"}]
    assert list(HF.coin_rows(uni, ctxs)) == ["A"]
    assert HF.build_doc({}, {}, [], None, NOW) is None


@t
def snapshot_near_24h_back():
    ser = [{"t": (NOW - timedelta(days=d)).strftime("%Y-%m-%dT%H:%M:%SZ"), "total_oi": d} for d in range(30, 0, -1)]
    assert HF.snapshot_near(ser, NOW)["total_oi"] == 1
    assert HF.snapshot_near(ser[:-1], NOW) is None  # nearest is 48h back: too far
    assert HF.snapshot_near([], NOW) is None


if __name__ == "__main__":
    fails = 0
    for f in TESTS:
        try:
            f()
            print("PASS", f.__name__)
        except Exception as e:  # noqa: BLE001
            fails += 1
            print("FAIL", f.__name__, repr(e))
    print("%d/%d passed" % (len(TESTS) - fails, len(TESTS)))
    sys.exit(1 if fails else 0)
