"""Offline tests for justhodl-combined-score's pure modules (no network, no AWS). Run: python tests/run_tests.py"""
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))

import cs_alerts as AL  # noqa: E402
import cs_assets as A  # noqa: E402
import cs_core as C  # noqa: E402
import cs_cta as T  # noqa: E402
import cs_pead as P  # noqa: E402
import cs_stocks as S  # noqa: E402
import short_rates as R  # noqa: E402

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def daily_walk(seed, start="1993-01-04", days=8600, drift=0.0003, vol=0.01):
    rnd = random.Random(seed)
    import datetime as dt
    d = dt.date.fromisoformat(start)
    px, out = 100.0, []
    while len(out) < days:
        if d.weekday() < 5:
            px *= math.exp(drift + vol * rnd.gauss(0, 1))
            out.append((d.isoformat(), px))
        d += dt.timedelta(days=1)
    return out


@test
def months_and_returns():
    assert C.next_month("2026-12") == "2027-01" and C.month_range("2026-11", "2027-02")[-1] == "2027-02"
    mc = C.month_closes([("2026-01-30", 100.0), ("2026-01-15", 90.0), ("2026-02-27", 110.0)])
    assert mc["2026-01"][1] == 100.0 and abs(C.price_returns(mc)["2026-02"] - 0.10) < 1e-12
    br = C.bond_returns({"2026-01": 4.0, "2026-02": 5.0}, 8.0)
    assert abs(br["2026-02"] - (4.0 / 1200 - 0.08 + 0.5 * 64 * 0.0001)) < 1e-12


@test
def tstat_and_weights():
    pay = {"good": {"2000-%02d" % m: 0.1 + 0.01 * (m % 3) for m in range(1, 13)},
           "bad": {"2000-%02d" % m: (-1) ** m * 0.1 for m in range(1, 13)}}
    pay["good"].update({"2001-%02d" % m: 0.1 for m in range(1, 13)})
    w, ts = C.weights_from(pay, "2000-01", "2010-12")
    assert w["good"] == 1.0 and w["bad"] == 0.0 and ts["good"] > 5


@test
def percentile_and_read():
    ref = sorted(range(100))
    assert C.percentile_of(ref, 75) == 76.0 and C.read_of(76.0) == "buy" and C.read_of(30.0) == "sell" and C.read_of(50) == "hold"


@test
def own_signals_use_only_the_past():
    rnd = random.Random(7)
    rets = {k: rnd.gauss(0.01, 0.04) for k in C.month_range("1995-01", "2000-12")}
    rf = {}
    sig, vols = C.own_signals(rets, rf, C.month_range("1995-01", "2000-12"))
    # changing a future month must not change an earlier month's signals
    rets2 = dict(rets)
    rets2["2000-12"] = 0.5
    sig2, _ = C.own_signals(rets2, rf, C.month_range("1995-01", "2000-12"))
    assert sig["1999-06"] == sig2["1999-06"]


@test
def build_assets_on_random_walks():
    daily = {sym: daily_walk(i) for i, (_a, _n, _c, src, sym) in enumerate(A.U.ASSETS) if src in ("bank", "ap")}
    daily["^GSPC"] = daily["SPY"]
    inp = {"daily": daily, "fx": {}, "r3": {}, "yields": {}, "bill": {k: 3.0 for k in C.month_range("1990-01", "2027-12")},
           "market": {}, "timing": {}, "spx_daily": daily["SPY"], "blead_signals": [], "blead_first": None}
    out = A.build_assets(inp, "2026-12")
    assert out["board"][0]["id"] == "SPY"
    assert all(b["read"] in ("buy", "hold", "sell") for b in out["board"])
    # random walks: no tool should look strong out of sample on average, and weights are frozen numbers that sum to one
    assert abs(sum(out["weights"].values()) - 1.0) < 1e-6 or not out["weights"]
    assert out["record"]["test"]["months"] > 150
    st = out["record"]["strict"]
    assert st["kind"] == "funds" and st["survivor"] == "free" and st["verdict"] in ("pass", "after_costs", "weak", "fails", "untested")


@test
def replica_follows_trends():
    months = C.month_range("1993-01", "2026-11")
    up = {k: 0.01 for k in months}
    down = {k: -0.01 for k in months}
    ex = {"A%d" % i: up for i in range(3)}
    ex.update({"B%d" % i: down for i in range(3)})
    # constant moves have no volatility: add a little noise so sizes exist
    rnd = random.Random(1)
    ex = {m: {k: v + rnd.gauss(0, 0.002) for k, v in s.items()} for m, s in ex.items()}
    book, pos, _ = T.replica(ex, months)
    assert C.mean(list(book.values())) > 0
    last = pos[max(pos)]
    assert all(last[m] > 0 for m in last if m.startswith("A")) and all(last[m] < 0 for m in last if m.startswith("B"))
    lo, _, _ = T.replica(ex, months, long_only=True)
    assert all(v >= -0.01 for v in lo.values())


@test
def faber_holds_cash_in_downtrends():
    months = C.month_range("1993-01", "2000-12")
    falling = {k: -0.02 for k in months}
    rf = {k: 0.003 for k in months}
    out, now = T.faber({"X": falling, "Y": falling, "Z": falling}, rf, months)
    assert all(abs(v - 0.003) < 1e-12 for k, v in out.items() if k > "1994-01")
    assert now["X"]["up"] is False


@test
def sue_needs_four_earlier_reports():
    rows = [["2020-0%d-15" % m, 1.0 + 0.01 * m, 1.0] for m in range(1, 7)]
    ev = P.sue_events({"X": rows})
    assert len(ev) == 2 and ev[0][1] == "2020-05-15"
    assert P.sue_events({"X": rows}, today="2020-05-01") == []


@test
def drift_test_holds_three_months():
    rets = {"T%d" % i: {k: (0.02 if i >= 20 else 0.0) for k in C.month_range("1994-01", "2000-12")} for i in range(30)}
    ev = [("T%d" % i, "1996-03-10", "1996-03", float(i), None) for i in range(30)]
    s, coh = P.drift_test(ev, rets, {}, "2000-12")
    assert coh == ["1996-03"] and set(s[4]) == {"1996-04", "1996-05", "1996-06"} and abs(s[4]["1996-04"] - 0.02) < 1e-12


@test
def alerts_flip_and_message():
    old = [{"id": "vrp", "n": "VRP", "verdict": "edge", "state": True, "text": "Hold", "since": "2026-12-01"}]
    new = [{"id": "vrp", "n": "VRP", "verdict": "edge", "state": False, "text": "Step out of the S&P 500 (x)"}]
    ev = AL.diff(old, new, "2026-12-19")
    assert len(ev) == 1 and ev[0]["to"] is False
    assert AL.diff(old, old, "2026-12-19") == []
    AL.carry_since(old, new, "2026-12-19")
    assert new[0]["since"] == "2026-12-19"
    subj, body = AL.message(ev, new, "https://justhodl.ai/combined-score.html")
    assert subj.startswith("JustHodl alert: VRP") and len(subj) <= 100 and "was: Hold" in body
    st = AL.states([{"id": "SPY", "read": "buy", "month": "2026-12"}], {"now": {"vrp": {"hold": True}}}, {}, {}, {}, {}, {})
    assert st[0]["state"] == "buy" and st[1]["state"] is True and st[2]["state"] is None


@test
def stocks_rank_within_the_month():
    rnd = random.Random(3)
    stocks = {}
    for i in range(60):
        lv, closes, ranks = 100.0, {}, {}
        for k in C.month_range("1994-01", "2026-11"):
            lv *= 1 + rnd.gauss(0.008, 0.06)
            closes[k] = (k + "-28", lv)
            ranks[k] = (rnd.random() * 100, rnd.random() * 100)
        stocks["S%d" % i] = {"closes": closes, "ranks": ranks, "name": "S%d" % i}
    out = S.build_stocks(stocks, {}, "2026-12")
    assert out["members"] == 60 and out["rows"][0]["score"] >= out["rows"][-1]["score"]
    assert out["record"]["verdict"] in ("edge", "risk", "none")


@test
def short_rates_go_on_past_the_oecd_series():
    r = R.monthly_rates({"r3:EUR": [["2026-01", 2.0]], "rc:EUR": [["2025-12", 1.9]], "r3:DEM": [["1998-12", 3.5], ["2026-02", 2.1]],
                         "ecb:dfr": [["2025-06-11", 2.0], ["2026-02-01", 9.0], ["2026-03-01", 2.0], ["2026-03-02", 2.5]], "r3:XXX": []})
    assert r["EUR"] == {"2025-12": 1.9, "2026-01": 2.0, "1998-12": 3.5, "2026-02": 2.1, "2026-03": 2.25} and "XXX" not in r
    f = R.carry_forward({"2026-01": 1.0}, C.month_range("2025-12", "2026-06"))
    assert sorted(f) == ["2026-01", "2026-02", "2026-03", "2026-04"]        # a fourth month on is no reading


@test
def the_index_has_its_own_verdict():
    sp = {"hold": {"sharpe": 0.861, "mdd": -23.9}, "rule": {"sharpe": 0.652, "mdd": -19.45}}
    assert A.spx_verdict({"spx": sp}) == "none" and A.spx_verdict({}) is None
    sp["rule"] = {"sharpe": 0.95, "mdd": -23.0}
    assert A.spx_verdict({"spx": sp}) == "edge"
    sp["rule"] = {"sharpe": 0.84, "mdd": -15.0}
    assert A.spx_verdict({"spx": sp}) == "risk"
    rows = AL.states([{"id": "SPY", "read": "sell"}], {}, {}, {}, {}, {}, {}, spx_verdict="none")
    assert rows[0]["verdict"] == "none"


if __name__ == "__main__":
    ok = 0
    for f in TESTS:
        try:
            f()
            ok += 1
        except Exception as e:  # noqa: BLE001
            import traceback
            print("FAIL", f.__name__, e)
            traceback.print_exc()
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)
