"""Engine tests for justhodl-quant-tools (pure math and the build step on made-up series; no network, no AWS)."""
import importlib.util
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
sys.path.insert(0, SRC)


def load(name):
    spec = importlib.util.spec_from_file_location(name, os.path.join(SRC, name + ".py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


Q = load("qt_math")
R = load("qt_records")
U = load("qt_universe")
M = load("qt_more")
B = load("qt_build")
TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def days_from(start, n):
    import datetime as dt
    d0 = dt.date.fromisoformat(start)
    out, d = [], d0
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def garch_sim(n, om, a, b, seed=1):
    rnd = random.Random(seed)
    v = om / (1 - a - b)
    r = []
    for _ in range(n):
        x = math.sqrt(v) * rnd.gauss(0, 1)
        r.append(x)
        v = om + a * x * x + b * v
    return r


@test
def garch_recovers_its_parameters():
    r = garch_sim(6000, 2e-6, 0.09, 0.89)
    g = Q.garch_fit(r)
    assert abs(g["alpha"] - 0.09) < 0.03 and abs(g["beta"] - 0.89) < 0.04, g
    assert 0 < g["persist"] < 1 and g["half_life"] > 5


@test
def garch_forecast_is_tomorrows_from_today_and_reverts():
    r = garch_sim(3000, 2e-6, 0.08, 0.9, seed=3)
    h, ll = Q.garch_filter(r, 2e-6, 0.08, 0.9)
    assert h[0] is not None and math.isfinite(ll)
    # h[t] uses data up to t-1 only: changing r[t] leaves h[t] alone
    r2 = list(r)
    r2[2000] *= 10
    h2, _ = Q.garch_filter(r2, 2e-6, 0.08, 0.9)
    assert h2[2000] == h[2000] and h2[2001] > h[2001]
    lr = 2e-6 / 0.02
    high = Q.garch_horizon_var(lr * 4, 2e-6, 0.08, 0.9, 21) / 21
    assert lr < high < lr * 4


@test
def hmm_finds_calm_and_wild_states_in_order():
    rnd = random.Random(7)
    xs, st = [], 0
    for _ in range(3000):
        if rnd.random() < 0.01:
            st = 1 - st
        xs.append(rnd.gauss(0.0005, 0.006 if st == 0 else 0.025))
    m = Q.hmm_fit(xs, k=2, iters=60)
    assert m["var"][0] < m["var"][1]
    assert abs(math.sqrt(m["var"][0]) - 0.006) < 0.002 and abs(math.sqrt(m["var"][1]) - 0.025) < 0.006
    p = Q.hmm_filter(xs, m)
    assert all(abs(sum(row) - 1) < 1e-6 for row in p)


@test
def hurst_is_near_half_for_noise_and_high_for_persistent_moves():
    rnd = random.Random(11)
    noise = [rnd.gauss(0, 1) for _ in range(2000)]
    h = Q.hurst_vr(noise, lags=(1, 2, 4, 8, 16))
    assert 0.4 < h < 0.6, h
    pers, x = [], 0.0
    for _ in range(2000):
        x = 0.6 * x + rnd.gauss(0, 1)
        pers.append(x)
    assert Q.hurst_vr(pers, lags=(1, 2, 4, 8, 16)) > 0.6


@test
def kalman_slope_follows_the_trend():
    y = [math.log(100) + 0.001 * t for t in range(400)] + [math.log(100) + 0.4 - 0.002 * t for t in range(400)]
    lev, slo = Q.kalman_trend(y, 1e-8, (0.003 ** 2) * 1e-4, 1e-4)
    assert slo[390] > 0 and slo[-1] < 0 and abs(math.exp(lev[-1]) / math.exp(y[-1]) - 1) < 0.02


@test
def var_and_cvar_on_a_known_sample():
    xs = [-(i + 1) / 100.0 for i in range(5)] + [0.01] * 95
    v, c = Q.var_cvar(xs, 0.05)
    assert abs(v - 0.01) < 1e-12 and abs(c - 0.03) < 1e-12


@test
def momentum_skips_the_last_month():
    days = days_from("2000-01-03", 600)
    px = [100.0 * (1.01 ** i) for i in range(600)]
    ends = Q.month_ends(days)
    j = 20
    s = Q.tsmom_signal(px, ends, j)
    assert abs(s - (px[ends[j - 1]] / px[ends[j - 12]] - 1)) < 1e-12


def fake_inputs():
    rnd = random.Random(5)
    days = days_from("1995-01-02", 8000)
    px = {}

    def walk(drift, vol, seed):
        rr = random.Random(seed)
        p, out = 100.0, []
        for d in days:
            p *= math.exp(drift + vol * rr.gauss(0, 1))
            out.append([d, p])
        return out
    for i, row in enumerate(U.BOARD):
        if row[3] in ("bank", "ap"):
            px[row[0]] = walk(0.0003, 0.01 + 0.002 * (i % 5), 100 + i)
    for i, s in enumerate(U.TSMOM + ["^GSPC"]):
        if s not in px and (s.startswith("^") or (s.endswith("USD") and not s.startswith("FX:"))):
            px[s] = walk(0.0002, 0.012, 300 + i)
    fx = {c: [[d, v] for d, v in walk(0.0, 0.006, 500 + i)] for i, c in enumerate(U.CARRY_G10 + U.CARRY_EM)}
    months = sorted({d[:7] for d in days})
    rates = {c: {m: 1.0 + (i % 7) + 0.5 * math.sin(k / 30.0) for k, m in enumerate(months)} for i, c in enumerate(U.CARRY_G10 + U.CARRY_EM + ["USD"])}
    fred = {"DGS10": [(d, 4 + math.sin(k / 400.0)) for k, d in enumerate(days)], "DGS5": [(d, 3.5 + math.sin(k / 400.0)) for k, d in enumerate(days)],
            "DGS30": [(d, 4.5 + math.sin(k / 400.0)) for k, d in enumerate(days)], "DTB3": [(d, 2 + math.cos(k / 300.0)) for k, d in enumerate(days)],
            "VIXCLS": [(d, 18 + 6 * math.sin(k / 90.0)) for k, d in enumerate(days)], "BAA10Y": [(d, 2 + 0.8 * math.sin(k / 500.0)) for k, d in enumerate(days)]}
    import qt_build_more as BMx
    stocks = {s_: walk(0.0003, 0.015, 900 + i) for i, s_ in enumerate(BMx.AR_SET)}
    return {"px": px, "fx": fx, "rates": rates, "fred": fred, "stocks": stocks}, rnd


@test
def build_makes_six_documents_with_the_sp500_first_and_no_bad_numbers():
    import json
    inp, _ = fake_inputs()
    doc, hist, reg, car, mk, spx = B.build(inp, "2026-12-19T00:00:00+00:00")
    assert doc["board"][0]["id"] == "SPY" and doc["board"][0]["n"] == "S&P 500"
    assert len(doc["board"]) == len(U.BOARD), doc["coverage"]
    for d in (doc, hist, reg, car, mk, spx):
        json.dumps(d, allow_nan=False)
    assert mk and mk["d"][0] >= "1996-01-01" and len(mk["d"]) == len(mk["vrp"]) == len(mk["spread_vs_1y"])
    assert mk["ar_markets"] == 41 and len(mk["ar_shift"]) == len(mk["d"]) and len(mk["turb_pct"]) == len(mk["d"])
    assert set(doc["market_now"]) == {"vrp", "credit", "fragility"} and spx["d"][0] >= "1990-01-01"
    assert set(doc["record_more"]) == set(R.TOOLS_MORE) | {"left_out"}
    assert hist["market"]["d"] and len(hist["market"]["vix"]) == len(hist["market"]["d"])
    for k in ("pain", "corr", "cusum"):
        assert k in doc["board"][0], k
    assert -1 <= doc["board"][0]["corr"]["forecast"] <= 1 and doc["board"][0]["cusum"]["state"] in (1, -1)   # made-up walks: SPY is not the index here
    spy = doc["board"][0]
    for k in ("momentum", "garch", "voltarget", "kalman", "hurst", "cvar"):
        assert k in spy, k
    assert 0 < spy["voltarget"]["size"] <= 2.0
    assert spy["cvar"]["cvar_1d"] > spy["cvar"]["var_1d"] > 0
    assert doc["regime"]["now"]["state"] in ("calm", "stressed", "crisis")
    assert abs(sum(doc["regime"]["now"]["p"]) - 1) < 0.01
    assert reg["d"][0] >= "1996-01-01" and len(reg["d"]) == len(reg["p"])
    assert hist["spx"]["d"][0] >= "1996-01-01" and len(hist["spx"]["vol"]) == len(hist["spx"]["d"])
    assert doc["momentum_portfolio"]["positions"][0]["id"] == "^GSPC"
    assert doc["carry"]["basket"]["now"][0]["gap"] >= doc["carry"]["basket"]["now"][-1]["gap"]
    assert car["term"] and car["gap"]
    assert set(doc["record"]) == set(R.TOOLS)


@test
def ulcer_and_pain_match_hand_numbers():
    px = [100, 110, 99, 88, 110, 121]
    assert M.drawdown(px) == [0.0, 0.0, 99 / 110 - 1, 88 / 110 - 1, 0.0, 0.0]
    u = M.ulcer(px, 3)
    want = math.sqrt(((99 / 110 - 1) ** 2 + (88 / 110 - 1) ** 2 + 0.0) / 3)    # window [99, 88, 110]: highs 110, 110, 110
    assert u[0] is None and abs(u[4] - want) < 1e-12, (u, want)
    p = M.pain_stats([100 * 1.0004 ** i * (1 + 0.05 * math.sin(i / 20.0)) for i in range(1000)], 252, 3)
    assert p["mdd"] < 0 and p["martin"] > 0 and p["sortino"] > 0 and p["calmar"] > 0


@test
def correlation_forecast_and_crash_link():
    rnd = random.Random(3)
    y = [rnd.gauss(0, 0.01) for _ in range(3000)]
    same = M.corr_forecast(y, y)
    assert abs(same[-1] - 1) < 1e-9
    x = [0.5 * a + rnd.gauss(0, 0.005) for a in y]
    f = M.corr_forecast(x, y)
    true = 0.5 * 0.01 / math.sqrt(0.25 * 1e-4 + 0.25 * 1e-4)
    assert abs(f[-1] - true) < 0.08, (f[-1], true)
    lk = M.crash_link(x, y)
    assert abs(lk["capture"] - 0.5) < 0.1 and abs(lk["beta"] - 0.5) < 0.05 and 0 <= lk["tail"] <= 1
    assert M.crash_link(x[:100], y[:100]) is None


@test
def cusum_flags_a_break_and_restarts():
    z = [0.1] * 50 + [-1.0] * 13 + [0.0] * 5
    st, sp, sn = M.cusum_state(z, 0.0, 12.0)
    assert st[49] == 1 and st[62] == -1 and sp[62] == 0.0 and sn[62] == 0.0
    i = next(j for j in range(len(st)) if st[j] == -1)
    assert sum(z[:i + 1]) < 0 and 50 <= i <= 62


@test
def turbulence_absorption_and_credit_trend_behave():
    rnd = random.Random(5)
    k, n = 4, 1700
    R_ = [[rnd.gauss(0, 0.01) for _ in range(k)] for _ in range(n)]
    for j in range(k):
        R_[-1][j] = 0.08            # a joint shock on the last day
    tu = M.turbulence(R_)
    assert tu[-2] is not None and tu[-1] > 5 * sum(v for v in tu[-300:-6] if v is not None) / 294
    one = [[f + rnd.gauss(0, 0.002) for _ in range(10)] for f in (rnd.gauss(0, 0.02) for _ in range(800))]
    ind = [[rnd.gauss(0, 0.01) for _ in range(10)] for _ in range(800)]
    a1, a2 = M.absorption(one)[-1], M.absorption(ind)[-1]
    assert a1 > 0.9 and 0.1 < a2 < 0.45, (a1, a2)
    sh = M.ar_shift([0.5] * 300 + [0.5 + 0.001 * i for i in range(20)])
    assert sh[-1] > 1
    ct = M.credit_trend([1.0] * 252 + [2.0])
    assert ct[251] == 0.0 and abs(ct[-1] - (2.0 - (251 + 2.0) / 252)) < 1e-12
    assert M.expanding_pct(list(range(10)), start=1)[-1] == 100.0


@test
def records_say_plainly_what_works():
    v = {k: R.RECORD[k]["verdict"] for k in R.TOOLS}
    assert v["hurst"] == "none" and v["garch"] == "edge" and v["cvar"] == "edge" and v["carry"] == "edge"
    assert all(x in ("edge", "risk", "none") for x in v.values())
    assert R.TOOLS == ["momentum", "voltarget", "garch", "regime", "hurst", "carry", "kalman", "cvar"]
    w = {k: R.RECORD_MORE[k]["verdict"] for k in R.TOOLS_MORE}
    assert w == {"vrp": "edge", "corr": "edge", "cusum": "risk", "credit": "risk", "pain": "none", "fragility": "none"}, w


@test
def a_short_history_is_left_out_not_guessed():
    days = days_from("2025-01-02", 200)
    rd, srs = B.reading(days, [100 + i for i in range(200)])
    assert rd is None and srs is None


if __name__ == "__main__":
    ok = 0
    for fn in TESTS:
        try:
            fn()
            ok += 1
            print("ok", fn.__name__)
        except Exception as e:  # noqa: BLE001
            print("FAIL", fn.__name__, repr(e))
    print("%d of %d" % (ok, len(TESTS)))
    if ok == len(TESTS):
        print("%d tests passed" % ok)
    sys.exit(0 if ok == len(TESTS) else 1)
