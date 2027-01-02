"""offline tests for justhodl-regime-verdict (pure modules only, synthetic data, no network)."""
import json
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import rv_build as B  # noqa: E402
import rv_context as C  # noqa: E402
import rv_math as M  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def month_starts(a, b):
    return ["%s-01" % m for m in M.month_range(a, b)]


def synthetic(seed=7, end="2026-11"):
    """a small fake world: an S&P 500 path, CPI, production, payrolls, conditions, yields, with CPI's next 6 months
    partly signalled by oil (so the inflation axis has a real edge to find)."""
    rnd = random.Random(seed)
    ms = M.month_range("1985-01", end)
    spx, cpi, ip, pay, oil, nfci, y10, tb = [], [], [], [], [], [], [], []
    s, c, i, p, o, n, y = 300.0, 100.0, 80.0, 100000.0, 20.0, 0.0, 8.0
    shocks = [rnd.gauss(0, 1) for _ in ms]
    for k, m in enumerate(ms):
        s *= math.exp(0.006 + 0.045 * rnd.gauss(0, 1))
        o *= math.exp(0.08 * shocks[k])
        lead = shocks[k - 4] if k >= 4 else 0.0
        c *= 1 + 0.002 + 0.0015 * lead + 0.001 * rnd.gauss(0, 1)
        i *= 1 + 0.002 + 0.006 * rnd.gauss(0, 1)
        p *= 1 + 0.001 + 0.002 * rnd.gauss(0, 1)
        n = 0.9 * n + 0.2 * rnd.gauss(0, 1)
        y = max(0.5, y + 0.2 * rnd.gauss(0, 1))
        spx.append((m + "-28", round(s, 2)))
        cpi.append((m + "-01", c))
        ip.append((m + "-01", i))
        pay.append((m + "-01", p))
        oil.append((m + "-15", o))
        nfci.append((m + "-20", n))
        y10.append((m + "-27", y))
        tb.append((m + "-01", max(0.1, y - 1.5)))
    fred = {"CPIAUCSL": cpi, "INDPRO": ip, "PAYEMS": pay, "DCOILWTICO": oil, "NFCI": nfci, "DGS10": y10, "TB3MS": tb,
            "T10Y3M": [(d, v - 3) for d, v in y10]}
    return {"fred": fred, "wh": {"BAMLH0A0HYM2": [(d, 4 + v) for d, v in nfci]}, "spx": spx}


@test
def month_math_and_release_lag():
    assert M.mi("2026-12") - M.mi("2026-01") == 11 and M.ym(M.mi("1999-12") + 1) == "2000-01"
    assert M.shift("2026-01", -1) == "2025-12" and len(M.month_range("1996-01", "2010-12")) == 180
    k = M.monthly_known([("2026-10-01", 3.0), ("2026-11-01", 4.0)], 1)
    assert k == {"2026-11": 3.0, "2026-12": 4.0}, k  # November's CPI is known at the end of December
    assert M.last_in_month([("2026-12-01", 1), ("2026-12-18", 2), ("2027-01-02", 3)]) == {"2026-12": 2.0, "2027-01": 3.0}


@test
def expanding_z_never_looks_ahead():
    ms = M.month_range("1990-01", "2000-12")
    s = {m: float(k % 7) for k, m in enumerate(ms)}
    z1 = M.expanding_z(s, ms)
    s2 = dict(s)
    s2["2000-12"] = 1e6
    z2 = M.expanding_z(s2, ms)
    assert all(abs(z1[m] - z2[m]) < 1e-12 for m in z1 if m < "2000-12")
    assert min(z1) == M.shift(ms[0], 36) and max(abs(v) for v in z2.values()) <= 2.5


@test
def ic_t_counts_overlapping_windows_once():
    assert abs(M.ic_t(0.3, 120, 1) - 0.3 * math.sqrt(118) / math.sqrt(0.91)) < 1e-9
    assert M.ic_t(0.3, 120, 6) < M.ic_t(0.3, 120, 1) / 2


@test
def logistic_fit_finds_the_slope():
    rnd = random.Random(3)
    xs = [rnd.uniform(-1, 1) for _ in range(800)]
    ys = [1 if rnd.random() < 1 / (1 + math.exp(-(0.4 + 2.5 * x))) else 0 for x in xs]
    a, b = M.logistic_fit(xs, ys)
    assert 1.5 < b < 3.5 and 0.0 < a < 0.9, (a, b)
    assert M.logistic_p(a, b, 0.8) > 0.8 > M.logistic_p(a, b, -0.8)


@test
def turn_forecast_uses_known_dropout_months():
    lvl = {}
    v = 100.0
    for k, m in enumerate(M.month_range("2000-01", "2010-12")):
        v *= 1.02 if m[:4] == "2009" and m[5:] <= "03" else 1.002
        lvl[m] = v
    fc = B._yoy_forecast_change(lvl, 6, 5)
    # in late 2009 the big early-2009 months are about to drop out of the 12-month window: forecast a falling YoY
    assert fc["2009-12"] < -3 and abs(fc["2006-06"]) < 0.5, (fc["2009-12"], fc["2006-06"])


@test
def weights_come_only_from_1996_2010():
    inp = synthetic()
    months, P = B.build_panel(inp, "2026-11")
    L = B.legs(P)
    Y = B.outcomes(P, months)
    res = B.fit_and_score(L, months, Y, "2026-11")
    w1 = {g["id"]: g["w"] for g in res["inflation"]["legs"]}
    assert w1.get("oil3", 0) > 0 or w1.get("oil12", 0) > 0, w1  # oil leads CPI in this world and must be found
    # scramble the outcomes after 2010: the weights must not move
    Y2 = {k: dict(v) for k, v in Y.items()}
    for ax in Y2:
        for m in Y2[ax]:
            if m >= B.TEST_FROM:
                Y2[ax][m] = -Y2[ax][m]
    L2 = B.legs(P)
    res2 = B.fit_and_score(L2, months, Y2, "2026-11")
    assert {g["id"]: g["w"] for g in res2["inflation"]["legs"]} == w1
    assert all(0 <= g["w"] <= B.W_CAP for a in res.values() for g in a["legs"])


@test
def calls_follow_the_band():
    inp = synthetic()
    months, P = B.build_panel(inp, "2026-11")
    res = B.fit_and_score(B.legs(P), months, B.outcomes(P, months), "2026-11")
    call = res["risk"]["call"]
    assert call(0.11) == "up" and call(-0.11) == "down" and call(0.05) == "mixed" and call(-0.1) == "mixed"


@test
def build_writes_seven_axes_and_history_from_1996():
    inp = synthetic()
    doc, hist, state = B.build(inp, "2026-12", [], "2026-12-19T00:00:00+00:00")
    assert [a["id"] for a in doc["axes"]] == ["risk", "growth", "inflation", "liquidity", "credit", "rates", "dollar"]
    assert doc["headline"]["text"] and doc["headline"]["risk_call"] in ("up", "down", "mixed", "none")
    assert hist["months"][0] == "1996-01" and hist["months"][-1] == "2026-12"
    assert all(len(v) == len(hist["months"]) for v in hist["axes"].values())
    json.dumps(doc, allow_nan=False)
    json.dumps(hist, allow_nan=False)
    inf = next(a for a in doc["axes"] if a["id"] == "inflation")
    assert inf["test"] and inf["test"]["n"] > 100 and inf["verdict"] in ("edge", "weak edge", "no edge")
    for a in doc["axes"]:
        assert all(set(("id", "name", "source", "w", "tested")) <= set(g) for g in a["legs"])


@test
def the_risk_call_is_the_switch_s_when_it_is_fresh():
    inp = synthetic()
    old, h0, _ = B.build(inp, "2026-11", [], "2026-11-29T00:00:00+00:00")
    ms = M.month_range("1996-01", "2026-11")
    on = [1 if k % 20 < 14 else 0 for k in range(len(ms))]
    sc = [.5 if o else -.4 for o in on]
    on[-1], sc[-1] = 0, .2                                          # the votes lean on, the call still holds at off
    vote = {"id": "vix", "group": "Volatility", "name": "VIX", "votes": True, "vote": -1, "value": 20.0, "moves": 2.0, "record": {"early": {"fall_on": 20.0, "fall_off": 40.0, "luck": 3.0}, "late": None}}
    sw = {"as_of": "2026-11-27", "call": {"state": "off", "since": "2026-10-01", "on": 9, "off": 12, "of": 22, "more": 5, "score": .2}, "months": {"m": ms, "score": sc, "on": on},
          "metrics": [vote, dict(vote, id="btc", votes=False, vote=1)]}
    doc, hist, _ = B.build(dict(inp, switch=sw), "2026-11", [], "2026-11-29T00:00:00+00:00")
    a, h = doc["axes"][0], doc["headline"]
    assert a["call"] == "down" and a["score"] == -B.SIDE and h["risk_call"] == "down" and h["risk"] == "Risk off" and h["by"]["on"] == 9, h
    assert a["before"]["score"] == old["axes"][0]["score"] and hist["risk_before"] == h0["axes"]["risk"] and [x["score"] for x in doc["axes"][1:]] == [x["score"] for x in old["axes"][1:]]
    assert all(v is None or (v > B.CALL_BAND) == bool(o) and abs(v) > B.CALL_BAND for v, o in zip(hist["axes"]["risk"], on)), "never mixed"
    assert a["n_tested"] == 22 and [g["tested"] for g in a["legs"]] == [True, False] and a["drivers"][0]["id"] == "vix"
    json.dumps([doc, hist], allow_nan=False)
    for bad in (None, {}, dict(sw, as_of="2026-11-10"), dict(sw, months={}), dict(sw, call={"state": "?"})):
        d, h2, _ = B.build(dict(inp, switch=bad), "2026-11", [], "2026-11-29T00:00:00+00:00")
        assert d["axes"][0] == old["axes"][0] and "risk_before" not in h2, "without a fresh call the page's own readings make it"


@test
def risk_timing_uses_last_months_call():
    inp = synthetic()
    months, P = B.build_panel(inp, "2026-11")
    res = B.fit_and_score(B.legs(P), months, B.outcomes(P, months), "2026-11")
    res["risk"]["score"] = {m: 0.5 for m in months}
    t = B.risk_timing(res, P, months, "2026-11")
    assert t["test"]["rule"]["months"] == t["test"]["hold"]["months"] > 150
    # force risk off everywhere: the rule must earn exactly the bill rate (no stock months)
    res["risk"]["call"] = lambda s: "down"
    t2 = B.risk_timing(res, P, months, "2026-11")
    assert t2["test"]["rule"]["vol"] < 1.0


@test
def context_rows_read_each_engine_and_tolerate_gaps():
    docs = {"data/crisis-score.json": {"score": 82.9, "band": "ELEVATED", "alarm_at": 85, "as_of": "2026-12-18"},
            "data/regime.json": {"current": {"quadrant": "GOLDILOCKS", "as_of_month": "2026-11", "liquidity_state": "EASY"}},
            "data/combined-score.json": {"board": [{"id": "SPY", "score": 34.2, "read": "hold"}]},
            "data/earnings-growth.json": {"counts": {"growing": 390, "flat": 50, "falling": 57, "n": 497}},
            "data/alarm-board.json": {"blocks": "junk"}, "data/vol-regime.json": None}
    rs = C.rows(docs)
    names = [r["engine"] for r in rs]
    assert names[0] == "Crisis score" and "Combined score, S&P 500" in names and len(rs) == 4, names
    t = C.tally(rs)
    assert t["risk"]["down"] == 1 and t["growth"]["up"] == 2 and t["inflation"]["down"] == 1, t
    assert C.rows({}) == []


@test
def his_liquidity_turn_line_equals_the_chart_and_stands_as_information():
    import gzip
    import json
    fx = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "justhodl-liquidity-history", "tests", "fixtures", "liquidity-turn.json.gz")
    f = json.loads(gzip.decompress(open(fx, "rb").read()))
    y = {k[:7]: v for k, v in (f["fred"]["HQMCB10YRP"].items() if isinstance(f["fred"]["HQMCB10YRP"], dict) else f["fred"]["HQMCB10YRP"])}
    got, chart = B.turn_line(y), f["chart"]
    assert len(got) > 450
    for m, v in got.items():
        assert abs(v - (chart[m] - chart[B.shift(m, -2)])) < 1e-9, m
    rs = C.rows({"data/liquidity-turn.json": {"state": "falling", "since": "2026-06", "copp": -18.3, "generated_at": "2027-01-02T14:36:00Z"}})
    assert len(rs) == 1 and "falling since 2026-06" in str(rs[0]), rs
    assert C.tally(rs)["liquidity"]["down"] == 1


@test
def qe_and_qt_stand_as_information():
    d = {"generated_at": "2027-01-02T14:10:00Z", "now": {"state": "RES", "name": "Reserve purchases", "since": "2026-12-14"}, "next": {"name": "Not in sight"}}
    rs = C.rows({"data/qe-qt.json": d})
    assert len(rs) == 1 and "the next QE: not in sight" in str(rs[0]), rs
    for k, want in (("QT", "down"), ("QE", "up")):
        d["now"]["state"] = k
        assert C.tally(C.rows({"data/qe-qt.json": d}))["liquidity"][want] == 1


if __name__ == "__main__":
    ok = 0
    for fn in TESTS:
        try:
            fn()
            ok += 1
            print("ok  ", fn.__name__)
        except Exception as e:  # noqa: BLE001
            import traceback
            traceback.print_exc()
            print("FAIL", fn.__name__, e)
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)
