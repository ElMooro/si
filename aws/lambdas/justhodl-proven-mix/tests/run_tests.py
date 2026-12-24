"""Tests of px_build (pure rules of justhodl-proven-mix). Run: python3 run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import px_build as B  # noqa: E402
import strict_test as S  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def months(a=1996, b=2026):
    return ["%04d-%02d" % (y, m) for y in range(a, b + 1) for m in range(1, 13)]


def curves(n):
    ms = months()[:n]
    def c(r1, r2):
        out, a, b = [["1995-12-31", 1.0, 1.0]], 1.0, 1.0
        for i, m in enumerate(ms):
            a *= 1 + r1(i)
            b *= 1 + r2(i)
            out.append([m + "-28", a, b])
        return {"curve": out}
    return {"vmq": c(lambda i: 0.012 + (0.03 if i % 7 == 0 else -0.005), lambda i: 0.01 + (0.02 if i % 5 == 0 else -0.004)),
            "bond_mom": c(lambda i: 0.003 + (0.004 if i % 3 == 0 else -0.001), lambda i: 0.002)}, ms


def test_sleeves_take_their_costs_off():
    cv, ms = curves(60)
    s = B.sleeves(cv, [[m, 0.005] for m in ms], {"picks": 0.012, "bondmom": 0.0012})
    m = ms[10]
    raw = B.curve_returns(cv["vmq"]["curve"], 1)[m]
    assert abs(s["picks"][m] - (raw - 0.001)) < 1e-12 and abs(s["carry"][m] - (0.005 - B.CARRY_COST / 12)) < 1e-12
    assert abs(s["sp"][m] - B.curve_returns(cv["vmq"]["curve"], 2)[m]) < 1e-12


def test_mixes_weights_and_balanced_waits_for_three_years():
    cv, ms = curves(120)
    s = B.sleeves(cv, [[m, 0.004 + (0.01 if i % 4 == 0 else -0.002)] for i, m in enumerate(ms)], {})
    have = sorted(set.intersection(*[set(v) for v in s.values()]))
    rows = B.mix_rows(s, have)
    assert len(rows["index"]) == len(have) and len(rows["balanced"]) == len(have) - B.LOOKBACK
    w = rows["balanced"][0][1]
    assert abs(sum(w.values()) - 1) < 1e-3 and w["bondmom"] > w["picks"]     # the calmer sleeve gets more
    m, w3, r3 = rows["three"][5]
    assert abs(r3 - (0.5 * s["picks"][m] + 0.3 * s["bondmom"][m] + 0.2 * s["carry"][m])) < 1e-12


def test_stats_years_and_strict():
    cv, ms = curves(372)
    s = B.sleeves(cv, [[m, 0.004] for m in ms], {})
    have = sorted(set.intersection(*[set(v) for v in s.values()]))
    rows = B.mix_rows(s, have)
    p = B.periods(rows["three"])
    assert p["early"]["months"] == 168 and p["late"]["months"] > 100 and p["late"]["worst"] <= 0
    y = B.years(rows["index"])
    assert "1997" in y and all(len(k) == 4 for k in y)
    rec = S.strict_record(B.strict_rows(rows["three"], rows["index"]), kind="funds", survivor="partly", set_from="1997-01")
    assert rec["verdict"] in ("pass", "after_costs", "weak", "fails") and rec["late"]["months"] > 100
    assert B.curve(rows["index"])[-1][1] > 0


def test_rule_fixed():
    assert B.RULE["fitted"] is False and [m["id"] for m in B.MIXES] == ["index", "proven6040", "three", "balanced", "credit"]


def test_credit_guard_moves_the_picks_into_bonds_on_last_months_reading():
    cv, ms = curves(60)
    s = B.sleeves(cv, [[m, 0.004] for m in ms], {})
    have = sorted(set.intersection(*[set(v) for v in s.values()]))
    wide = B.credit_wide([m + "-28" for m in have], [1.0 if i % 2 else -1.0 for i in range(len(have))])
    rows = B.mix_rows(s, have, wide)["credit"]
    assert rows[0][0] == have[1]                                  # the first month has no reading before it
    for m, w, r in rows[:6]:
        if wide[B.prev_month(m)]:
            assert "picks" not in w and abs(w["bondmom"] - 0.8) < 1e-12 and abs(r - (0.8 * s["bondmom"][m] + 0.2 * s["carry"][m])) < 1e-12
        else:
            assert w == {"picks": 0.5, "bondmom": 0.3, "carry": 0.2}
    assert B.prev_month("2020-01") == "2019-12"


for name, fn in list(globals().items()):
    if name.startswith("test_") and callable(fn):
        t(fn)
print("%d tests passed" % N[0])
