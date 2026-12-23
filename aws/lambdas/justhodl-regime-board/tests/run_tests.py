"""Tests for justhodl-regime-board (no network): python3 tests/run_tests.py"""
import copy
import math
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))
import rb_core as C  # noqa: E402
import rb_universe as U  # noqa: E402

PASSED, FAILED = [], []


def check(name, fn):
    try:
        fn()
        PASSED.append(name)
    except Exception as e:  # noqa: BLE001
        FAILED.append((name, repr(e)))


def synth(seed=3, start="1985-01", end="2026-11"):
    """Regime readings as random walks; asset UP does well after wide credit spreads, DOWN does badly, the rest noise."""
    rnd = random.Random(seed)
    grid = C.month_range(start, end)
    raw = {k: {} for k in ("ff", "tb3", "gs10", "cpi", "core", "m2", "nfci", "baa10y", "vix", "spx", "jp3m", "usdjpy", "dollar", "unrate", "indpro")}
    st = {"ff": 5.0, "gs10": 6.0, "cpi": 100.0, "core": 100.0, "m2": 1000.0, "nfci": 0.0, "baa10y": 2.0, "vix": 18.0,
          "spx": 300.0, "jp3m": 1.0, "usdjpy": 120.0, "dollar": 90.0, "unrate": 5.5, "indpro": 80.0}
    px = {s: {} for s in ("SPY", "UP", "DOWN", "N1", "N2", "N3", "N4", "N5")}
    lv = {s: 100.0 for s in px}
    for m in grid:
        st["ff"] = max(0.0, st["ff"] + rnd.gauss(0, 0.2))
        st["gs10"] = max(0.5, st["gs10"] + rnd.gauss(0, 0.2))
        st["cpi"] *= 1 + 0.002 + rnd.gauss(0, 0.002)
        st["core"] *= 1 + 0.002 + rnd.gauss(0, 0.001)
        st["m2"] *= 1 + 0.005 + rnd.gauss(0, 0.004)
        st["nfci"] += rnd.gauss(0, 0.1) - 0.05 * st["nfci"]
        st["baa10y"] = max(0.5, st["baa10y"] + rnd.gauss(0, 0.15) - 0.04 * (st["baa10y"] - 2.0))
        st["vix"] = max(9.0, st["vix"] + rnd.gauss(0, 2.0) - 0.1 * (st["vix"] - 18))
        st["jp3m"] = max(-0.5, st["jp3m"] + rnd.gauss(0, 0.1))
        st["usdjpy"] *= math.exp(rnd.gauss(0, 0.02))
        st["dollar"] *= math.exp(rnd.gauss(0, 0.015))
        st["unrate"] = max(3.0, st["unrate"] + rnd.gauss(0, 0.1) - 0.02 * (st["unrate"] - 5.5))
        st["indpro"] *= 1 + 0.002 + rnd.gauss(0, 0.005)
        b = st["baa10y"] - 2.0
        lv["SPY"] *= math.exp(0.006 + rnd.gauss(0, 0.04))
        lv["UP"] *= math.exp(0.004 + 0.02 * b + rnd.gauss(0, 0.02))
        lv["DOWN"] *= math.exp(0.004 - 0.02 * b + rnd.gauss(0, 0.02))
        for s in ("N1", "N2", "N3", "N4", "N5"):
            lv[s] *= math.exp(0.004 + rnd.gauss(0, 0.03))
        st["spx"] = lv["SPY"]
        for k in raw:
            src = {"tb3": st["ff"]}.get(k, st.get(k))
            raw[k][m] = src
        for s in px:
            px[s][m] = lv[s]
    return grid, raw, px


def build(grid, raw, px):
    feats = C.build_features(raw)
    zb = C.ZBank(feats, grid)
    paths = C.Paths(grid, px, raw["tb3"])
    return feats, zb, paths, C.Usual(paths)


def t_months():
    assert C.mi("1996-01") == 1996 * 12 and C.ms(C.mi("2026-12")) == "2026-12"
    assert C.add_months("2026-11", 3) == "2027-02" and C.add_months("2001-01", -1) == "2000-12"
    assert C.month_range("2025-11", "2026-02") == ["2025-11", "2025-12", "2026-01", "2026-02"]
    assert C.to_monthly([("2026-01-05", 1), ("2026-01-30", 3), ("2026-02-02", "4")], "last") == {"2026-01": 3, "2026-02": 4.0}
    assert C.to_monthly([("2026-01-05", 1), ("2026-01-30", 3)], "avg") == {"2026-01": 2}


def t_features_lag():
    grid, raw, px = synth()
    feats = C.build_features(raw)
    assert set(feats) == set(C.FEATURE_KEYS), set(C.FEATURE_KEYS) ^ set(feats)
    # CPI is lagged a month: the 12-month rate at 2010-06 uses the May and the prior May index
    v = feats["cpi"]["2010-06"]
    want = (raw["cpi"]["2010-05"] / raw["cpi"]["2009-05"] - 1) * 100
    assert abs(v - want) < 1e-9
    assert all(m >= C.FEATURE_FROM for s in feats.values() for m in s)
    for k, pil, *_ in C.FEATURES:
        assert pil in dict(C.PILLARS)


def t_z_uses_only_the_past():
    grid, raw, px = synth()
    feats = C.build_features(raw)
    zb = C.ZBank(feats, grid)
    st = zb.stats("2005-06")
    raw2 = copy.deepcopy(raw)
    for k in raw2:
        for m in raw2[k]:
            if m > "2005-06":
                raw2[k][m] = raw2[k][m] * 3 + 7
    zb2 = C.ZBank(C.build_features(raw2), grid)
    st2 = zb2.stats("2005-06")
    for k in st:
        assert abs(st[k][0] - st2[k][0]) < 1e-9 and abs(st[k][1] - st2[k][1]) < 1e-9, k


def t_no_lookahead_in_a_read():
    grid, raw, px = synth()
    feats, zb, paths, usual = build(grid, raw, px)
    syms = sorted(px)
    a = C.read_month(zb, paths, usual, "2008-06", syms)
    raw2, px2 = copy.deepcopy(raw), copy.deepcopy(px)
    for s in px2:
        for m in px2[s]:
            if m > "2008-06":
                px2[s][m] *= 1.5 if s == "UP" else 0.5
    for k in raw2:
        for m in raw2[k]:
            if m > "2008-06":
                raw2[k][m] += 1.0
    feats2, zb2, paths2, usual2 = build(grid, raw2, px2)
    b = C.read_month(zb2, paths2, usual2, "2008-06", syms)
    assert a["analogs"] == b["analogs"]
    for s in a["rows"]:
        assert abs(a["rows"][s]["score"] - b["rows"][s]["score"]) < 1e-12, s
    for h, an in a["analogs"].items():
        assert all(C.mi(m) + h <= C.mi("2008-06") for m, _ in an), h
        ms_ = sorted(C.mi(m) for m, _ in an)
        assert all(b_ - a_ >= C.GAP for a_, b_ in zip(ms_, ms_[1:]))
        assert len(an) == C.K


def t_outcomes():
    grid = C.month_range("2000-01", "2000-06")
    px = {"A": dict(zip(grid, [100, 110, 99, 121, 121, 130]))}
    paths = C.Paths(grid, px, {m: 0.0 for m in grid})
    f = paths.fwd("A", 3)
    ex, tot, dd = f[0]
    assert abs(tot - 0.21) < 1e-9 and abs(ex - 0.21) < 1e-9 and abs(dd - (99 / 110 - 1)) < 1e-9
    assert f[3] is None and f[4] is None
    paths2 = C.Paths(grid, px, {m: 12.0 for m in grid})
    ex2, tot2, _ = paths2.fwd("A", 3)[0]
    assert abs((tot2 - ex2) - (1.01 ** 3 - 1)) < 1e-9
    assert abs(paths.ret1("A", 0) - 0.1) < 1e-12 and paths.ret1("A", 5) is None


def t_shrink_and_hold():
    grid = C.month_range("1990-01", "2000-12")
    px = {"A": {}}
    v = 100.0
    for i, m in enumerate(grid):
        v *= 1.02 if i % 2 else 0.995
        px["A"][m] = v
    paths = C.Paths(grid, px, {m: 0.0 for m in grid})
    usual = C.Usual(paths)
    idx = list(range(1, 49, 2))  # the month after each of these is a losing one
    r = C.horizon_read(paths, usual, "A", 1, idx, 100)
    assert r["n"] == 24 and r["raw_excess"] < 0 < r["usual_excess"]
    assert r["raw_excess"] < r["exp_excess"] < r["usual_excess"]
    assert abs(r["exp_excess"] - (24 * r["raw_excess"] + 12 * r["usual_excess"]) / 36) < 1e-12
    assert C.horizon_read(paths, usual, "A", 1, idx[:5], 100) is None
    reads = {1: {"h": 1, "exp_excess": -0.01, "hit": 0.3, "score": -1.0}, 3: {"h": 3, "exp_excess": 0.02, "hit": 0.6, "score": 0.8},
             6: {"h": 6, "exp_excess": 0.03, "hit": 0.4, "score": 1.5}, 12: None}
    assert C.best_hold(reads)["h"] == 3
    assert C.asset_score({1: {"h": 1, "exp_excess": -0.01, "hit": 0.3, "score": -1.0}, 3: None, 6: None, 12: None}) == (-1.0, None)


def t_spearman():
    assert abs(C.spearman([1, 2, 3, 4, 5], [10, 20, 30, 40, 50]) - 1) < 1e-12
    assert abs(C.spearman([1, 2, 3, 4, 5], [5, 4, 3, 2, 1]) + 1) < 1e-12
    assert C.spearman([1, 2], [1, 2]) is None
    assert C.ranks([3, 1, 3, 2]) == [2.5, 0.0, 2.5, 1.0]


def t_walk_forward_finds_a_planted_link():
    grid, raw, px = synth(seed=11)
    feats, zb, paths, usual = build(grid, raw, px)
    groups = {"test": sorted(px)}
    t0 = time.time()
    out, tl = C.walk_forward(zb, paths, usual, groups, test_from="2001-01", test_to="2026-10", top_n=2)
    g = out["test"]
    ic3 = g["ic"][3]
    assert ic3 and ic3["months"] > 200 and ic3["ic"] > 0.05, ic3
    a = g["asset"]
    # UP is picked more often after wide spreads; its picks beat bills more often than DOWN's
    assert a.get("UP", {}).get("picked", 0) > 0
    assert g["portfolio"] and g["portfolio"]["months"] > 200
    assert g["strict"]["kind"] == "funds" and g["strict"]["survivor"] == "partly" and g["strict"]["late"]["months"] > 150
    assert tl[0]["m"] == "2001-01" and "test" in tl[0]["top"]
    assert time.time() - t0 < 120


def t_members_limit_the_test():
    grid, raw, px = synth(seed=5)
    feats, zb, paths, usual = build(grid, raw, px)
    syms = sorted(px)
    keep = set(syms[:3])
    out, tl = C.walk_forward(zb, paths, usual, {"g": syms}, test_from="2020-01", test_to="2021-12", top_n=2,
                             members={"g": lambda m: keep})
    assert all(set(x["top"]["g"]) <= keep for x in tl)
    assert all(p["s"] in keep for p in out["g"]["recent_picks"])


def t_describe():
    grid, raw, px = synth()
    feats = C.build_features(raw)
    d = C.describe(feats, "2020-06")
    assert set(d) <= set(dict(C.PILLARS)) and "rates" in d and "inflation" in d
    for v in d.values():
        assert v and v[0].isupper(), v


def t_universe():
    assert U.ASSET_CLASSES[0][0] == "SPY"
    seen = set()
    for sym, name, cls, chain in U.ASSET_CLASSES:
        assert sym not in seen
        seen.add(sym)
        assert chain and chain[-1][0] == sym or sym in U.PRICE_SERIES, sym
        froms = [c[1] for c in chain]
        assert froms == sorted(froms), sym
    assert U.SECTORS[0][0] == "XLK" or "XLK" in [s for s, _ in U.SECTORS]
    # splice: fund returns before the ETF's month, the ETF's after; never overlapping
    a = {"2000-01": 10.0, "2000-02": 11.0, "2000-03": 12.1, "2000-04": 12.1}
    b = {"2000-03": 50.0, "2000-04": 55.0}
    sp = U.splice([("A", "1990-01", a), ("B", "2000-03", b)])
    assert abs(sp["2000-02"] / sp["2000-01"] - 1.1) < 1e-12 and abs(sp["2000-03"] / sp["2000-02"] - 1.1) < 1e-12
    assert abs(sp["2000-04"] / sp["2000-03"] - 1.1) < 1e-12
    assert U.splice_note([("A", "1990-01", a), ("B", "2000-03", b)]).startswith("A from 2000-01")


def t_edge_levels():
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))
    import lambda_function as L
    test = {"a": {"ic": {"1": {"t": 2.4}, "3": {"t": 1.1}}, "portfolio": {"top": {"cagr": 0.14}, "group": {"cagr": 0.08}}},
            "b": {"ic": {"3": {"t": 1.3}}, "portfolio": {"top": {"cagr": 0.10}, "group": {"cagr": 0.09}}},
            "c": {"ic": {"1": {"t": 2.5}}, "portfolio": {"top": {"cagr": 0.07}, "group": {"cagr": 0.10}}},
            "d": {"ic": {"12": {"t": 3.0}}, "portfolio": None}}
    e = L.edge_of(test, {"a": "A"})
    assert [e[g]["level"] for g in "abcd"] == ["tested", "weak", "none", "none"], e
    assert e["a"]["h"] == 1 and "14.0% a year" in e["a"]["words"] and e["d"]["t"] is None


def t_expected_starts_from_the_assets_own_usual():
    """Method 1.2: a quiet asset is not lifted to the group's average, no loss is larger than the money put in, and the
    record is run with the same rule the tables use."""
    import lambda_function as L
    import rb_signals as S
    grid, raw, px = synth(seed=7)
    rnd = random.Random(1)
    v, w = 100.0, 100.0
    px["QUIET"], px["WILD"] = {}, {}
    for m in grid:
        v *= 1 + raw["tb3"][m] / 1200.0 + 0.0005 + rnd.gauss(0, 0.002)      # bills and half a point a year
        px["QUIET"][m] = v
        if m >= "2016-01":
            w *= math.exp(0.02 + rnd.gauss(0, 0.45))
            px["WILD"][m] = w
    feats, zb, paths, usual = build(grid, raw, px)
    syms, t = sorted(px), "2026-10"
    reads = {m: C.read_month(zb, paths, usual, m, syms) for m in grid if "2008-01" <= m <= t}
    _, per = S.build(paths, usual, {"g": syms}, reads, start="2008-01", last=t)
    rows, rd = per[t]["g"]
    old = S.rows_from(rd, "1.1")
    _, own, sd = usual.upto("QUIET", 12, paths.pos[t] - 12)
    new12, old12 = rows["QUIET"]["reads"][12]["exp_excess"], old["QUIET"]["reads"][12]["exp_excess"]
    assert abs(new12 - own) < 0.01 < old12 - own, (own, new12, old12)
    assert abs(rows["QUIET"]["score"]) < 0.02
    assert set(rows) == set(old)
    for s in rows:
        for h, b in rows[s]["reads"].items():
            ls = usual.log_sd(s, h, paths.pos[t] - h)
            bad, good, beat = C.outcome_range(b["exp_excess"] + 0.04, 0.04, ls)
            assert -1 < bad < b["exp_excess"] + 0.04 < good or s == "WILD", (s, h, bad, good)
            assert bad > -1 and 0 < beat < 1
    r = L.read_row("WILD", "Wild", "assets", "Coin", reads[t]["rows"].get("WILD"), t, blend=rows["WILD"], bill={h: 0.04 * h / 12 for h in C.HORIZONS},
                   log_sd=lambda h: usual.log_sd("WILD", h, paths.pos[t] - h))
    assert all(x["p10"] is not None and x["p10"] > -1 and x["p90"] > x["p10"] for x in r["h"].values()), r["h"]
    assert C.outcome_range(0.05, 0.04, None) == (None, None, None) and C.outcome_range(-1.0, 0.04, 0.2) == (None, None, None)
    # a narrow spread reads as before: mean 10%, spread 10%, bills 4%
    bad, good, beat = C.outcome_range(0.10, 0.04, 0.0909)
    assert abs(bad + 0.025) < 0.01 and abs(good - 0.23) < 0.01 and abs(beat - 0.72) < 0.02, (bad, good, beat)
    assert L.METHOD == "1.2"
    src = (Path(__file__).resolve().parents[1] / "source" / "lambda_function.py").read_text(encoding="utf-8")
    assert '"tested_method": method' in src


for name, fn in list(globals().items()):
    if name.startswith("t_") and callable(fn):
        check(name, fn)
for name, err in FAILED:
    print("FAIL", name, err)
print("%d passed, %d failed" % (len(PASSED), len(FAILED)))
sys.exit(1 if FAILED else 0)
