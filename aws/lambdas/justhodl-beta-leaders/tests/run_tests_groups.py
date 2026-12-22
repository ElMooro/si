"""pure tests of bg_build (per market groups; no network, no AWS). Run: python3 tests/run_tests_groups.py"""
import math
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import bg_build as G  # noqa: E402
import bl_build as B  # noqa: E402

TESTS = []


def t(f):
    TESTS.append(f)
    return f


def days(start, end, weekdays=True):
    d, stop, out = date.fromisoformat(start), date.fromisoformat(end), []
    while d <= stop:
        if not weekdays or d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def group(seed=3, n_names=30, start="1993-01-04", end="2026-12-15"):
    """A leader factor, names with known betas to it, sizes falling with the index (name 0 the largest)."""
    rnd = random.Random(seed)
    cal = days(start, end)
    f = [rnd.gauss(0.0003, 0.01) for _ in cal]
    names, true_beta = {}, {}
    for k in range(n_names):
        b = 0.3 + 2.4 * ((k * 7) % n_names) / (n_names - 1)
        true_beta["N%02d" % k] = b
        r = G.nan_array(len(cal))
        size = G.nan_array(len(cal))
        for i in range(1, len(cal)):
            r[i] = b * f[i] + rnd.gauss(0, 0.006)
            size[i] = 1000.0 / (k + 1) * (1 + 0.1 * rnd.random())
        names["N%02d" % k] = {"r": r, "size": size, "extra": False}
    return cal, f, names, true_beta


@t
def leaders_are_the_largest_and_betas_the_highest_beta():
    cal, f, names, tb = group()
    lr, br, months = G.pick(cal, names, G.BASE)
    last = months[-1]
    leaders = [x for x, _ in last[1]]
    assert leaders == ["N00", "N01", "N02", "N03", "N04"], leaders
    assert all(w <= 0.40 + 1e-9 for _, w in last[1]), last[1]
    picked = [x for x, _, _ in last[2]]
    rest = sorted((tb[x] for x in names if x not in leaders), reverse=True)
    cut = rest[len(picked) - 1]
    assert all(tb[x] >= cut - 0.25 for x in picked), (picked, [tb[x] for x in picked], cut)
    assert not set(picked) & set(leaders)


@t
def members_only_when_eligible_that_day():
    cal, f, names, tb = group()
    me = G.month_ends(cal)
    late = me[len(me) // 2]

    def elig(t, i):
        return t != "N00" or i >= late
    lr, br, months = G.pick(cal, names, G.BASE, eligible=elig)
    for d, lw, bs in months:
        if d < cal[late]:
            assert "N00" not in [x for x, _ in lw] and "N00" not in [x for x, _, _ in bs], d
    assert "N00" in [x for x, _ in months[-1][1]]


@t
def no_look_ahead_in_members_or_percentile():
    cal, f, names, tb = group(seed=5)
    cut = len(cal) - 400
    lr, br, months = G.pick(cal, names, G.BASE)
    a = G.analyze(cal, lr, br, G.BASE)
    short = {k: {"r": v["r"][:cut], "size": v["size"][:cut], "extra": False} for k, v in names.items()}
    lr2, br2, months2 = G.pick(cal[:cut], short, G.BASE)
    a2 = G.analyze(cal[:cut], lr2, br2, G.BASE)
    m_full = [m for m in months if m[0] < cal[cut - 30]]
    assert m_full[:-1] == months2[:len(m_full) - 1]
    for i in range(cut - 60):
        p, q = a["pct"][i], a2["pct"][i]
        assert (p is None and q is None) or abs(p - q) < 1e-9, (i, p, q)


@t
def sideways_band_scales_with_the_leaders_volatility():
    cal, f, names, tb = group(seed=9)
    calm = G.array("d", [G.NAN] + [x * 0.5 for x in f[1:]])
    wild = G.array("d", [G.NAN] + [x * 3.0 for x in f[1:]])
    beta = G.array("d", [G.NAN] + [x * 1.5 for x in f[1:]])
    a1, a2 = G.analyze(cal, calm, beta, G.BASE), G.analyze(cal, wild, beta, G.BASE)
    i = len(cal) - 1
    assert a2["band"][i] > 5 * a1["band"][i], (a1["band"][i], a2["band"][i])
    share1 = sum(1 for x in a1["side"] if x) / len(cal)
    share2 = sum(1 for x in a2["side"] if x) / len(cal)
    assert abs(share1 - share2) < 0.05, (share1, share2)


@t
def us_group_matches_the_dec_18_build():
    rnd = random.Random(7)
    cal = days("1990-01-02", "2026-12-15")
    mret = [rnd.gauss(0.0003, 0.01) for _ in cal]
    spx, v = [], 100.0
    for r in mret:
        v *= 1 + r
        spx.append(v)
    closes = {B.LEADER: list(zip(cal, spx))}
    for k, s in enumerate(B.BASKET):
        b = 0.4 + 2.2 * k / (len(B.BASKET) - 1)
        px, w = [], 50.0
        for r in mret:
            w *= 1 + b * r + rnd.gauss(0, 0.008)
            px.append(w)
        closes[s] = list(zip(cal, px))
    fund, w = [], 30.0
    for d, r in zip(cal, mret):
        w *= 1 + 1.6 * r + rnd.gauss(0, 0.004)
        fund.append((d, w) if d >= "2011-05-05" else (d, None))
    closes[B.FUND] = [x for x in fund if x[1]]
    doc, ser = B.build(closes)
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source", "lambda_function.py")).read()
    ns = {}
    code = src[src.index("def us_returns(closes):"):src.index("\ndef run(event=None):")]
    exec(compile("import bl_build as B\nimport bg_build as G\n" + code, "us_returns", "exec"), ns)
    ucal, lr, br = ns["us_returns"](closes)
    rule = G.GROUP["us"]["rule"]
    a = G.analyze(ucal, lr, br, rule)
    s = G.series(ucal, a, [], rule)
    off = s["d"].index(ser["d"][0])
    for k in range(0, len(ser["d"]), 97):
        assert s["d"][off + k] == ser["d"][k]
        assert s["pct"][off + k] == ser["pct"][k], (ser["d"][k], s["pct"][off + k], ser["pct"][k])
        assert s["side"][off + k] == ser["side"][k]
    assert [x[0] for x in s["signals"]] == [e["d"] for e in doc["events"]]
    c = G.compact(a["record"], rule)
    old = B.compact(doc["record"])
    for part in ("train", "test"):
        assert c[part]["n"] == old[part]["n"] and c[part]["sig63"] == old[part]["sig63"], (part, c[part], old[part])


@t
def crypto_filters_by_rule():
    cal = days("2018-01-01", "2020-12-31", weekdays=False)
    rnd = random.Random(1)
    btc, v = [], 10000.0
    for _ in cal:
        v *= 1 + rnd.gauss(0, 0.03)
        btc.append(v)
    eth = [x / 20 for x in btc]
    A = lambda xs: G.array("d", xs)  # noqa: E731
    stable = A([1 + rnd.gauss(0, 0.004) for _ in cal])
    wrapped = A([x * (1 + rnd.gauss(0, 0.004)) for x in btc])
    alt = A([x / 5000 * (1 + rnd.gauss(0, 0.2)) for x in btc])
    assert G.crypto_kind("foo", stable, A(btc), A(eth)) == "stable"
    assert G.crypto_kind("bar", wrapped, A(btc), A(eth)) == "wrapped"
    assert G.crypto_kind("baz", alt, A(btc), A(eth)) == "alt"
    assert G.crypto_kind("usdc", alt, A(btc), A(eth)) == "stable"
    assert G.crypto_kind("paxg", alt, A(btc), A(eth)) == "gold"
    assert G.crypto_kind("btc", A(btc), A(btc), A(eth)) == "leader"


@t
def named_leaders_weighted_by_market_value():
    cal, f, names, tb = group(seed=11, n_names=20, start="2012-01-01")
    names["btc"] = {"r": names["N05"]["r"], "size": G.array("d", [9000.0] * len(cal)), "extra": False}
    names["eth"] = {"r": names["N06"]["r"], "size": G.array("d", [3000.0] * len(cal)), "extra": False}
    lr, br, months = G.pick(cal, names, dict(G.CRYPTO, beta_days=252, beta_min_obs=200), leaders_named={"btc", "eth"})
    lw = dict(months[-1][1])
    assert set(lw) == {"btc", "eth"} and abs(lw["btc"] - 0.75) < 1e-6, lw
    assert not {"btc", "eth"} & {x for x, _, _ in months[-1][2]}


@t
def edge_needs_both_halves():
    def part(ns, sa, ba, su=60, bu=55):
        return {"signal": {"n": ns, "h63": {"n": ns, "avg": sa, "up": su}}, "every_day": {"n": 999, "h63": {"n": 999, "avg": ba, "up": bu}}}
    r = G.BASE
    assert G.edge({"train": part(10, 3, 2), "test": part(8, 4, 2)}, r) == "tested"
    assert G.edge({"train": part(10, 1, 2), "test": part(8, 4, 2)}, r) == "later_only"
    assert G.edge({"train": part(10, 3, 2), "test": part(8, 1, 2)}, r) == "early_only"
    assert G.edge({"train": part(10, 1, 2, 50, 55), "test": part(8, 1, 2, 50, 55)}, r) == "warning"
    assert G.edge({"train": part(10, 1, 2, 60, 55), "test": part(8, 1, 2, 50, 55)}, r) == "none"
    assert G.edge({"train": part(2, 3, 2), "test": part(3, 4, 2)}, r) == "few"


@t
def every_group_has_a_rule_and_the_rule_is_the_same():
    ids = [g["id"] for g in G.GROUPS]
    assert len(ids) == len(set(ids)) and ids[0] == "us" and "crypto" in ids
    for g in G.GROUPS:
        r = g["rule"]
        assert r["pct"] == 80 and r["strong"] == 90, g["id"]
        assert g["leaders"] and g["betas"], g["id"]
    assert G.GROUP["us"]["rule"]["side_fixed"] == 3.0
    assert all(g["rule"]["side_fixed"] is None for g in G.GROUPS if g["id"] != "us")
    assert G.group_for("Technology", "Semiconductors") == "semis"
    assert G.group_for("Technology", "Software - Application") == "tech"
    assert G.group_for("Basic Materials", "Gold") == "gold"
    assert G.group_for("Financial Services", "Banks - Regional") == "banks"
    assert G.group_for("", "", small=True) == "small"


@t
def series_is_serialisable_and_starts_with_both_lines():
    cal, f, names, tb = group(seed=13)
    lr, br, months = G.pick(cal, names, G.BASE)
    a = G.analyze(cal, lr, br, G.BASE)
    s = G.series(cal, a, months, G.BASE)
    import json
    json.dumps(s, allow_nan=False)
    assert s["L"][0] == 100.0 and s["B"][0] == 100.0
    assert len(s["d"]) == len(s["L"]) == len(s["B"]) == len(s["pct"]) == len(s["side"])
    assert s["members"] and len(s["members"][-1][1]) == 5


if __name__ == "__main__":
    bad = 0
    for f in TESTS:
        try:
            f()
            print("ok  ", f.__name__)
        except Exception as e:  # noqa: BLE001
            bad += 1
            import traceback
            traceback.print_exc()
            print("FAIL", f.__name__, e)
    if bad:
        sys.exit(1)
    print("%d group tests passed" % len(TESTS))
