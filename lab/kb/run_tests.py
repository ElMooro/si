"""python3 scripts/khalid_bases/run_tests.py: the rules on made-up names (no network, no real price)"""
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(ROOT, "aws", "shared")]
import numpy as np  # noqa: E402

import kb_build as B  # noqa: E402
import kb_cond as Q  # noqa: E402
import kb_core as K  # noqa: E402
import kb_double as W2  # noqa: E402
import kb_markets as X  # noqa: E402
import kb_tape as M  # noqa: E402

MONTHS = ["%d-%02d" % (y, m) for y in range(2010, 2024) for m in range(1, 13)]


def bank(closes, vol=None, **extra):
    """months of one or more made-up names -> a dense bank"""
    n, t = len(closes), len(closes[0])
    c = np.array(closes, np.float32)
    v = np.array(vol if vol is not None else np.full((n, t), 1e6), np.float32)
    D = {"names": np.array(["N%d" % i for i in range(n)]), "months": MONTHS[:t], "i0": np.zeros(n, int), "cnt": np.full(n, t)}
    D.update(o=c.copy(), h=c * 1.02, l=c * .98, c=c, a=c.copy(), ao=c.copy(), v=v, d=v * c, n=np.full((n, t), 21, np.float32), z=np.full((n, t), 21, np.float32), b=np.zeros((n, t), np.float32),
             x=np.full((n, t), 1.03, np.float32), w=np.full((n, t), .05, np.float32))
    D.update(extra)
    return D


def shape(after, up=1.5, big=5e6, n=108):
    """a flat base that grows quieter, one month of force on heavy volume, then `after`"""
    r = np.random.default_rng(4)
    wob = 10 * np.exp(.09 * np.sin(np.arange(n) * 1.9) * np.linspace(1, .45, n) + r.normal(0, .004, n))
    top = wob.max()
    c = np.r_[wob, [top * up], top * np.array(after)]
    return c.tolist(), [1e6] * n + [big] + [2e6] * len(after), top


def one(c, v, **k):
    D = K.prep(bank([c], [v], **k))
    Ba = K.bases(D)
    E = K.breakouts(D, Ba)
    for e in E:
        e["first"], e["held"], e["fail"] = K.after(D, e)
    return D, Ba, E


def test_his_setup_is_found_and_held():
    c, v, top = shape([1.35, 1.2, 1.05, 1.12])
    D, Ba, E = one(c, v)
    assert len(E) == 1 and E[0]["b"] == 108 and E[0]["L"] >= 96 and abs(E[0]["P"] - top) < 1e-3 and E[0]["force"] >= 2 and 4.9 < E[0]["vol"] < 5.1
    assert E[0]["held"] == [112] and E[0]["fail"] is None                     # touched at 1.05 of the top, held with the month that closed higher
    assert K.stage(D, Ba, E[0], 0) == ("held", "retest held")


def test_each_stage():
    for after, want in (([], "breakout"), ([1.3, 1.02], "testing"), ([1.2, .97], "testing"), ([1.3, 1.6, 2.2, 3.0], "off"), ([1.1, .8, .7], "failed")):
        D, Ba, E = one(*shape(after)[:2])
        assert K.stage(D, Ba, E[0], 0)[0] == want, (after, K.stage(D, Ba, E[0], 0))
    c, v, _ = shape([])
    D, Ba, E = one(c[:-1], v[:-1])
    assert not E and K.stage(D, Ba, None, 0)[0] == "base"


def test_no_volume_no_breakout_unless_the_market_has_none():
    c, v, _ = shape([1.2], big=1.2e6)
    assert not one(c, v)[2]
    D = bank([c])
    for k in ("v", "d"):
        D[k][:] = 0
    assert len(K.breakouts(K.prep(D), K.bases(D))) == 1


def test_a_takeover_bid_is_left_out():
    c, v, _ = shape([1.5, 1.5])
    w, x = np.full((1, len(c)), .05, np.float32), np.full((1, len(c)), 1.03, np.float32)
    w[0, -3:], x[0, 108] = .004, 1.5
    D = K.prep(bank([c], [v], w=w, x=x))
    assert K.pinned(D)[0, -1] and not K.pinned(D)[0, 100]
    rows, _, _ = B.scan(bank([c], [v], w=w, x=x), lambda t: {"n": t, "k": "stock", "ok": True})
    assert rows == []


def test_nothing_later_moves_an_earlier_answer():
    c, v, _ = shape([1.35, 1.2, 1.05, 1.12, 1.4, 2.0, .5])
    full, cut = one(c, v), one(c[:111], v[:111])
    k = ("b", "L", "P", "B", "force", "vol", "tight")
    assert [[e[q] for q in k] for e in full[2] if e["b"] < 111] == [[e[q] for q in k] for e in cut[2]]
    assert (full[1][0][:, :111] == cut[1][0]).all()


def test_days_on_top_of_the_bank():
    D = bank([[10.0] * 30], a=np.full((1, 30), 8.0, np.float32))
    tail = {"2012-07-02": {"N0": [10, 12, 10, 11, 1000, 11, 11]}, "2012-07-03": {"N0": [5.5, 6, 5.4, 6, 3000, 6, 6]}, "2012-07-05": {}}
    M.extend(D, sorted(tail), tail, {"N0": [("2012-07-03", 2.0)]}, {"N0": {"2012-07-02": 1.0}}, {})
    assert D["months"][-1] == "2012-07" and abs(D["c"][0, 29] - 5) < 1e-6 and abs(D["c"][0, 30] - 6) < 1e-6        # two for one: the old closes are halved
    assert abs(D["h"][0, 30] - 6) < 1e-5 and abs(D["l"][0, 30] - 5) < 1e-5 and D["v"][0, 30] == 5000 and D["n"][0, 30] == 3 and D["z"][0, 30] == 2
    assert abs(D["a"][0, 30] / D["a"][0, 29] - (5.5 / 4.0) * (6 / 5.5)) < 1e-4                                     # the payout (1.00 in today's shares) is added back


def test_wrong_days_are_mended():
    z = {k: np.array([10, 10.1, 40, 10.2, 10.1]) for k in "ohlca"}
    z["d"] = np.full(5, 1e4)
    y = M.steady(z)
    assert y["c"].max() < 10.3 and y["h"].max() < 10.3
    r = M.months_of(y, np.array([0, 0, 0, 1, 1]), np.zeros(5))
    assert r["m"].tolist() == [0, 1] and r["n"].tolist() == [3, 2] and r["c"][1] == 10.1


def test_firm_and_fast():
    spans = [{"d": "2015-07-20", "low": "2016-02-11", "fall": -14.0}, {"d": "2018-09-20", "low": "2018-12-24", "fall": -20.0}, {"d": "2020-02-19", "low": "2020-03-23", "fall": -34.0}]
    import datetime as dt
    ep = np.array([[-.01, 5, 1], [-.05, 9999, 1], [-.1, 20, 1]])
    se = np.array([[-.14, 100, 1], [-.2, 70, 1], [-.34, 100, 1]])
    firm, fast, n = Q.firm_fast(ep, se, spans, "2021-02-28", lambda d: dt.date.fromisoformat(d).toordinal())
    assert n == 3 and abs(firm - .25) < 1e-6 and abs(fast - 2 / 3) < 1e-6
    assert Q.firm_fast(ep, se, spans, "2020-01-31", lambda d: dt.date.fromisoformat(d).toordinal())[2] == 2         # the 2020 fall wasn't known then


def test_money_into_funds():
    rows = [("2020-%02d-15" % m, 10.0, 10e6 + 1e6 * (m > 9) * (m - 9)) for m in range(1, 13)] + [("2021-01-15", 5.0, 26e6)]
    c = Q.creations(rows)
    assert abs(sum(v for _, v, _ in c) - 30e6) < 1 and len(c) == 11               # the two-for-one split of the fund is no money
    assert Q.funds_of("Engineering & Construction", "Industrials", {"PAVE", "XLI"}) == ["PAVE"] and Q.funds_of("Nothing known", "Industrials", {"XLI"}) == ["XLI"]


def test_double_bottom_only_once_known():
    down, w = np.linspace(20, 10, 20).tolist(), [10.5, 11.5, 12.4, 12.0, 11, 10.5, 10.3, 10.1, 10.6, 11, 11.8, 12.2, 12.6, 13, 13.5]
    c = down + w
    rows = [("d%02d" % i, v) for i, v in enumerate(c)]
    got = W2.now(rows)
    assert got["s"] == "done" and got["a"][1] == 10 and got["b"][1] == 10.1 and got["top"] == 12.4
    i = c.index(12.6)
    assert W2.now(rows[:i])["s"] == "forming" and W2.now(rows[:i + 1])["s"] == "done" and W2.now(rows[:26]) is None
    found = W2.F.double_bottoms(c)
    assert all(W2.at(found, k)[0] == W2.at(W2.F.double_bottoms(c[:k + 1]), k)[0] for k in range(12, len(c)))


def test_sales_as_filed():
    q = {"quarters": {}}
    for i, e in enumerate(["2019-03-31", "2019-06-30", "2019-09-30", "2019-12-31", "2020-03-31", "2020-06-30", "2020-09-30", "2020-12-31"]):
        q["quarters"][e] = {"datekey": "%s-%s-20" % (e[:4], e[5:7]) if i < 7 else "2021-02-15", "revenue": 100 if i < 4 else 150, "netinc": 5}
    assert B.sales(q, "2021-02-28") == (50.0, 20) and B.sales(q, "2021-02-01") == (None, None)


def test_other_markets_and_coins():
    import datetime as dt
    d0 = dt.date(2017, 8, 17)
    b = {"d0": "2017-08-17", "last": (d0 + dt.timedelta(999)).isoformat(), "coins": {"AAA": {"s": 0, "c": [1.0 + i / 1000 for i in range(1000)], "v": [5.0] * 1000}, "OLD": {"s": 0, "c": [1.0] * 10, "v": [1.0] * 10}}}
    s = X.coins(b, lambda k, x: False)
    assert list(s) == ["AAA"]
    D = X.monthly(s)
    j = D["months"].index("2018-01")
    assert D["n"][0, j] == 31 and abs(D["d"][0, j] - 31 * 5000) < 1 and D["l"][0, j] < D["c"][0, j] == D["h"][0, j]
    assert X.weeks(s["AAA"])[-1][0] == b["last"] or dt.date.fromisoformat(X.weeks(s["AAA"])[-1][0]).weekday() == 6


def test_the_page_row():
    c, v, _ = shape([1.35, 1.2, 1.05, 1.12])
    D = bank([c], [v])
    rows, charts, run = B.scan(D, lambda t: {"n": "Name", "k": "stock", "ok": True})
    x = B.doubles(rows, D, {})[0]
    x["signs"], x["of"] = B.signs(x)
    assert x["st"] == "held" and x["yrs"] >= 8 and 11 < x["far"] < 13 and x["held"] == MONTHS[112] and run == 21 and "ok" not in x
    k = charts["N0"]
    assert k["c"][k["bo"]] == 150 and max(k["c"][k["b0"]:k["b1"] + 1]) == 100 and len(k["c"]) == len(k["v"]) and k["v"][k["bo"]] == 99
    t = B.table(B.order(rows))
    assert len(t["rows"][0]) == len(t["cols"]) == len(set(t["cols"]))


if __name__ == "__main__":
    fs = [f for n, f in sorted(globals().items()) if n.startswith("test_")]
    for f in fs:
        f()
    print("ok %d tests" % len(fs))
