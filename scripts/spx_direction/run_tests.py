#!/usr/bin/env python3
"""the direction gauges' own tests: run before every build, on made-up numbers only."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "khalid_ind")]
import numpy as np  # noqa: E402
import build as B  # noqa: E402
import gauges as G  # noqa: E402
import read as RD  # noqa: E402
import record as R  # noqa: E402
import together as TG  # noqa: E402


def test_days_and_changes():
    assert G.ds(G.dn("2026-02-28")) == "2026-02-28" and G.ds(G.month_end("2024-02")) == "2024-02-29" and G.month_end("2025-12") == G.dn("2025-12-31")
    q = G.dn("2026-07-01")
    assert [G.ds(G.months([(q, 1.0)], 40, n)[0][0]) for n in (0, 1, 3)] == ["2026-07-01", "2026-07-31", "2026-09-30"]
    p = [(i, 100.0 + i) for i in range(400)]
    c = G.change(p, 365)
    assert c[0][0] == 365 and abs(c[0][1] - 365.0) < 1e-9 and G.at(p, 399.5, 5) == 499.0 and G.at(p, 500, 5) is None
    assert G.mean(p, 3)[0] == (2, 101.0)


def test_a_revised_figure_is_read_as_first_known():
    # May was first printed 100, then corrected to 90 in August: a change worked out in July still uses 100
    rows = [("2020-05-01", "2020-06-10", "2020-08-09", 100.0), ("2020-05-01", "2020-08-10", "9999-12-31", 90.0), ("2020-06-01", "2020-07-10", "9999-12-31", 110.0), ("2020-07-01", "2020-08-10", "9999-12-31", 99.0)]
    v = G.vintage(rows, G.growth(1))
    assert [(G.ds(a), G.ds(k), round(x, 1)) for a, k, x in v] == [("2020-06-30", "2020-07-10", 10.0), ("2020-07-31", "2020-08-10", -10.0)]


def test_place_looks_back_only():
    rng = np.random.default_rng(1)
    p = [(i * 7, i * 7 + 10, float(x)) for i, x in enumerate(rng.normal(size=600))]
    a, b = G.place(p), G.place(p[:400])
    assert a[:len(b)] == b and b[0][0] == p[0][1] + 7 * 157 and all(0 <= x <= 100 for _, x in a)


def market(n=9500, seed=3):
    rng = np.random.default_rng(seed)
    d = np.array([x for x in range(G.dn("1990-01-01"), G.dn("1990-01-01") + n * 2) if (x + 3) % 7 < 5][:n])
    return d, 100 * np.exp(np.cumsum(rng.normal(.0003, .01, n))), rng


def test_record_finds_a_real_link_and_not_a_made_up_one():
    d, px, rng = market()
    ahead = np.append(px[63:] / px[:-63] - 1, np.zeros(63))                     # a gauge that really sees three months ahead
    good = {"p": [(int(a), int(a), float(v + rng.normal(0, .05))) for a, v in zip(d, ahead)], "up": 1, "redrawn": False, "judge": None}
    noise = {"p": [(int(a), int(a), float(v)) for a, v in zip(d, np.convolve(rng.normal(size=len(d) + 99), np.ones(100) / 10, "valid"))], "up": 1, "redrawn": False, "judge": None}
    flip = dict(good, p=[(a, k, -v) for a, k, v in good["p"]], up=-1)
    S, tried, best = R.judge({"good": good, "noise": noise, "flip": flip}, px, d)
    assert tried == 15 and best[0] in ("good", "flip") and "noise" not in best and S["good"]["v"] == "edge", S["good"]
    assert S["good"]["q"]["3m"][:2] == S["flip"]["q"]["3m"][:2] and S["good"]["q"]["3m"][1] > 65
    h = R.hopeful(good, d)
    assert np.isnan(h[:700]).all() and abs(np.nanmean(h) - 50) < 12
    total = [(int(a), float(v)) for a, v in zip(d, px)]
    hold, rule = R.cash(None, d, total, [(int(d[0]), 0.0)]), R.cash(h, d, total, [(int(d[0]), 0.0)])
    assert rule[0] > hold[0] and rule[1] > hold[1] and R.cash(np.where(d < G.dn("2011-01-01"), np.nan, 50.0), d, total, [(int(d[0]), 0.0)])[0] is None
    late = dict(good, p=[(a, k + 40, v) for a, k, v in good["p"]])                                   # a later release may not count earlier
    x, y = R.hopeful(late, d), h
    i = 5000
    j = int(np.searchsorted(d, d[i] - 40, "right")) - 1
    assert abs(x[i] - y[j]) < 1e-9
    t = TG.together([h, R.hopeful(noise, d), R.hopeful(flip, d)] * 4, px, d)
    assert t["3m"]["all"][1] > 60 and t["3m"]["record"][1] > 60


def test_formulas():
    assert set(G.JUDGE) <= set(G.RULES) and all(u in (1, -1) for u, _, _ in G.RULES.values()) and len(G.RULES) == 51
    up = [(G.dn("%d-%02d-15" % (y, m)), 100.0 * 1.01 ** (12 * (y - 1950) + m)) for y in range(1950, 2020) for m in range(1, 13)]
    s = G.season(up)
    assert abs(s[-1][1] - (1.01 ** 6 - 1) * 100) < 1e-6                         # a market that rises 1% every month has no season
    doc = {"monthly": {str(i): {"start": "2020-01", "v": [5.0] * 6 + [4.0 if i < 12 else 5.5 if i < 15 else 5.0] * 6} for i in range(20)}}
    assert abs(G.cuts(doc)[0][1] - 45.0) < 1e-9
    flat = [["2020-01-%02d" % d, 3.0, 0.0, 0.0, 0.0, 1.0, 2.0] for d in range(1, 20)]
    assert all(abs(v - 1.0) < 1e-9 for _, v in G.forward_gap(flat, [("2020-01-%02d" % d, 2.0) for d in range(1, 20)]))
    now = {"2020-%02d-01" % m: 4.0 for m in range(1, 13)}
    now.update({"2021-01-01": 4.0, "2021-02-01": 4.3, "2021-03-01": 4.6, "2021-04-01": 4.9})
    assert abs(G.rise(now)[1] - .6) < 1e-9


def test_files():
    g = {"p": [(10, 11, 1.0), (12, 13, 2.0), (400, 401, 3.0)] + [(400 + i, 401 + i, 3.0 + i) for i in range(1, 1200)], "up": -1, "redrawn": True, "judge": None}
    s, f = B.one(g)
    assert s["t"] == 1599 and s["r"] == 1 and s["h"] < 1 and s["a"] == 3.0 + 1199 - 365 and f["d"] + sum(f["g"]) == 1599 and len(f["v"]) == len(f["g"]) + 1
    try:
        RD.Sources.put(object.__new__(RD.Sources), "data/other.json", {})
    except AssertionError:
        return
    raise AssertionError("it may write only its own files")


if __name__ == "__main__":
    for n, t in sorted(globals().items()):
        if n.startswith("test_"):
            t()
            print("ok", n)
