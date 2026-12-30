"""Tests of the market cycle engine. Made-up closes only; no network, no bucket."""
import io
import json
import math
import os
import random
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import mc_build as B  # noqa: E402
import mc_catalog as K  # noqa: E402
import mc_core as C  # noqa: E402

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def line(vals, start="2000-01-03"):
    d = date.fromisoformat(start)
    return [((d + timedelta(days=i)).isoformat(), v) for i, v in enumerate(vals)]


def mk(vals, fall=.2, mid="X", pool="stocks", start="2000-01-03"):
    return C.Market(mid, mid, "US stocks", pool, fall, line(vals, start))


def walk_of(seed, n=9000, vol=.011):
    rnd, p, out = random.Random(seed), 0.0, []
    for _ in range(n):
        p += rnd.gauss(.0002, vol)
        out.append(100 * math.exp(p))
    return out


@test
def a_turn_is_dated_at_the_extreme_and_known_only_when_the_line_is_crossed():
    m = mk([100, 90, 80, 90, 100, 120, 110, 100, 97, 96, 90, 85, 100, 107])
    assert m.turns == [(C.BEAR, 0, 2), (C.BULL, 2, 4), (C.BEAR, 5, 9), (C.BULL, 11, 13)], m.turns
    assert m.phases[1] == {"k": C.BULL, "a": 2, "c": 4, "b": 5, "e": 9}
    assert m.phases[-1]["b"] is None and m.ext == 13


@test
def twenty_down_is_twenty_five_up():
    assert mk([100, 80.01]).turns == [] and mk([100, 80]).turns == [(C.BEAR, 0, 1)]
    assert mk([80, 99.9]).turns == [] and mk([80, 100]).turns == [(C.BULL, 0, 1)]
    assert mk([100, 50, 99], .5).turns == [(C.BEAR, 0, 1)] and mk([100, 50, 100], .5).turns[-1][0] == C.BULL


@test
def phases_alternate_and_meet():
    m = mk(walk_of(1))
    assert len(m.phases) > 8
    for a, b in zip(m.phases, m.phases[1:]):
        assert a["k"] != b["k"] and a["b"] == b["a"] and a["e"] == b["c"]
        inside = m.v[a["a"]:a["b"] + 1]
        assert m.v[a["b"]] == (max(inside) if a["k"] == C.BULL else min(inside))
        assert abs(m.v[a["b"]] / m.v[a["a"]] - 1) >= .2


@test
def nothing_later_changes_what_was_known():
    v = walk_of(2)
    m, short = mk(v), mk(v[:6000])
    n = len(short.turns)
    assert m.turns[:n] == short.turns
    t = short.o[-1]
    for k in (C.BULL, C.BEAR):
        assert m.lives(k, t) == short.lives(k, t)
    ph, top, u = m.state(5999)
    ph2, top2, u2 = short.state(5999)
    assert (ph["k"], ph["a"], top) == (ph2["k"], ph2["a"], top2) and abs(u - u2) < 1e-12


@test
def pullbacks_end_the_phase_or_return_to_the_extreme():
    m = mk(walk_of(3))
    ended = [e for e in m.pull if e[3]]
    assert len(ended) == sum(p["e"] is not None for p in m.phases) and all(e[2] == 1.0 for e in ended)
    assert all(0 < e[2] < 1 + 1e-9 for e in m.pull if not e[3])


@test
def odds_grow_with_the_distance_and_stay_a_share():
    o = C.Odds()
    for s in range(6):
        for e in mk(walk_of(s)).pull:
            o.add(e)
    p = [o.p0(C.BULL, u / 10) for u in range(0, 11)]
    assert p[0] == 0 and all(b >= a for a, b in zip(p, p[1:])) and p[-1] == C.SURE, p


@test
def the_range_is_the_range_of_a_life_without_age():
    q = C.quantiles(0, 1000)
    assert abs(q[2] - 1000 * math.log(2)) < 1e-6
    assert C.quantiles(.5, 1000)[:3] == [0.0, 0.0, 0.0]
    assert abs(C.within(.2, 500, q[2] / 2) - .6) < 1e-9
    assert C.mean_life([100, 300], [([1000] * 10, 0)]) == (400 + 4 * 1000) / 6
    assert C.mean_life([], [([500, 700], 300)]) == 750


@test
def the_test_sees_only_the_past():
    v = {s: walk_of(s) for s in range(5)}
    full = [mk(v[s], mid=str(s)) for s in v]
    cut = [mk(v[s][:6000], mid=str(s)) for s in v]
    t = cut[0].o[-1]
    a = {(x[0].id, x[3]): (x[4], x[5], x[6]) for x in C.walk(full) if x[3] <= t}
    b = {(x[0].id, x[3]): (x[4], x[5], x[6]) for x in C.walk(cut) if x[3] <= t}
    assert len(a) > 100 and a == b


@test
def the_running_phase_is_called_but_never_graded():
    M = [mk(walk_of(s), mid=str(s)) for s in range(4)]
    W = C.walk(M)
    open_ = [x for x in W if x[8] is None]
    assert open_ and C.grade(W)["n"] == len(W) - len(open_)
    g = C.grade(W)
    assert 0 <= g["half"] <= g["wide"] <= 100 and abs(100 - g["wide"] - g["longer"] - g["shorter"]) < 1e-6


@test
def on_a_random_walk_the_range_is_about_right():
    g = C.grade([x for x in C.walk([mk(walk_of(s, 14000), mid=str(s)) for s in range(12)])])
    assert 70 < g["wide"] < 97 and 40 < g["half"] < 80, g


@test
def following_trades_the_day_after_it_is_known():
    m = mk([100] * 5 + [100 * 1.01 ** i for i in range(1, 900)], start="2000-01-03")
    f = C.follow(m, "2000-01-01", "2010-01-01")
    assert f and f["follow"] <= f["hold"] + 1e-6
    v = [100.0] * 3 + [130.0] + [130.0] * 600 + [100.0, 80.0] + [80.0] * 600
    g = C.follow(mk(v), "2000-01-01", "2010-01-01")
    assert abs(g["follow_fall"] - g["hold_fall"]) < 1.0                  # sold only after the fall was known: no hindsight


@test
def a_treasury_index_earns_its_yield_and_loses_when_yields_rise():
    flat = C.par_index([line([5.0] * 366)])
    assert abs(flat[-1][1] - 105.1) < .2
    up = C.par_index([line([5.0, 6.0])])
    assert -7.6 < up[-1][1] - 100 < -7.2
    a, b = line([5.0] * 5), line([7.0] * 10)
    assert max(abs(y[1] / x[1] - 1) for s in [C.par_index([a, b])] for x, y in zip(s, s[1:])) < .001     # changing series is no jump


@test
def joining_two_sources_keeps_the_live_one_and_scales_only_different_levels():
    old, live = line([10, 11, 12, 13]), line([1.2, 1.3, 1.4], "2000-01-05")
    j = B.join(live, old, "2000-01-05")
    assert [round(v, 3) for _, v in j] == [1.0, 1.1, 1.2, 1.3, 1.4]
    same = B.join(line([12.1, 13], "2000-01-05"), old, "2000-01-05")
    assert [v for _, v in same] == [10, 11, 12.1, 13]
    late = B.join(line([13, 14], "2000-01-06"), old, "2999-01-01")
    assert [v for _, v in late] == [10, 11, 12, 13, 14]


@test
def one_wild_last_close_waits():
    r, held = B.settle(line([100, 101, 80]), .2)
    assert len(r) == 2 and held[1] == 80
    assert B.settle(line([100, 101, 95, 80, 81]), .2)[1] is None


def world():
    out = []
    for i, a in enumerate(K.ASSETS):
        rows = line(walk_of(100 + i, 11000, .009 if a[4] < .2 else .012 if a[4] < .3 else .02), "1996-11-20")
        out.append(C.Market(a[0], a[1], a[2], a[3], a[4], rows, a[8]))
    return [m for m in out if m.phases]


@test
def the_documents_hold_what_the_page_needs():
    M = world()
    doc, ones = B.build(M)
    assert doc["rows"][0]["id"] == "SPX" and set(ones) == {m.id for m in M}
    yr = [x["chg"][3] for x in doc["rows"][1:]]
    assert yr == sorted(yr, reverse=True)
    for x in doc["rows"]:
        m = next(z for z in M if z.id == x["id"])
        assert x["q"] == sorted(x["q"]) and 0 <= x["in"] <= 100 and x["soon"] == sorted(x["soon"])
        edge = x["ext_px"] * ((1 - m.fall) if x["state"] == C.BULL else 1 / (1 - m.fall))
        assert abs(x["flip"] / edge - 1) < 1e-4 and len(x["until"]) == 5
        assert x["ph"][-1][0] == x["since"] and x["ph"][-1][2] == x["age"]
        assert x["longer"] == len(x["left"]) and all(z[1] - x["age"] == z[2] > 0 for z in x["left"])
        o = ones[x["id"]]
        have = {d for d, _ in o["wk"]}
        assert all(p[0] in have and p[4] in have for p in o["ph"]) and o["wk"][-1][0] == x["asof"]
    assert doc["share"] and all(0 <= b <= n for _, b, n in doc["share"])
    assert all(r[5] >= 85 for r in doc["near"])
    json.dumps([doc, ones], allow_nan=False)
    assert "random" not in json.dumps(doc["test"])


@test
def the_catalog_is_whole():
    ids = [a[0] for a in K.ASSETS]
    assert len(ids) == len(set(ids)) >= 45 and ids[0] == "SPX" and {a[2] for a in K.ASSETS} == set(K.GROUPS) and {a[3] for a in K.ASSETS} == set(K.POOL_WORDS)
    for a in K.ASSETS:
        assert a[5].split(":")[0] in ("yahoo", "fred", "adj", "bank", "par") and .1 <= a[4] <= .5
        assert (a[6] is None) == (a[7] is None) and (a[6] is None or a[6].split(":")[0] in ("yahoo", "fred", "series", "ohlc"))


@test
def a_bar_keeps_the_exchange_s_own_date_in_summer_and_winter():
    import lambda_function as L
    summer, winter = 1757476800, 1767070800                              # New York's midnight of September 10, 2025 and of December 30, 2025
    for zone in ("America/New_York", "no such place"):
        assert L.session(summer, zone, -18000) == "2025-09-10" and L.session(winter, zone, -18000) == "2025-12-30", zone
        assert L.session(winter, zone, -14400) == "2025-12-30", zone
    assert L.session(-1325583000, "America/New_York", -18000) == "1927-12-30"


@test
def the_new_answer_rules_its_own_span_and_older_years_stay():
    import lambda_function as L
    b = Bucket()
    src = L.Sources(b, datetime(2026, 12, 30, 23, 33, tzinfo=timezone.utc))
    old = [("1990-01-01", 1.0), ("1990-01-02", 2.0)] + line([5.0] * 400, "2000-01-03")
    src.kept("x", lambda: old)
    new = line([6.0] * 400, "2000-01-04")
    assert src.kept("x", lambda: new) == old[:3] + new
    assert src.kept("x", lambda: 1 / 0) == old[:3] + new and "copy of" in src.notes["x"]


class Bucket:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


@test
def the_whole_run_and_a_day_on_which_nothing_answers():
    import lambda_function as L
    now, b = datetime(2026, 12, 30, 23, 33, tzinfo=timezone.utc), Bucket()
    data = {a[0]: line(walk_of(7 + i, 10900, .013), "1997-02-27") for i, a in enumerate(K.ASSETS)}
    asked = []

    class Fake(L.Sources):
        up = True

        def key(self, name):
            return "k"

        def ask(self, sid):
            asked.append(sid)
            if not self.up:
                raise RuntimeError("HTTP 503")
            if sid.startswith("DGS"):
                return [(d, 3 + v / 100) for d, v in data["UST10"]]
            return data[list(data)[abs(sum(map(ord, sid))) % len(data)]]
        fred = yahoo = adj = bank = own = ask
    real, L.Sources = L.Sources, Fake
    try:
        out = L.run({}, now, b)
        assert out["ok"] and out["markets"] >= 40 and out["spx"]["state"] in ("bull", "bear")
        assert L.DOC in b.o and L.ONE % "SPX" in b.o and L.HIST in b.o and not [k for k in b.o if k.startswith("data/") and "bank" in k]
        first = len(asked)
        L.run({}, now + timedelta(days=1), b)
        assert not [s for s in asked[first:] if s.startswith("/")]                    # the old years are asked once
        Fake.up = False
        again = L.run({}, now + timedelta(days=2), b)                                 # every live source down: the copies stand in, the bank-read markets drop out
        assert again["markets"] >= 30 if again else False
    except RuntimeError as ex:
        assert "last page stays" in str(ex)
    finally:
        L.Sources = real


if __name__ == "__main__":
    for f in TESTS:
        f()
        print("ok", f.__name__)
    print("%d tests passed" % len(TESTS))
