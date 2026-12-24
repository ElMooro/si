"""Tests of the dates engine. Made-up numbers only; no network, no bucket."""
import math
import os
import random
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import fd_build as Q  # noqa: E402
import fd_core as C  # noqa: E402
import fd_french as K  # noqa: E402
import fd_size as Z  # noqa: E402
import fd_test as T  # noqa: E402
import flow_calendar as D  # noqa: E402

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def near(a, b, eps=1e-6):
    assert a is not None and abs(a - b) <= eps, (a, b)


def sessions(a, b):
    out, d = [], a
    while d <= b:
        if D.is_open(d):
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def world(pull, seed=3):
    """stocks that walk at random, except that in a month's last five sessions they give back `pull` of the month's gap"""
    rnd = random.Random(seed)
    days = sessions(date(1995, 12, 1), date(2026, 12, 23))
    S, B, s, b, start, k = [], [], 100.0, 100.0, 100.0, 0
    ends = {D.month_end(int(d[:4]), int(d[5:7])).isoformat() for d in days}
    left, gap = 0, 0.0
    for i, d in enumerate(days):
        x = rnd.gauss(0.0002, 0.01)
        if left:
            x -= pull * gap / 5
            left -= 1
        s *= 1 + x
        b *= 1 + rnd.gauss(0.0001, 0.003)
        S.append([d, s])
        B.append([d, b])
        if d in ends:
            s0, b0 = s, b
        elif i > 30 and i + 5 < len(days) and days[i + 5] in ends:
            left, gap = 5, s / s0 - b / b0
    return days, C.Line(S, days), C.Line(B, days)


@test
def dates_of_the_exchange():
    assert D.quarter_end(date(2026, 12, 24)) == date(2026, 12, 31) and D.expiry(2027, 1) == date(2027, 1, 15)
    assert D.expiry(2027, 6) == date(2027, 6, 17) and D.expiry(2008, 3) == date(2008, 3, 20)      # Juneteenth kept on Friday; Good Friday
    assert not D.is_open(date(2026, 12, 25)) and D.half_day(date(2026, 12, 24)) and D.sessions(date(2026, 12, 23), date(2026, 12, 31)) == 5
    assert D.vix_expiry(2027, 1) == date(2027, 1, 20) and D.shift(date(2026, 12, 31), -5) == date(2026, 12, 23)
    ev = D.coming(date(2026, 12, 24), 4)
    assert ev[0]["date"] == "2026-12-31" and ev[0]["kind"] == "quarter_end" and [e["date"] for e in ev] == sorted(e["date"] for e in ev)


@test
def a_real_pull_is_found_and_noise_is_not():
    _, S, B = world(.5)
    rows = T.month_rows(S, B)
    e, l = T.gap_stats(T.era(rows, "early")), T.gap_stats(T.era(rows, "late"))
    assert e["t"] < -3 and l["t"] < -3 and e["lagged"]["spread"] > e["led"]["spread"]
    _, S, B = world(0)
    rows = T.month_rows(S, B)
    assert abs(T.gap_stats(T.era(rows, "early"))["t"]) < 3 and abs(T.gap_stats(T.era(rows, "late"))["t"]) < 3


@test
def the_gap_uses_only_prices_known_that_day():
    days, S, B = world(.5)
    rows = T.month_rows(S, B)
    q = next(x for x in rows if x["d"] == "2020-06-30")
    near(q["gap"], S.v[q["j"]] / S.v[q["i0"]] - B.v[q["j"]] / B.v[q["i0"]])
    assert q["i1"] - q["j"] == 5
    v = list(S.v)
    for i in range(q["j"] + 1, len(v)):
        S.v[i] = v[i] * 1.3
    near(next(x for x in T.month_rows(S, B) if x["d"] == "2020-06-30")["gap"], q["gap"])


@test
def bond_line_earns_the_coupon_and_falls_when_yields_rise():
    days = sessions(date(2020, 1, 2), date(2021, 1, 4))
    flat = C.bond_line([(d, 5.0) for d in days], days)
    near(flat[days[-1]] / 100, 1.0514, .003)
    up = C.bond_line([(d, 5.0 if i < 5 else 6.0) for i, d in enumerate(days[:7])], days[:7])
    near(up[days[5]] / up[days[4]] - 1, C.par_price(5, 6) - 1, .001)
    assert -.08 < C.par_price(5, 6) - 1 < -.07


@test
def a_verdict_needs_both_halves():
    assert C.verdict(2.5, 2.1) == "holds" and C.verdict(2.5, -2.4) == "one_period" and C.verdict(5, .3) == "one_period" and C.verdict(1.9, 1.9) == "no_edge" and C.verdict(None, None) == "too_short"


@test
def regression_and_correlation():
    f = C.ols([[1.0, x, x * x] for x in range(10)], [2 + 3 * x - .5 * x * x for x in range(10)])
    near(f[0][0], 2, 1e-6), near(f[0][1], 3, 1e-6), near(f[0][2], -.5, 1e-6)
    near(C.corr(list(range(10)), [2 * x for x in range(10)])[0], 1)


@test
def pension_money_leaves_out_what_the_employer_owes():
    F = {i: {"2026-07-01": v} for i, v in zip(Z.FED, (3000000, 9400000, 100000, 2300000, 700000, 300000, 5000000, -1000, 0, -2000))}
    inv, eq, did = Z.plan_books(F)["2026-07-01"]
    near(inv, 10000), near(eq, 6000), near(did, -3)
    near(Z.full_flow(6000, 10000, -.10, 0), 6000 * (.6 * -.10 + .10))      # stocks fell: buy 240
    assert Z.full_flow(6000, 10000, .10, 0) < 0 and abs(Z.full_flow(6000, 10000, 0, 0)) < 1e-9
    p = Z.pension({"2026-07-01": (inv, eq, did)}, {"share": .2, "usual": -.005, "miss": .006}, -.10, 0)
    assert p["full_bn"] == 240 and p["usual_bn"] == 48 and p["books_of"] == "2026-09-30" and p["every_quarter_bn"] == -50


@test
def the_share_traded_back_is_read_from_the_books():
    rnd = random.Random(1)
    h = []
    for k in range(60):
        full = rnd.uniform(-300, 300)
        h.append({"d": "%d-%02d-28" % (2011 + k // 4, k % 4 * 3 + 3), "full": full, "did": -50 + .2 * full + rnd.gauss(0, 5), "money": 10000.0})
    s = Z.traded_share(h)
    near(s["share"], .2, .01), near(s["usual"], -.005, .0003)


@test
def financing_pairs_are_not_bets():
    rows = [[7000.0, 1, 240000, 0, 0, .1, 0], [7000.0, 0, 250000, 0, 0, .1, 0], [7400.0, 1, 9000, 0, 0, .1, 0], [7300.0, 0, 5000, 0, 0, .12, 0]]
    assert Z.paired(rows, 7378) == {7000.0: 240000}
    x = Z.expiry_size(rows, 7378, date(2026, 12, 24), "2027-01-15")
    near(x["financing"], 2 * 240000 * 737800 / 1e9), near(x["total"], (240000 + 250000 + 9000 + 5000) * 737800 / 1e9)
    assert 0 < x["delta"] < (10000 + 9000 + 5000) * 737800 / 1e9 and Z.paired(rows, 730) == {}
    d, g = Z.greeks(100, 100, .25, .2, True, 0)
    near(d, .5199, .001), near(g, .0398, .0005)
    assert Z.strikes(rows, 7378, 25)[7000] == [0, 10000] or Z.strikes(rows, 7378, 25)[7000][1] == 10000


@test
def the_collar_is_picked_as_a_set():
    noise = [[7250.0, 0, 33000, 0, 0, .1, 0], [6100.0, 0, 41000, 0, 0, .3, 0], [8000.0, 1, 39000, 0, 0, .1, 0], [8100.0, 1, 45000, 0, 0, .1, 0], [6000.0, 0, 73000, 0, 0, .3, 0]]
    legs = [[7245.0, 0, 24100, 0, 0, .1, 0], [6110.0, 0, 23500, 0, 0, .3, 0], [8060.0, 1, 23900, 0, 0, .1, 0]]
    x = Z.collar_strikes(noise + legs, 7651.54)
    assert (x["put"], x["low_put"], x["call"]) == (7245.0, 6110.0, 8060.0) and x["contracts"] == 23500
    thin = Z.collar_strikes(noise + [[7245.0, 0, 4900, 0, 0, .1, 0], [6110.0, 0, 17000, 0, 0, .3, 0], [8060.0, 1, 17200, 0, 0, .1, 0]], 7651.54)
    assert (thin["put"], thin["low_put"], thin["call"], thin["confirmed"]) == (7245.0, 6110.0, 8060.0, False)            # the day's file can show few at one of the strikes
    assert Z.collar_strikes(legs[:2], 7651.54)["call"] is None and Z.collar_strikes([], 7651.54) is None


@test
def filings_become_hedges():
    f = {"series": "S1", "name": "Fund", "period": "2026-09-30", "opts": [["a", "-23287.0", "1", "Call", "Written", "100", "7890.0", "2026-09-30"], ["b", "-23287.0", "1", "Put", "Written", "100", "5990.0", "2026-09-30"], ["c", "23287.0", "1", "Put", "Purchased", "100", "7090.0", "2026-09-30"]]}
    x = Z.funds_collar([f, {"series": "S1", "period": "x", "opts": []}])
    assert len(x) == 1 and (x[0]["put"], x[0]["low_put"], x[0]["call"], x[0]["contracts"]) == (7090, 5990, 7890, 23287)


@test
def french_files_stop_at_the_second_table():
    t = "words\n  ,Lo PRIOR,PRIOR 2,PRIOR 3,Hi PRIOR\n19990104,  1.00,-99.99, 0.5, 2.00\n19990105, 1.00, 0.1, 0.5, -1.00\n\n Equal weighted\n,Lo PRIOR,PRIOR 2,PRIOR 3,Hi PRIOR\n19990104, 9.00, 9, 9, 9\n"
    head, rows = K.read(t)
    assert head[0] == "Lo PRIOR" and rows["1999-01-04"] == [1.0, None, .5, 2.0] and len(rows) == 2
    near(K.level(rows, 0)[-1][1], 102.01)


@test
def reading_and_words():
    days, S, B = world(.5)
    rec = Q.record(S, B, S, [("NDX", "Nasdaq 100", S), ("UST", "10-year Treasuries", B)])
    stats = rec["doc"]["gap"]["early"]
    rd = Q.reading(S, B, rec["fit"], stats, "2026-12-23")
    assert rd["date"] == "2026-12-31" and rd["final"] and rd["through"] == "2026-12-23" and rd["kind"] == "year" and "quarter" in rd
    d2 = [d for d in days if d <= "2026-12-10"]
    cut = lambda ln: C.Line(list(zip(d2, ln.v)), d2)  # noqa: E731
    assert not Q.reading(cut(S), cut(B), rec["fit"], stats, "2026-12-10")["final"]
    for side in ("lagged", "led", "middle"):
        x = dict(rd, side=side)
        assert Q.action(x) and Q.headline(x, []).startswith("Year-end, Dec 31") and all(Q.lean_words(x, rec["doc"]["gap"]["late"], stats))
    hold = Q.holders(rd, {"2026-07-01": (10000.0, 6000.0, -3.0)}, {"share": .17, "usual": -.005, "miss": .006}, rd["quarter"])
    ev = Q.events(date(2026, 12, 24), rd, hold, [], rec["doc"], Q.OUTSIDE)
    assert ev[0]["size"]["estimate"] and len(ev[0]["outside"]) == 2 and not any(e["outside"] for e in ev[1:])
    text = str(ev) + str(hold) + str(Q.UNKNOWN)
    for word in ("%%", "None%", "nan", "\u2014", "\u2013"):
        assert word not in text, word


@test
def the_mix_pays_for_its_switches():
    rows = [{"gap": -.05, "s": .02, "b": 0.0, "s_g": -.03, "b_g": .02, "d": "2020-0%d-28" % k} for k in range(1, 9)]
    x = T.switch_rows(rows, (-1.0, 3.0), lambda d: .001)[0]
    near(x[1], (1 + .6 * -.03 + .4 * .02) * (1 + .02 - 4 * .4 * .001) - 1)
    near(x[2], (1 + .6 * -.03 + .4 * .02) * (1 + .012) - 1)


if __name__ == "__main__":
    for f in TESTS:
        f()
    print("%d tests passed" % len(TESTS))
