"""Tests for the risk engine's pure math (python3 tests/run_tests.py)."""
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", "..", "shared"))
import re_build as B   # noqa: E402
import re_universe as U   # noqa: E402

FAILS = []


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        FAILS.append(name)


def days(start, n, weekdays=True):
    out, d = [], date.fromisoformat(start)
    while len(out) < n:
        if not weekdays or d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def test_align():
    cal = days("2020-01-01", 10)
    rows = [(cal[2], 10.0), (cal[3], 11.0), (cal[5], 12.1)]          # misses cal[4]: price carried
    i0, r = B.align(rows, cal)
    check("align starts on the second real close", i0 == 3 and r[2] is None)
    check("align carries a missing day as no move", abs(r[3] - 0.1) < 1e-12 and r[4] == 0.0 and abs(r[5] - 0.1) < 1e-12)
    check("align marks a quiet symbol after the gap", r[9] is not None and B.align(rows, days("2020-01-01", 20))[1][19] is None)
    coin = [(d, 100.0 + k) for k, d in enumerate(days("2020-01-01", 20, weekdays=False))]
    i0, r = B.align(coin, cal)
    mon = cal.index("2020-01-06")
    check("coin weekend move lands on Monday", abs(r[mon] - (105.0 / 102.0 - 1)) < 1e-12)


def test_ols_and_stand_in():
    random.seed(7)
    n = 2000
    spy = [None] + [random.gauss(0.0004, 0.012) for _ in range(n - 1)]
    sec = [None] * 300 + [spy[k] + random.gauss(0, 0.006) for k in range(300, n)]
    d10 = [None] + [random.gauss(0, 0.05) for _ in range(n - 1)]
    own = [None] * 1000 + [1.2 * spy[k] + 0.8 * (sec[k] - spy[k]) - 0.01 * d10[k] + random.gauss(0, 0.004)
                           for k in range(1000, n)]
    filled, info = B.stand_in(own, 1000, spy, sec, d10)
    check("stand-in found", info is not None and info["from"] == 1 and info["to"] == 999)
    check("stand-in market beta", info and abs(info["sector_market_beta"] - 1.2) < 0.05)
    check("stand-in sector beta", info and abs(info["sector_beta"] - 0.8) < 0.08)
    check("stand-in uses market alone before the sector fund", abs(filled[100] - (info["market_beta"] * spy[100] + info["yield_beta"] * d10[100])) < 1e-3 * (abs(spy[100]) + abs(d10[100])))
    check("stand-in leaves real days alone", filled[1500] == own[1500])
    noise = [None] * 1000 + [random.gauss(0, 0.02) for _ in range(1000, n)]
    _, none = B.stand_in(noise, 1000, spy, sec, d10)
    check("no stand-in when the fit is weak", none is None)
    b, r2 = B.ols([[x] for x in spy[1:500]], [2 * x + 0.001 for x in spy[1:500]])
    check("ols exact line", abs(b[0] - 2) < 1e-9 and r2 > 0.999999)


def test_weeks_and_factors():
    cal = days("2024-01-01", 60)
    ends = B.week_ends(cal)
    check("week ends are Fridays plus the last day", all(date.fromisoformat(cal[k]).weekday() == 4 for k in ends[:-1]) and ends[-1] == 59)
    r = [None] + [0.01] * 59
    wk = B.weekly(r, ends)
    check("weekly compounds five days", abs(wk[1] - (1.01 ** 5 - 1)) < 1e-12)
    xs = [random.gauss(0, 1) for _ in range(100)]
    check("slope", abs(B.slope([3 * x for x in xs], xs) - 3) < 1e-9)
    lv = [100.0 + k for k in range(60)]
    wl = B.weekly_levels(lv, ends, "chg")
    check("weekly change in points", wl[1] == 5.0)


def test_misc():
    check("pack scale", B.pack([0.012345, None, -0.5]) == [1234, None, -50000])
    check("pack rounds", B.pack([0.0000126]) == [1])
    check("rebased spots a changed history", B.rebased([("2020-01-02", 10.0)], [("2020-01-02", 10.5)]) and not B.rebased([("2020-01-02", 10.0)], [("2020-01-02", 10.01)]))
    cal = days("2007-10-01", 400)
    ci = B.crisis_index(cal, [{"id": "x", "name": "x", "from": "2007-10-09", "to": "2008-03-09"}])
    check("crisis index lands on closes", cal[ci[0]["i"]] == "2007-10-09" and cal[ci[0]["j"]] == "2008-03-07")
    check("calendar starts at the end of 1995", B.calendar([("1995-12-28", 1), ("1995-12-29", 1), ("1996-01-02", 1)], "2026-01-01") == ["1995-12-29", "1996-01-02"])
    check("three core crises", [c["id"] for c in U.CRISES if c.get("core")] == ["gfc08", "covid20", "rates22"])
    check("every scenario names a factor", all(any(f["id"] == s["f"] for f in U.FACTORS) for s in U.SCENARIOS))
    check("S&P 500 reference first", U.REFERENCE[0]["h"] == [["SPY", 1.0]] and U.FIXED[0][0] == "SPY")
    check("reference weights add to one", all(abs(sum(w for _, w in r["h"]) - 1) < 1e-9 for r in U.REFERENCE))
    check("adv", B.adv([("d", 10.0, 100.0)] * 20) == 1000.0)
    check("adv in dollars", B.adv([("d", 10.0, 100.0)] * 20, in_dollars=True) == 100.0)


for t in (test_align, test_ols_and_stand_in, test_weeks_and_factors, test_misc):
    t()
print("%d failed" % len(FAILS))
sys.exit(1 if FAILS else 0)
