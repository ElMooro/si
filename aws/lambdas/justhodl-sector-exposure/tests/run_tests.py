"""pure tests of sx_build (no network, no AWS). Run: python3 tests/run_tests.py"""
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import sx_build as B  # noqa: E402

TESTS = []


def t(f):
    TESTS.append(f)
    return f


def walk(start, end, seed, drift=0.0003, vol=0.01, v0=100.0, skip=()):
    rnd = random.Random(seed)
    d, v, out = date.fromisoformat(start), v0, []
    stop = date.fromisoformat(end)
    while d <= stop:
        if d.weekday() < 5 and d.isoformat() not in skip:
            v *= 1 + drift + rnd.gauss(0, vol)
            out.append((d.isoformat(), round(v, 4)))
        d += timedelta(days=1)
    return out


def market():
    s = {"SPY": walk("1993-01-29", "2026-12-15", 1)}
    for k, (f, *_r) in enumerate(B.SECTORS):
        start = {"XLRE": "2015-10-08", "XLC": "2018-06-19"}.get(f, "1998-12-22")
        s[f] = walk(start, "2026-12-15", 10 + k, drift=0.0002 + 0.00005 * k)
    idx = {i: walk("1990-01-02", "1999-04-30", 50 + k) for k, (f, _n, i, _m) in enumerate(B.SECTORS) if f not in ("XLC", "XLRE", "XLE")}
    mm = {"sector_agg": {m: {"mc": 1e12 * (k + 1), "adv": 10, "dec": 5, "n": 15, "chg_mcap_weighted": 0.5}
                         for k, (_f, _n, _i, m) in enumerate(B.SECTORS)},
          "tiles": [{"t": "T%d" % k, "s": "Technology", "mc": 1e11 * (k + 1), "c": 1.0, "w": 2, "m1": 3, "m3": 4, "m6": 5, "y1": 6}
                    for k in range(15)]}
    return s, idx, mm


@t
def windows_exact():
    rows = [("2025-12-31", 100.0), ("2026-11-14", 104.0), ("2026-12-14", 109.0), ("2026-12-15", 110.0)]
    r = B.window_returns(rows)
    assert r["d"] == round((110 / 109 - 1) * 100, 2), r
    assert r["m"] == 5.77, r          # 2026-11-15 is a Sunday: the close on or before it is the 14th
    assert r["ytd"] == 10.0, r
    assert r["y"] is None             # the series starts after a year ago: never a shorter window


@t
def splice_chains_index_before_fund():
    months = B.month_list("1995-12", "1999-03")
    fund = [("1998-12-22", 50.0), ("1998-12-31", 51.0), ("1999-01-29", 52.0), ("1999-02-26", 54.0), ("1999-03-31", 53.0)]
    index = [("%s-28" % m, 200.0 + 10 * k) for k, m in enumerate(months)]
    lv, ff = B.spliced_months(fund, index, months)
    assert ff == "1999-01", ff
    k = months.index("1999-01")
    assert lv[k] == 52.0 and lv[k + 1] == 54.0
    # December 1998: the fund's January level times the index's Dec/Jan ratio, not the fund's half-month close
    assert abs(lv[k - 1] - 52.0 * index[k - 1][1] / index[k][1]) < 1e-3, lv[k - 1]
    assert lv[0] is not None and abs(lv[0] / lv[k] - index[0][1] / index[k][1]) < 1e-6


@t
def splice_without_index_starts_at_fund():
    months = B.month_list("2017-12", "2019-01")
    fund = [("2018-06-19", 50.0), ("2018-06-29", 49.0), ("2018-07-31", 51.0), ("2019-01-31", 55.0)]
    lv, ff = B.spliced_months(fund, None, months)
    assert ff == "2018-07"
    assert lv[months.index("2018-06")] is None and lv[months.index("2018-07")] == 51.0
    assert lv[months.index("2018-08")] == 51.0    # a month with no close carries the last level


@t
def flips_and_turns():
    fl = B.flips([None, -1, -2, 3, 4, -1], ["a", "b", "c", "d", "e", "f"])
    assert fl == [("d", "up"), ("f", "down")], fl
    assert B.turn(2, -1, 1, 0) == "crossed above"
    assert B.turn(-5, -6, 2, 1) == "turning up"
    assert B.turn(5, 6, -2, -1) == "turning down"
    assert B.turn(5, 6, 2, 1) == "leading"
    assert B.turn(-5, -6, -2, -1) == "lagging"


@t
def build_sp500_first_and_years_from_1996():
    s, idx, mm = market()
    out = B.build(s, idx, mm, "2026-12-16")
    rows = out["rows"]
    assert rows[0]["s"] == "SPY" and rows[0]["bench"], rows[0]["s"]
    assert [r["s"] for r in rows[1:]] == [f for f, *_ in B.SECTORS]
    assert "1996" in rows[0]["years"] and "2026" in rows[0]["years"]
    xlk = next(r for r in rows if r["s"] == "XLK")
    assert xlk["years"].get("1996") is not None, "index chain should reach 1996"
    xlc = next(r for r in rows if r["s"] == "XLC")
    assert xlc["years"].get("2017") is None and xlc["years"].get("2019") is not None
    assert abs(sum(r.get("w") or 0 for r in rows[1:]) - 100) < 0.1
    assert xlk["members"][0]["t"] == "T14"            # largest member first
    for r in rows[1:]:
        assert r["x"]["m"] == round(r["r"]["m"] - rows[0]["r"]["m"], 2)
    assert out["months"][0] == "1995-12" and out["months"][-1] == "2026-12"
    assert len(out["mrows"]) == 12 and all(len(m["x12"]) == len(out["months"]) for m in out["mrows"])
    c = out["corr"]
    assert c["syms"][0] == "SPY" and len(c["m"]) == len(c["syms"]) and c["m"][0][0] == 1.0
    assert set(out["rotation"]) <= set(f for f, *_ in B.SECTORS) and out["rotation"]
    for v in out["rotation"].values():
        assert v["quad"] in ("leading", "weakening", "lagging", "improving") and len(v["pts"]) <= 10
    assert all(len(v) <= 260 for v in out["daily"].values())
    rd = B.read(out)
    assert rd.startswith("S&P 500 ") and "Leaders over 3 months" in rd, rd


@t
def risk_numbers_sane():
    s, idx, mm = market()
    rk = B.risk({"SPY": s["SPY"], "XLK": s["XLK"]}, s["SPY"])
    assert rk["SPY"]["beta"] == 1.0 and rk["SPY"]["corr"] == 1.0
    assert 5 < rk["XLK"]["vol"] < 40 and rk["XLK"]["dd"] <= 0


@t
def weights_from_market_map():
    _, _, mm = market()
    w = B.weights(mm)
    assert w["XLK"]["w"] > 0 and len(w["XLK"]["members"]) == 12
    assert B.weights({}) == {}


@t
def no_network_in_pure_module():
    src = open(B.__file__).read()
    for bad in ("urllib", "boto3", "os.environ", "requests"):
        assert bad not in src, bad


if __name__ == "__main__":
    for f in TESTS:
        f()
    print("%d tests passed" % len(TESTS))
