"""pure tests of bl_build (no network, no AWS). Run: python3 tests/run_tests.py"""
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import bl_build as B  # noqa: E402

TESTS = []


def t(f):
    TESTS.append(f)
    return f


def days(start, end):
    d, stop, out = date.fromisoformat(start), date.fromisoformat(end), []
    while d <= stop:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def market(seed=7, end="2026-12-15"):
    """S&P walk, 62 stocks with known betas (beta_k * market + noise), SPHB from 2011 = 1.6x the market."""
    rnd = random.Random(seed)
    cal = days("1990-01-02", end)
    mret = [rnd.gauss(0.0003, 0.01) for _ in cal]
    spx, v = [], 100.0
    for r in mret:
        v *= 1 + r
        spx.append(v)
    closes = {B.LEADER: list(zip(cal, spx))}
    betas = {}
    for k, s in enumerate(B.BASKET):
        b = 0.4 + 2.2 * k / (len(B.BASKET) - 1)
        betas[s] = b
        v, rows = 50.0, []
        for d, r in zip(cal, mret):
            v *= 1 + b * r + rnd.gauss(0, 0.006)
            rows.append((d, round(v, 5)))
        closes[s] = rows
    v, rows = 20.0, []
    for d, r in zip(cal, mret):
        if d >= "2011-05-05":
            v *= 1 + 1.6 * r + rnd.gauss(0, 0.003)
            rows.append((d, round(v, 5)))
    closes[B.FUND] = rows
    return closes, betas


@t
def clean_drops_bad_rows():
    rows = B.clean([("2020-01-02", 10), ("2020-01-03", None), ("2020-01-03", "x"), ("2020-01-06", -1),
                    ("2020-01-01", 9), ("2020-01-02T00:00", 11)])
    assert rows == [("2020-01-01", 9.0), ("2020-01-02", 11.0)], rows


@t
def percentile_has_no_look_ahead():
    vals = [random.Random(1).gauss(0, 1) for _ in range(800)]
    a = B.expanding_pct(vals, 100)
    b = B.expanding_pct(vals[:600] + [99.0] * 200, 100)
    assert a[:600] == b[:600]
    assert a[99] is not None and a[98] is None
    assert B.expanding_pct([1, 2, 3, 4], 1)[-1] == 100.0


@t
def signal_needs_quiet_gap():
    pct = [None] * 3 + [85] * 5 + [50] * 10 + [90] * 3 + [50] * 30 + [95]
    side = [True] * len(pct)
    sig = B.signals(pct, side, 21)
    # first run starts a signal, the second comes too soon after the first run (gap < 21), the last is fresh
    assert sig == [3, len(pct) - 1], sig
    assert B.signals(pct, [False] * len(pct), 21) == []


@t
def replica_holds_the_highest_betas():
    closes, betas = market(end="2001-12-31")
    cal = [d for d, _ in closes[B.LEADER]]
    spx = B.align(closes[B.LEADER], cal)
    rm = B.rets(spx)
    R = {s: B.rets(B.align(closes[s], cal)) for s in B.BASKET}
    i = B.month_ends(cal)[30]
    names = B.top_names(B.betas_at(i, R, rm))
    want = sorted(betas, key=lambda s: -betas[s])[:len(names)]
    assert len(names) == round(62 / 3) and set(names) == set(want), (names, want)
    got = B.betas_at(i, R, rm)
    assert abs(got[B.BASKET[-1]] - betas[B.BASKET[-1]]) < 0.15


@t
def splice_switches_to_the_fund():
    cal = ["2012-05-29", "2012-05-30", "2012-05-31", "2012-06-01", "2012-06-04"]
    rep = [0.01, 0.02, 0.0, 0.5, 0.5]
    fund = [10.0, 10.0, 10.0, 11.0, 11.0]
    lvl = B.high_beta_index(cal, rep, fund, "2012-05-31")
    assert round(lvl[0], 4) == 101.0 and round(lvl[1], 4) == round(101 * 1.02, 4)
    assert round(lvl[3] / lvl[2], 6) == 1.1 and lvl[4] == lvl[3]


@t
def build_reads_and_records():
    closes, _ = market()
    doc, ser = B.build(closes)
    r = doc["reading"]
    assert r["date"] == "2026-12-15" and r["signal"] in ("OFF", "ON", "SIGNAL") and r["leaders"] in ("sideways", "rising", "falling")
    assert r["text"].startswith("High-beta stocks are")
    assert set(doc["record"]) == {"train", "test", "all"}
    assert doc["record"]["train"]["to"] == "2010-12-31" and doc["record"]["test"]["from"] == "2011-01-01"
    assert doc["record"]["train"]["every_day"]["n"] > 3000
    n = len(ser["d"])
    assert n == len(ser["pct"]) == len(ser["run"]) == len(ser["spx21"]) == len(ser["side"])
    assert ser["d"][0] > "1991-01-01" and ser["pct"][0] is not None
    assert all(0 <= p <= 100 for p in ser["pct"] if p is not None)
    for e in doc["events"]:
        k = ser["d"].index(e["d"])
        assert ser["pct"][k] >= 80 and ser["side"][k] == 1 and abs(ser["spx21"][k]) <= 3.0001
    assert doc["basket_missing"] == [] and len(doc["high_beta_now"]) == 21
    assert doc["high_beta_now"][0]["beta"] >= doc["high_beta_now"][-1]["beta"]


@t
def planted_run_is_caught():
    closes, _ = market(seed=11)
    # flat leaders for the last 30 days, high beta jumps 15% over the last 15 days
    spx = closes[B.LEADER]
    last = spx[-31][1]
    closes[B.LEADER] = spx[:-30] + [(d, last * (1 + 0.001 * ((k % 3) - 1))) for k, (d, _) in enumerate(spx[-30:])]
    f = closes[B.FUND]
    base = f[-16][1]
    closes[B.FUND] = f[:-15] + [(d, base * (1 + 0.01 * (k + 1))) for k, (d, _) in enumerate(f[-15:])]
    doc, ser = B.build(closes)
    r = doc["reading"]
    assert r["leaders"] == "sideways" and r["pct"] >= 90, r
    assert r["signal"] in ("SIGNAL", "ON") and r["beta_state"] == "strong", r
    assert doc["events"][-1]["d"] >= ser["d"][-30] and r["days_since_signal"] <= 30


@t
def too_short_history_refused():
    closes, _ = market(end="1993-01-31")
    try:
        B.build(closes)
    except ValueError:
        return
    raise AssertionError("short S&P history accepted")


@t
def verdict_words():
    rec = {"test": {"signal": {"h63": {"n": 10, "avg": 5.0, "up": 90}, "dip63": -2.5},
                    "every_day": {"h63": {"n": 3000, "avg": 3.0, "up": 75}, "dip63": -4.4}}}
    assert B.verdict(rec).startswith("Held up after 2010")
    rec["test"]["signal"]["h63"]["avg"] = 1.0
    assert B.verdict(rec).startswith("Did not beat")
    assert B.ordinal(1) == "1st" and B.ordinal(12) == "12th" and B.ordinal(23) == "23rd"


@t
def compact_record_for_chart():
    rec = {"train": {"from": "1996-01-01", "to": "2010-12-31",
                     "signal": {"n": 33, "h63": {"avg": 3.7, "up": 69.7}, "dip63": -4.0},
                     "every_day": {"n": 3700, "h63": {"avg": 1.6, "up": 62.2}, "dip63": -6.0}}}
    c = B.compact(rec)
    assert c["train"] == {"from": "1996-01-01", "to": "2010-12-31", "n": 33, "sig63": 3.7, "up63": 69.7,
                          "base63": 1.6, "baseup63": 62.2, "dip": -4.0, "basedip": -6.0}, c
    assert c["test"]["n"] == 0 and c["test"]["sig63"] is None


if __name__ == "__main__":
    bad = 0
    for f in TESTS:
        try:
            f()
            print("ok  ", f.__name__)
        except Exception as e:  # noqa: BLE001
            bad += 1
            print("FAIL", f.__name__, repr(e)[:400])
    if bad:
        print("%d of %d tests failed" % (bad, len(TESTS)))
        sys.exit(1)
    print("%d tests passed" % len(TESTS))
