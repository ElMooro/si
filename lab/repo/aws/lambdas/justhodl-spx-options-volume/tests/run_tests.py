"""S&P 500 options volume on made-up days: python3 aws/lambdas/justhodl-spx-options-volume/tests/run_tests.py (no key, no network)"""
import datetime as dt
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import lambda_function as L  # noqa: E402
import ov_core as O  # noqa: E402


def days(n, start="2012-01-02"):
    d, out = dt.date.fromisoformat(start), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(1)
    return out


def world(n=1500, spikes=(), base=lambda i: 1000 + 40 * math.sin(i * 1.3), expiry=1.0):
    D = days(n)
    rows, closes, px = [], {}, 100.0
    for i, d in enumerate(D):
        v = base(i) * (expiry if O.calendar_kind(D, i) == "expiry" else 1) * (2 if i in spikes else 1)
        puts = 0.75 if i in spikes else 0.6
        rows.append([d, v * (1 - puts), v * puts, "s"])
        px *= 0.97 if i in spikes else 1.0004
        closes[d] = px
    return rows, closes


def test_a_spike_is_found_and_read_with_the_price_and_the_puts():
    rows, closes = world(spikes=(900, 1200))
    M = O.measure(rows, closes)
    big = [m for m in M if m["huge"]]
    assert [m["d"] for m in big] == [rows[900][0], rows[1200][0]] and {m["kind"] for m in big} == {"down_puts"} and 1.8 < big[0]["adj"] < 2.2


def test_expiry_days_are_held_against_expiry_days():
    rows, closes = world(expiry=1.6)
    M = O.measure(rows, closes)
    late = [m for m in M if m["d"] > rows[700][0]]
    assert any(m["k"] == "expiry" and m["x"] > 1.5 for m in late) and not any(m["huge"] for m in late)


def test_only_earlier_days_are_used():
    rows, closes = world(spikes=(900,))
    a = O.measure(rows, closes)
    b = O.measure(rows[:1000], {d: closes[d] for d, *_ in rows[:1000]})
    assert a[: len(b) - 1] == b[:-1]


def test_two_series_never_mix():
    rows, closes = world(700)
    old = [[d, c * 9, p * 9, "i"] for d, c, p, _ in rows[:400]]
    seam = rows[400][0]
    M = O.measure(old + [r for r in rows if r[0] >= rows[340][0]], closes, seam)
    assert len({m["d"] for m in M}) == len(M) and not any(m["huge"] for m in M) and all(0.8 < m["x"] < 1.2 for m in M if m["k"] == "plain")


def test_events_close_together_count_once_and_the_verdict_needs_both_halves():
    rows, closes = world(spikes=(900, 903, 906, 1200))
    s = O.study(O.measure(rows, closes), closes)
    assert s["down_puts"]["n"] == 2 and s["any"]["n"] > 900
    assert O.verdict({"t63": 2.5}, {"t63": 2.1}) == "up" and O.verdict({"t63": 2.5}, {"t63": 1.1}) == "no" and O.verdict({}, {"t63": 9}) == "few" and O.verdict({"t63": -3}, {"t63": -2}) == "down"


def test_a_huge_day_is_held_against_days_with_the_same_fall():
    """the spikes here fall 3% like other days without volume do; what follows both is the same, so the volume adds nothing"""
    spikes = tuple(range(620, 1420, 40))
    rows, closes = world(spikes=spikes)
    px, D = 100.0, sorted(closes)
    for i, d in enumerate(D):
        px *= 0.97 if i % 40 == 20 and i % 80 == 20 or i in spikes else 1.004 if i % 2 else 0.998
        closes[d] = px
    t = O.matched(O.measure(rows, closes), closes)
    assert t and t["n"] >= 15 and abs(t["after"] - t["twins"]) <= 15 and O.matched(O.measure(*world()), world()[1]) is None


def test_the_document_says_what_it_found_and_has_no_gaps():
    rows, closes = world(spikes=(900, 1200))
    M = O.measure(rows, closes)
    doc = L.document(M, closes, "2027-01-02T12:10:00Z", lambda d: "f")
    json.dumps(doc, allow_nan=False)
    assert doc["today"]["words"].startswith("About normal") and "No kind of huge day" in doc["say"] and len(doc["huge"]) == 2 and len(doc["line"]["d"]) == 504
    assert O.third_friday(2026, 12) == dt.date(2026, 12, 18) and O.calendar_kind(["2026-12-17", "2026-12-18", "2026-12-31", "2027-01-04"], 2) == "quarter"


if __name__ == "__main__":
    for n, f in sorted(globals().items()):
        if n.startswith("test_") and callable(f):
            f()
            print("ok", n)
