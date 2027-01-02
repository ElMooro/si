from datetime import date, timedelta
import math

import wi_core as W


def series(n=600, start="2020-01-01", f=lambda i: 100 + i):
    d = date.fromisoformat(start)
    out, i = [], 0
    while len(out) < n:
        if d.weekday() < 5:
            out.append((d.isoformat(), float(f(i))))
            i += 1
        d += timedelta(days=1)
    return out


def test_clean_drops_bad_values():
    assert W.clean([("2020-01-02", 1), ("2020-01-03", None), ("bad", 3), ("2020-01-06", -1), ("2020-01-07", float("nan"))]) == [("2020-01-02", 1.0)]


def test_rising_series_booms():
    t = W.Track(series(f=lambda i: 100 * 1.003 ** i))
    st, why = W.state_of(t.read(len(t.s) - 1))
    assert st == "BOOMING", why


def test_falling_series_dumps():
    t = W.Track(series(f=lambda i: 100 * 0.997 ** i))
    assert W.state_of(t.read(len(t.s) - 1))[0] == "DUMPING"


def test_short_history_not_rated():
    t = W.Track(series(n=120))
    assert t.read(len(t.s) - 1) is None
    assert W.state_of(None)[0] is None


def test_breadth_and_labels():
    rows = [{"st": "BOOMING", "a200": True, "near": True, "bear": False}] * 3 + [{"st": "DUMPING", "a200": False, "near": False, "bear": True}]
    b = W.breadth_at(rows)
    assert b["n"] == 4 and b["net"] == 50.0 and b["label"] == "Broad boom" and b["a200"] == 75.0 and b["bear"] == 25.0
    assert W.label(-40) == "Broad dump" and W.label(-15) == "Leaning down" and W.label(0) == "Mixed" and W.label(20) == "Leaning up"
    assert W.breadth_at([{}, {"c": 1}]) is None


def test_composite_equal_weight_and_breaks():
    weeks = ["2020-01-03", "2020-01-10", "2020-01-17"]
    a = {weeks[0]: {"c": 100}, weeks[1]: {"c": 110}, weeks[2]: {"c": 110}}
    b = {weeks[0]: {"c": 100}, weeks[1]: {"c": 90}, weeks[2]: {"c": 900}}   # the last week is a break, left out
    c = W.composite([a, b], weeks)
    assert c[0][1] == 100 and math.isclose(c[1][1], 100.0) and math.isclose(c[2][1], 100.0)


def test_forward_and_buckets():
    lv = [("w%d" % i, 100 + i) for i in range(10)]
    fw = W.forward(lv, 2)
    assert math.isclose(fw["w0"], 2.0) and "w8" not in fw
    out = W.test_buckets({"w0": 50, "w1": -50}, fw)
    assert out[-1]["weeks"] == 1 and out[0]["weeks"] == 1


def test_changes_now_windows():
    t = W.Track(series(n=400, f=lambda i: 100 + i))
    ch = W.changes_now(t)
    assert ch["1D"] > 0 and ch["1Y"] > ch["1M"] > 0
