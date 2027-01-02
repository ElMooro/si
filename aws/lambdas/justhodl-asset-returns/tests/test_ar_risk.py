from datetime import date, timedelta
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import ar_risk as R  # noqa: E402


def days(vals, start=date(2000, 1, 3)):
    out, d = [], start
    for v in vals:
        while d.weekday() >= 5:
            d += timedelta(days=1)
        out.append((d.isoformat(), float(v)))
        d += timedelta(days=1)
    return out


def test_underwater_and_summary():
    s = days([100, 110, 99, 88, 95, 110, 120, 108])
    uw = R.underwater(s, since="1990-01-01")
    assert uw[3][1] == -20.0 and uw[5][1] == 0.0 and uw[-1][1] == -10.0
    sm = R.summary(days([100] * 30 + [110, 99, 88, 95, 110, 120, 108]), since="1990-01-01")
    assert sm["now"] == -10.0 and sm["worst"] == -20.0
    assert sm["worst_recovered"] is not None and sm["worst_days_down"] > 0


def test_declines_threshold_and_open():
    s = days([100, 90, 85, 101, 102, 95, 70, 80])
    d = R.declines(s, 10, since="1990-01-01")
    assert len(d) == 2
    assert d[0]["depth"] == -15.0 and d[0]["recovered"] == s[3][0]
    assert d[1]["depth"] == -31.4 and d[1]["recovered"] is None
    assert R.declines(days([100, 95, 101]), 10, since="1990-01-01") == []


def test_weekly_keeps_last_of_week():
    s = days(range(1, 11))          # two full weeks
    w = R.weekly(s)
    assert len(w) == 2 and w[0][1] == 5.0 and w[1][1] == 10.0


def test_window_risk_and_moves():
    vals = [100 * (1.001 ** i) * (1.02 if i % 2 else 0.98) for i in range(800)]
    s = days(vals, start=date(2020, 1, 1))
    wr = R.window_risk(s, 1)
    assert wr["vol"] > 20 and wr["dd"] < 0 and wr["ratio"] is not None
    assert R.window_risk(s, 10) is None
    mp = R.move_profile(s, since="1990-01-01")
    assert sum(mp["bins"]) == mp["n"] == 799
    assert mp["years"][0][0] == "2020" and mp["years"][0][2] > 100
    assert 0 <= mp["last_rank"] <= 100
