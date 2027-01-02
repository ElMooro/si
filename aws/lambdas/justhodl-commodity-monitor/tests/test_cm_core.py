from datetime import date, timedelta

import cm_core as C


def series(start, n, f):
    d0 = date.fromisoformat(start)
    out, k, d = [], 0, d0
    while len(out) < n:
        if d.weekday() < 5:
            out.append((d.isoformat(), f(k)))
            k += 1
        d += timedelta(days=1)
    return out


def test_clean_drops_bad_and_sorts():
    assert C.clean([("2020-01-02", "5"), ("2020-01-01", 4), ("2020-01-03", None), ("2020-01-04", -1)]) == [("2020-01-01", 4.0), ("2020-01-02", 5.0)]


def test_returns_and_ytd():
    s = series("2024-12-02", 300, lambda k: 100 + k)
    assert round(C.ret(s, 1), 4) == round((399 / 398 - 1) * 100, 4)
    last_2024 = [v for d, v in s if d[:4] < s[-1][0][:4]][-1]
    assert round(C.ytd(s), 4) == round((s[-1][1] / last_2024 - 1) * 100, 4)
    assert C.ret(s, 400) is None


def test_range_and_high():
    s = series("2020-01-01", 600, lambda k: 100 + (k if k < 300 else 600 - k))
    hi, lo, pos = C.range_pos(s)
    assert hi >= lo and 0 <= pos <= 100
    fh, d = C.from_high(s)
    assert fh < 0 and d == s[300][0] or s[299][0]


def test_year_change_and_years():
    s = series("2018-01-01", 1300, lambda k: 100 * (1.0004 ** k))
    m = C.monthly(s)
    yc = C.year_change(m)
    assert yc and all(v > 0 for _, v in yc)
    ys = C.calendar_years(s, first=2019)
    assert set(ys) >= {2019, 2020, 2021} and all(v > 0 for v in ys.values())


def test_seasonality_needs_five_years():
    s = series("2010-01-01", 3000, lambda k: 100 + (k % 21))
    out = C.seasonality(C.monthly(s), first=2010)
    assert len(out) == 12
    assert all(o is None or 0 <= o["up"] <= 100 for o in out)
    short = C.seasonality(C.monthly(series("2024-01-01", 200, lambda k: 100 + k)), first=2024)
    assert all(o is None for o in short)


def test_weekly_corr_signs():
    a = series("2022-01-03", 500, lambda k: 100 * (1 + 0.01 * ((k // 5) % 2)) + k * 0.01)
    b = [(d, 2 * v) for d, v in a]
    c = [(d, 1000 / v) for d, v in a]
    assert C.weekly_corr(a, b) > 0.99
    assert C.weekly_corr(a, c) < -0.9


def test_row_shape():
    s = series("2015-01-01", 2800, lambda k: 50 + k * 0.02)
    x = C.row("GCUSD", "Gold", "Metals", "$", s, s[-1][0])
    assert x["sym"] == "GCUSD" and x["ret"]["1y"] > 0 and x["stale"] is False
    assert 0 <= x["range52"] <= 100 and x["from_high"] == 0.0


def test_cot_fields_prefers_managed_money():
    m = {"date": "2026-12-08", "usd": {"oi": 5e10}, "g": {"nc": {"pct": 3, "p": {"3y": 10}}, "mm": {"pct": 12.5, "p": {"3y": 80, "10y": 70}, "d4_pct": -2}}}
    f = C.cot_fields(m)
    assert f["who"] == "managed money" and f["net_pct"] == 12.5 and f["p3y"] == 80 and f["oi_usd"] == 5e10
    assert C.cot_fields(None) is None and C.cot_fields({"g": {}}) is None


def test_universe_unique_and_grouped():
    syms = [u[0] for u in C.REFS + C.UNIVERSE]
    assert len(syms) == len(set(syms))
    assert C.REFS[0][0] == "ESUSD"
    assert {u[2] for u in C.UNIVERSE} <= set(C.GROUPS)
