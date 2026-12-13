from datetime import date, timedelta

import ar_core as A
import ar_universe as U


def daily(start, n, f):
    d = date.fromisoformat(start)
    out = []
    for i in range(n):
        day = d + timedelta(days=i)
        if day.weekday() < 5:
            out.append((day.isoformat(), f(i)))
    return out


def test_clean_drops_bad_rows_and_sorts():
    s = A.clean([("2024-01-03", 2), ("2024-01-02", "1"), ("bad", 3), ("2024-01-04", 0), ("2024-01-05", float("nan"))])
    assert s == [("2024-01-02", 1.0), ("2024-01-03", 2.0)]


def test_period_returns_plain_and_annualised():
    s = daily("2010-01-01", 365 * 11, lambda i: 100 * (1.0002 ** i))
    ret = A.period_returns(s)
    for p in ("1d", "1w", "1m", "3m", "6m", "ytd", "1y", "3y", "5y", "10y"):
        assert p in ret
    one_year = (1.0002 ** 365 - 1) * 100
    assert abs(ret["1y"] - one_year) < 0.6
    assert abs(ret["5y"] - one_year) < 0.6       # annualised: same yearly rate


def test_period_return_needs_history():
    s = daily("2024-06-01", 200, lambda i: 10 + i)
    ret = A.period_returns(s)
    assert "3y" not in ret and "1y" not in ret and "1m" in ret


def test_year_returns_and_splice():
    back = daily("1994-01-03", 365 * 6, lambda i: 50 * (1.001 ** i))
    prim = [(d, v * 2) for d, v in back if d >= "1997-06-02"]
    long, carried = A.splice(prim, back)
    assert carried and carried < "1997-06-02"
    assert abs(long[0][1] - back[0][1] * 2) < 1e-6
    yr = A.year_returns(long, first=1996, last=1999)
    yb = A.year_returns(back, first=1996, last=1999)
    assert yr[1996] == yb[1996] and yr[1998] == yb[1998]


def test_year_change_and_drawdown():
    m = [("2020-%02d" % k, 100.0) for k in range(1, 13)] + [("2021-%02d" % k, 110.0 if k != 6 else 55.0) for k in range(1, 13)]
    yc = dict(A.year_change(m))
    assert yc["2021-01"] == 10.0 and yc["2021-06"] == -45.0
    assert A.max_drawdown(m) == -50.0


def test_from_high_vs_average_vol():
    s = daily("2023-01-02", 500, lambda i: 100 + (i % 50))
    assert A.from_high(s) <= 0
    assert A.vs_average(s, 200) is not None
    assert A.ann_vol(s) > 0


def test_currency_helpers():
    assert A.usd_value([("2024-01-02", 1.1)], "EURUSD") == [("2024-01-02", 1.1)]
    jpy = A.usd_value([("2024-01-02", 150.0)], "USDJPY")
    assert abs(jpy[0][1] - 1 / 150) < 1e-12
    assert abs(A.cross(1.1, 1 / 150) - 165) < 1e-9          # yen per euro
    st = A.strength({"EUR": 10.0, "JPY": -10.0, "USD": 0.0}, ["EUR", "JPY", "USD"])
    assert st["EUR"] > 0 > st["JPY"] and abs(st["USD"]) < 1.5


def test_universe_shape():
    syms = [a[0] for a in U.ASSETS]
    assert syms[0] == "SPY" and len(set(syms)) == len(syms)
    assert all(q in syms for q in U.QUILT)
    assert U.MATRIX[0] == "USD" and set(U.MATRIX[1:]) <= {c for c, _, _, _ in U.CURRENCIES}
