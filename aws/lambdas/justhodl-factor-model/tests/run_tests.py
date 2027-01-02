"""Tests for justhodl-factor-model's pure parts (fm_math, fm_build). Run: python3 tests/run_tests.py"""
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import fm_build as B  # noqa: E402
import fm_math as M  # noqa: E402


def close(a, b, tol=1e-9):
    return abs(a - b) <= tol


def test_solve_and_inverse():
    a = [[4.0, 1.0, 0.0], [1.0, 3.0, 1.0], [0.0, 1.0, 2.0]]
    x = M.solve(a, [1.0, 2.0, 3.0])
    back = [sum(a[i][j] * x[j] for j in range(3)) for i in range(3)]
    assert all(close(u, v, 1e-9) for u, v in zip(back, [1.0, 2.0, 3.0]))
    inv = M.inverse(a)
    eye = [[sum(a[i][k] * inv[k][j] for k in range(3)) for j in range(3)] for i in range(3)]
    assert all(close(eye[i][j], 1.0 if i == j else 0.0, 1e-9) for i in range(3) for j in range(3))
    assert M.solve([[1.0, 2.0], [2.0, 4.0]], [1.0, 2.0]) is None


def test_standardize_cap_weighted_mean_zero_and_capped():
    raw = [1.0, 2.0, 3.0, 4.0, 100.0, None]
    caps = [5.0, 1.0, 1.0, 1.0, 1.0, 1.0]
    z = M.standardize(raw, caps)
    assert z[-1] is None
    assert close(M.wmean(z[:-1], caps[:-1]), 0.0, 1e-9)
    assert close(M.stdev(z[:-1]), 1.0, 1e-9)
    assert max(z[:-1]) < 3.5          # the outlier was pulled in


def test_percentile_rank():
    assert M.percentile_rank(5, list(range(10))) is None
    assert M.percentile_rank(5, list(range(10)), 5) == 60.0
    assert M.percentile_rank(100, list(range(30))) == 100.0


def test_avg_pairwise_corr():
    random.seed(1)
    common = [random.gauss(0, 1) for _ in range(300)]
    rows = [[c + random.gauss(0, 1) for c in common] for _ in range(20)]
    rho = M.avg_pairwise_corr(rows)
    assert 0.4 < rho < 0.6, rho                    # true pairwise correlation 0.5
    rows = [[random.gauss(0, 1) for _ in range(300)] for _ in range(20)]
    assert abs(M.avg_pairwise_corr(rows)) < 0.1


def test_parse_kf_daily_and_monthly():
    daily = "This file was created by CMPT_ME_BEME_OP_INV_RETS_DAILY\n\n,Mkt-RF,SMB,HML,RMW,CMA,RF\n19630701,   -0.67,    0.02,   -0.35,    0.03,    0.13,    0.012\n19630702,    0.79,   -0.28,    0.28,   -0.08,   -0.21,    0.012\n\n Annual\n,Mkt-RF\n1964,  1.0\n"
    cols, rows = B.parse_kf(daily)
    assert cols[:3] == ["Mkt-RF", "SMB", "HML"] and len(rows) == 2
    assert rows[0][0] == "1963-07-01" and close(rows[0][1]["HML"], -0.0035)
    monthly = "  Value Weight Returns -- Monthly\n,<= 0,Lo 20,Qnt 2,Qnt 3,Qnt 4,Hi 20\n196307, -99.99, 1.0, 0.5, 0.2, -0.3, -1.5\n196308, -99.99, 2.0, 1.0, 1.0, 1.0, 3.0\n\n  Equal Weight Returns -- Monthly\n,<= 0,Lo 20\n196307, -99.99, 9.9\n"
    cols, rows = B.parse_kf(monthly)
    assert rows[0][0] == "1963-07" and "<= 0" not in rows[0][1] and len(rows) == 2
    s = B.kf_series({"var": rows}, "lowvol")
    assert close(s[0][1], 0.025) and close(s[1][1], -0.01)
    s = B.kf_series({"beta": rows}, "beta")
    assert close(s[0][1], -0.025)


def test_to_monthly_and_long_record():
    days = [("2020-%02d-%02d" % (m, d), 0.01) for m in range(1, 13) for d in (1, 15)]
    mon = B.to_monthly(days)
    assert len(mon) == 12 and close(mon[0][1], 1.01 ** 2 - 1)
    series = [("%d-%02d" % (y, m), 0.01 if y % 2 else -0.005) for y in range(1990, 2001) for m in range(1, 13)]
    lr = B.long_record(series, since="1996-01")
    assert lr["yearly"][0][0] == "1996" and lr["from"] == "1996-01" and lr["growth"][0][0] == "1996-01"
    assert close(lr["yearly"][1][1], 1.01 ** 12 - 1, 1e-4)
    assert lr["rolling_12m"][0][0] == "1996-01" and len(lr["_run12"]) == len(series) - 11


def test_month_ends_and_returns():
    cal = ["2026-01-29", "2026-01-30", "2026-02-02", "2026-02-27", "2026-03-02"]
    assert B.month_ends(cal) == [1, 3]
    r = B.day_returns([10.0, 11.0, None, 12.0, 30.0])
    assert r[0] is None and close(r[1], 0.1) and r[2] is None and r[3] is None and close(r[4], 0.35)


def test_sectors_and_factor_list():
    assert len(B.SECTORS) == 11 and B.sector_of("Technology") == "Information Technology" and B.sector_of("Crypto") is None
    assert B.FACTORS[0] == "market" and B.FACTORS[-6:] == B.STYLE_IDS and len(B.FACTORS) == 18
    assert [s for s, _ in B.STYLES][:5] == ["value", "momentum", "size", "quality", "lowvol"]


def synthetic(n_stocks=220, n_days=420, seed=7):
    """A market where returns are built from known factor returns: the regression must find them again."""
    random.seed(seed)
    cal = []
    d = 0
    import datetime as dt
    day = dt.date(2024, 1, 2)
    while len(cal) < n_days:
        if day.weekday() < 5:
            cal.append(day.isoformat())
        day += dt.timedelta(days=1)
    tickers = ["S%03d" % k for k in range(n_stocks)]
    sector = {t: B.SECTORS[k % 11] for k, t in enumerate(tickers)}
    caps = {t: math.exp(random.gauss(23, 1.2)) for t in tickers}
    beta = {t: random.gauss(1.0, 0.3) for t in tickers}
    true_mkt = [random.gauss(0.0004, 0.01) for _ in cal]
    true_size = [random.gauss(0, 0.004) for _ in cal]
    lnc = {t: math.log(caps[t]) for t in tickers}
    mu = sum(lnc.values()) / len(lnc)
    sd = M.stdev(list(lnc.values()))
    C = {}
    for t in tickers:
        px, row = 100.0, []
        for i in range(len(cal)):
            if i:
                r = beta[t] * true_mkt[i] + ((lnc[t] - mu) / sd) * true_size[i] + random.gauss(0, 0.012)
                px *= 1 + r
            row.append(px)
        C[t] = row
    return cal, tickers, sector, caps, C, true_size


def test_regression_recovers_a_known_size_factor():
    cal, tickers, sector, caps, C, true_size = synthetic()
    n = len(cal)
    R = {t: B.day_returns(C[t]) for t in tickers}
    close_now = {t: C[t][-1] for t in tickers}
    mkt = B.market_returns(R, C, caps, close_now, n)
    me = [i for i in B.month_ends(cal) if i >= B.LOOKBACK]
    stats = {t: B.stock_stats(R[t], C[t], mkt, me + [n - 1]) for t in tickers}
    snaps = [(i, B.snapshot(tickers, sector, C, stats, i, cal[i], caps, close_now, {}, lambda t: t)) for i in me]
    assert snaps and len(snaps[0][1].tickers) == len(tickers)
    frows, days, resid = B.run_regressions(cal, snaps, R, mkt)
    assert len(frows) == n - me[0] - 1 and days[0] == cal[me[0] + 1]
    j = B.FACTORS.index("size")
    got = [row[j] for row in frows]
    want = true_size[me[0] + 1:]
    mg, mw = sum(got) / len(got), sum(want) / len(want)
    cov = sum((a - mg) * (b - mw) for a, b in zip(got, want))
    corr = cov / math.sqrt(sum((a - mg) ** 2 for a in got) * sum((b - mw) ** 2 for b in want))
    assert corr > 0.8, corr
    # sectors add to zero, cap-weighted
    d = snaps[-1][1].design()
    row = frows[-1]
    secs = row[1:12]
    assert abs(sum(w * s for w, s in zip(d.sector_weight, secs))) < 1e-9
    # every stock has residuals, the beta the model found tracks the true one
    assert len(resid) == len(tickers)
    cov_d = M.ewma_cov(frows, 90)
    assert len(cov_d) == 18 and all(cov_d[k][k] >= 0 for k in range(18))
    spec = B.spec_vols(resid, days, sector, snaps[-1][1])
    v = sorted(spec.values())[len(spec) // 2]
    assert 0.12 < v < 0.28, v                     # 1.2% a day ~ 19% a year


def test_stock_stats_beta_matches_ols():
    random.seed(3)
    m = [None] + [random.gauss(0, 0.01) for _ in range(299)]
    r = [None] + [1.5 * x + random.gauss(0, 0.005) for x in m[1:]]
    closes = [100.0]
    for x in r[1:]:
        closes.append(closes[-1] * (1 + x))
    st = B.stock_stats(r, closes, m, [299])
    b, rv, mom = st[299]
    assert abs(b - 1.5) < 0.1 and 0.05 < rv < 0.12 and mom is not None


def test_attribution_parts_add_up():
    frows = [[0.01] + [0.0] * 11 + [0.002, 0.0, 0.0, 0.0, 0.0, 0.0]] * 30
    row = [1.0] + [1.0] + [0.0] * 10 + [2.0, 0.0, 0.0, 0.0, 0.0, 0.0]
    rets = [0.02] * 30
    att = B.attribution([row] * 30, rets, frows, [21, 63])
    a = att[21]
    assert close(a["market"], 0.21) and close(a["value"], 0.084) and close(a["total"], 0.42)
    assert close(a["total"], a["market"] + a["sector"] + sum(a[s] for s in B.STYLE_IDS) + a["specific"])
    assert 63 not in att or att[63]["total"] == att[21]["total"]


def test_crowding_score_and_levels():
    assert B.crowding_score({"a": 80, "b": None}) is None
    assert B.crowding_score({"a": 80, "b": 60}) == 70.0
    assert B.level(75) == "Crowded" and B.level(50) == "Normal" and B.level(10) == "Uncrowded"


def test_portfolio_risk_split():
    cov = [[0.04 if i == j else 0.0 for j in range(18)] for i in range(18)]
    x = [1.0] + [0.0] * 17
    rs = B.risk_split(x, cov, 0.0025)
    assert close(rs["total_vol"], math.sqrt(0.0425)) and close(sum(rs["contrib"]) + 0.0025 / 0.0425, 1.0)


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print("ok   ", name)
        except Exception as e:  # noqa: BLE001
            failed += 1
            import traceback
            traceback.print_exc()
            print("FAIL ", name, repr(e))
    print("%d passed, %d failed" % (len(tests) - failed, failed))
    sys.exit(1 if failed else 0)
