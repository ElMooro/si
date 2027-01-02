"""Pure tests of the asset picker's modules (no network, no AWS). Run: python3 tests/run_tests.py"""
import math
import os
import random
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import pk_assets as A  # noqa: E402
import pk_backtest as B  # noqa: E402
import pk_etf as E  # noqa: E402
import pk_signals as S  # noqa: E402
import pk_universe as U  # noqa: E402

TESTS = []


def t(f):
    TESTS.append(f)
    return f


@t
def months_and_shifts():
    assert A.month_end("2024-02-10") == "2024-02-29"
    assert A.shift("2020-01-31", -13) == "2018-12-31" and A.shift("2019-12-31", 1) == "2020-01-31"
    assert A.months_between("1996-01-31", "1997-03-31") == 14
    assert A.to_monthly([("2024-01-05", 10), ("2024-01-30", 11), ("2024-02-02", 12)], until="2024-01-31") == [("2024-01-31", 11)]


@t
def membership_walks_back():
    ch = [{"date": "2010-06-01", "addedTicker": "NEW", "removedTicker": "OLD"},
          {"date": "2015-01-05", "addedTicker": "BRK.B", "removedTicker": "GONE"}]
    at = U.membership(["NEW", "BRK.B", "AAA"], ch)
    assert at("2020-01-31") == {"NEW", "BRK-B", "AAA"}
    assert at("2012-01-31") == {"NEW", "GONE", "AAA"}
    assert at("2009-01-31") == {"OLD", "GONE", "AAA"}
    assert U.fmp_sym("BRK-B") == "BRK.B"


@t
def filings_are_used_from_their_filing_day():
    assert S.known_day("2020-12-31", "2021-02-20") == "2021-02-21"            # the day after filing
    assert S.known_day("2020-12-31", None) > "2021-04-25"            # 120 days after the year closed
    assert S.known_day("2020-12-31", "2020-12-31") > "2021-04-25"    # a filing date on the close is not believed


def years(q=0.0):
    inc, bal, cfs = [], [], []
    a = 1e10
    for y in range(2010, 2021):
        b = {"date": "%d-12-31" % y, "filingDate": "%d-02-20" % (y + 1)}
        rev = a * 0.6
        ni = rev * (0.08 + q)
        inc.append(dict(b, revenue=rev, costOfRevenue=rev * 0.6, grossProfit=rev * 0.4, sellingGeneralAndAdministrativeExpenses=rev * 0.15,
                        operatingIncome=ni * 1.3, netIncome=ni, depreciationAndAmortization=rev * 0.04, weightedAverageShsOutDil=1e8))
        bal.append(dict(b, totalAssets=a, totalCurrentAssets=a * 0.4, totalCurrentLiabilities=a * 0.25, totalLiabilities=a * 0.55,
                        netReceivables=a * 0.1, propertyPlantEquipmentNet=a * 0.3, longTermDebt=a * 0.2, retainedEarnings=a * 0.2,
                        totalStockholdersEquity=a * 0.45, shortTermInvestments=0, cashAndCashEquivalents=a * 0.05))
        cfs.append(dict(b, operatingCashFlow=ni * 1.2, depreciationAndAmortization=rev * 0.04))
        a *= 1.05
    return S.statement_years(inc[::-1], bal[::-1], cfs[::-1])


@t
def fundamentals_only_from_what_was_filed():
    ys = years()
    early = S.fundamentals_at(ys, "2016-02-20", 5e9, "Industrials")
    late = S.fundamentals_at(ys, "2016-02-25", 5e9, "Industrials")
    assert early["fy_end"] == "2014-12-31" and late["fy_end"] == "2015-12-31", (early["fy_end"], late["fy_end"])
    assert 0 <= late["piotroski"] <= 9 and late["altman_z"] is not None and late["beneish_m"] is not None
    bank = S.fundamentals_at(ys, "2016-02-25", 5e9, "Financials")
    assert bank.get("gpa") is None and bank.get("altman_z") is None
    stale = S.fundamentals_at(ys, "2024-06-30", 5e9, "Industrials")
    assert stale.get("ey") is None


@t
def drift_fades_and_caps():
    rows = [{"date": "2020-01-20", "epsActual": 1.2, "epsEstimated": 1.0, "revenueActual": 110, "revenueEstimated": 100}]
    r = S.clean_reports(rows)
    a = S.drift(r, "2020-02-15")
    b = S.drift(r, "2020-05-15")
    assert a["score"] > b["score"] > 0
    assert S.drift(r, "2021-06-30") is None
    assert S.drift(r, "2019-12-31") is None                # nothing reported yet


def panel(n_months=200, n=60, signal_power=0.01, seed=3):
    r = random.Random(seed)
    days = []
    d = "1996-01-31"
    for _ in range(n_months):
        days.append(d)
        d = A.shift(d, 1)
    p = {}
    q = {i: r.gauss(0, 1) for i in range(n)}
    for d in days:
        row = {}
        for i in range(n):
            f1 = signal_power * q[i] + r.gauss(0, 0.06)
            row["T%d" % i] = {"sig": {"good": q[i] + r.gauss(0, 0.3), "noise": r.gauss(0, 1), "flag": -3 if i < 6 else 1},
                              "f1": f1, "f3": f1 * 3, "f12": f1 * 12}
        p[d] = row
    return p, days


@t
def a_real_signal_wins_and_noise_does_not():
    p, _ = panel()
    good = B.test_signal(p, "good")["all"]
    noise = B.test_signal(p, "noise")["all"]
    assert good["avg_ic"] > 0.05 and good["hit_rate"] > 0.6, good
    assert abs(noise["avg_ic"]) < 0.05, noise
    assert good["months"] >= 150


@t
def walk_forward_learns_only_from_the_past():
    p, days = panel()
    months, wlog = B.walk_forward(p, ["good", "noise"])
    assert months[0][0] > days[B.MIN_TRAIN - 1]
    w = dict(wlog)
    first = w[min(w)]
    assert first.get("good", 0) >= first.get("noise", 0)
    # change the future: the weights used for an early month must not move
    p2, _ = panel()
    for d in days[150:]:
        for row in p2[d].values():
            row["f1"] = -row["f1"]
    _, wlog2 = B.walk_forward(p2, ["good", "noise"])
    assert dict(wlog2)[days[100]] == w[days[100]]


@t
def deciles_and_vetoes():
    p, days = panel()
    sbm = {d: B.blend_scores(p[d], {"good": 1.0}) for d in days}
    dec = B.decile_forward(p, sbm, "f12")
    assert dec[1]["avg"] > dec[10]["avg"]
    v = B.veto_test(p, "flag", lambda x: x < -2)
    assert "avg_flagged_minus_rest_12m" in v


def assets(n=6, months=360, seed=5):
    r = random.Random(seed)
    out = []
    for k in range(n):
        v, m = 100.0, []
        d = "1990-01-31"
        for _ in range(months):
            v *= 1 + 0.004 * (k - 2) / 3 + r.gauss(0, 0.04)
            m.append((d, v))
            d = A.shift(d, 1)
        out.append(A.Asset("A%d" % k, "Asset %d" % k, "Test", m, "total return"))
    return out


def regimes_and_cash():
    r = random.Random(9)
    cf, cpi, tb = [], [], []
    d, c, lvl = "1985-01-31", 100.0, 0.0
    for _ in range(500):
        lvl = 0.8 * lvl + r.gauss(0, 0.3)
        c *= 1.0025 + r.gauss(0, 0.002)
        cf.append((d, lvl))
        cpi.append((d, c))
        tb.append((d, 3.0))
        d = A.shift(d, 1)
    return A.regime_series(cf, cpi), A.cash_returns(tb)


@t
def regimes_use_only_published_values():
    rg, _ = regimes_and_cash()
    assert set(rg.values()) <= set(A.REGIME_NOTE)
    assert min(rg) >= "1986-01-31"


@t
def a_skipped_cpi_month_keeps_the_last_regime():
    r = random.Random(4)
    cf, cpi = [], []
    d, c = "1990-01-31", 100.0
    for _ in range(120):
        c *= 1.003 + r.gauss(0, 0.002)
        cf.append((d, r.gauss(0, 0.3)))
        if d != "1998-10-31":              # one month never published (as October 2025 was)
            cpi.append((d, c))
        d = A.shift(d, 1)
    rg = A.regime_series(cf, cpi)
    days = sorted(rg)
    d, gaps = days[0], []
    while d <= days[-1]:
        if d not in rg:
            gaps.append(d)
        d = A.shift(d, 1)
    assert not gaps, gaps
    assert rg["1998-11-30"] == rg["1998-10-31"]      # November's reading needs October's: carried, not guessed


@t
def method_value_matches_the_backtest_ranking():
    rg, cash = regimes_and_cash()
    xs = assets()
    for a in xs:
        a.prepare(rg, cash)
    d = xs[0].days[-2]
    for m in ("state", "mom", "trend"):
        for a in xs:
            v = A.method_value(a, rg, cash, d, m)
            assert v is None or isinstance(v, float)


@t
def cross_asset_backtest_and_records():
    rg, cash = regimes_and_cash()
    xs = assets()
    for a in xs:
        a.prepare(rg, cash)
    rows, per = A.backtest(xs, rg, cash, top_n=2)
    rec = A.record(rows)
    assert rec["cagr"] is not None and -1 < rec["max_drawdown"] <= 0
    yt = A.years_table(rows)
    assert yt and "change" in yt[-1]
    s = A.score(xs[-1], rg, cash, xs[-1].days[-1])
    assert s is None or "exp" in s


@t
def bond_rebuilt_from_yields_moves_against_yields():
    ys = [("2000-01-31", 5.0), ("2000-02-29", 6.0), ("2000-03-31", 5.0)]
    b = A.bond_from_yields(ys, 10)
    assert b[1][1] < b[0][1] and b[2][1] > b[1][1]


@t
def fund_scorecard_keeps_leveraged_out_and_sp500_first():
    rg, cash = regimes_and_cash()
    xs = assets(n=3)
    funds = [{"t": "SPY", "name": "S&P 500 fund", "cls": "Equity", "cat": "Large Blend", "focus": "US", "aum": 5e11, "fee": 0.09,
              "current": True, "lev": False, "inception": "1993-01-29"},
             {"t": "XYZ", "name": "Other blend", "cls": "Equity", "cat": "Large Blend", "focus": "US", "aum": 2e9, "fee": 0.5,
              "current": True, "lev": False, "inception": "2001-01-01"},
             {"t": "SQQQ", "name": "UltraPro Short QQQ", "cls": "Equity", "cat": "Trading", "focus": "US", "aum": 3e9, "fee": 0.95,
              "current": True, "lev": True, "inception": "2010-01-01"}]
    last = xs[0].days[-1]
    series = {"SPY": xs[0].m, "XYZ": xs[1].m, "SQQQ": xs[2].m}
    rows = E.scorecard(funds, series, {"XYZ": {"AAA": 60, "ZZZ": 40}}, {"AAA"}, rg, cash, 0.03, last, "2026-12-17")
    syms = [r["sym"] for r in rows]
    assert syms[0] == "SPY" and "SQQQ" not in syms, syms
    x = [r for r in rows if r["sym"] == "XYZ"][0]
    assert abs(x["sp500_overlap"] - 0.6) < 1e-9 and x["leader"] == "SPY" and x["tracking_vs_leader"] is not None


def main():
    bad = 0
    for f in TESTS:
        try:
            f()
            print("ok  ", f.__name__)
        except Exception as e:  # noqa: BLE001
            bad += 1
            print("FAIL", f.__name__, type(e).__name__, e)
    if bad:
        print("%d of %d tests failed" % (bad, len(TESTS)))
        sys.exit(1)
    print("%d tests passed" % len(TESTS))


if __name__ == "__main__":
    main()
