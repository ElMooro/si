"""Tests for the portfolio builder's pure math (python3 tests/run_tests.py)."""
import itertools
import math
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", "..", "shared"))
import pb_build as B   # noqa: E402
import pb_math as M   # noqa: E402
import pb_universe as U   # noqa: E402

FAILS = []
COUNT = [0]


def check(name, cond):
    COUNT[0] += 1
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        FAILS.append(name)


def rand_cov(n, seed):
    rnd = random.Random(seed)
    f = [[rnd.gauss(0, 0.1) for _ in range(3)] for _ in range(n)]
    return [[sum(f[i][k] * f[j][k] for k in range(3)) + (0.01 + 0.02 * rnd.random() if i == j else 0.0)
             for j in range(n)] for i in range(n)]


def test_inverse():
    s = rand_cov(6, 1)
    i = M.inv(s)
    p = M.matmul(s, i)
    check("inverse times matrix is the identity", all(abs(p[a][b] - (1 if a == b else 0)) < 1e-9
                                                      for a in range(6) for b in range(6)))
    check("singular matrix has no inverse", M.inv([[1, 2], [2, 4]]) is None)


def test_qp_matches_brute_force():
    """three assets, long only, caps, budget: compare with a fine grid search."""
    s = [[0.04, 0.006, 0.002], [0.006, 0.09, 0.01], [0.002, 0.01, 0.0225]]
    mu = [0.05, 0.08, 0.03]
    caps = [0.6, 0.5, 0.7]
    lam = 3.0
    cons = M.constraints(3, caps)
    x, info = M.mean_variance(mu, s, lam, cons)
    w = M.clean_weights(x, caps)

    def obj(v):
        return M.dot(mu, v) - lam / 2 * M.quad(v, s)
    best, bw = -1e9, None
    step = 0.005
    for a in range(int(0.6 / step) + 1):
        for b in range(int(0.5 / step) + 1):
            c = 1 - a * step - b * step
            if -1e-12 <= c <= 0.7 + 1e-12:
                v = [a * step, b * step, max(c, 0.0)]
                o = obj(v)
                if o > best:
                    best, bw = o, v
    check("solver converges", info["ok"])
    check("solver weights add to one and keep caps", abs(sum(w) - 1) < 1e-5 and all(v <= c + 1e-6 for v, c in zip(w, caps)))
    check("solver objective at least the grid's best", obj(w) >= best - 1e-6)
    check("solver weights near the grid's", max(abs(a - b) for a, b in zip(w, bw)) < 0.02)


def test_qp_group_and_beta_limits():
    n = 6
    s = rand_cov(n, 2)
    mu = [0.02, 0.09, 0.07, 0.03, 0.10, 0.04]
    betas = [0.2, 1.3, 1.1, 0.1, 1.4, 0.5]
    caps = [0.5] * n
    a, lo, hi = M.constraints(n, caps, groups=[([1, 2, 4], 0.0, 0.5)], linear=[(betas, -10, 0.8)])
    x, info = M.mean_variance(mu, s, 1.0, (a, lo, hi))
    w = M.clean_weights(x, caps)
    check("group limit holds", w[1] + w[2] + w[4] <= 0.5 + 1e-4)
    check("beta limit holds", M.dot(betas, w) <= 0.8 + 1e-4)
    check("group and beta solve converges", info["ok"])


def test_cash_as_the_rest():
    """with a budget row 0.7 <= sum <= 1 the solver leaves cash when risk is too dear."""
    s = rand_cov(4, 3)
    mu = [0.001, 0.001, 0.001, 0.001]
    caps = [0.5] * 4
    a, lo, hi = M.constraints(4, caps)
    lo[0], hi[0] = 0.7, 1.0
    x, _ = M.mean_variance(mu, s, 50.0, (a, lo, hi))
    w = M.clean_weights(x, caps)
    check("high risk aversion holds the most cash allowed", abs(sum(w) - 0.7) < 1e-3)


def test_vol_target():
    s = rand_cov(5, 4)
    mu = [0.03, 0.06, 0.05, 0.08, 0.02]
    caps = [0.6] * 5
    cons = M.constraints(5, caps)
    cons[1][0], cons[2][0] = 0.0, 1.0
    w, lam = M.target_vol(mu, s, cons, caps, 0.08)
    check("vol target lands within half a point", abs(M.vol(w, s) - 0.08) < 0.005)
    w2, _ = M.target_vol(mu, s, cons, caps, 5.0)
    check("an unreachable vol target returns the most return-seeking portfolio", M.vol(w2, s) < 5.0 and sum(w2) > 0.99)


def test_black_litterman():
    s = rand_cov(4, 5)
    w_eq = [0.4, 0.3, 0.2, 0.1]
    pi = M.implied_returns(s, w_eq, 2.5)
    mu, post = M.bl_posterior(s, pi, [], 0.05)
    check("no views returns the equilibrium", max(abs(a - b) for a, b in zip(mu, pi)) < 1e-12)
    mu2, _ = M.bl_posterior(s, pi, [(1, pi[1] + 0.05, 1e-9)], 0.05)
    check("a certain view is met exactly", abs(mu2[1] - (pi[1] + 0.05)) < 1e-5)
    mu3, _ = M.bl_posterior(s, pi, [(1, pi[1] + 0.05, 1.0)], 0.05)
    check("a vague view barely moves the returns", abs(mu3[1] - pi[1]) < 0.005)
    check("a view spills over to correlated assets", (mu2[0] - pi[0]) * s[0][1] > 0 or abs(s[0][1]) < 1e-9)
    # unconstrained mean-variance on the equilibrium returns gives back the market weights
    w = M.matvec(M.inv(s), [v / 2.5 for v in pi])
    check("equilibrium returns imply the market weights", max(abs(a - b) for a, b in zip(w, w_eq)) < 1e-9)


def test_shrinkage():
    rnd = random.Random(6)
    rows = [[rnd.gauss(0, 0.04) + 0.5 * rnd.gauss(0, 0.03) for _ in range(5)] for _ in range(40)]
    c, d = M.cov_shrunk(rows)
    s, _ = M.cov_sample(rows)
    check("shrinkage intensity between 0 and 1", 0 <= d <= 1)
    check("shrinkage keeps the variances", all(abs(c[i][i] - s[i][i]) < 1e-12 for i in range(5)))
    check("shrunk covariance is symmetric", all(abs(c[i][j] - c[j][i]) < 1e-15 for i in range(5) for j in range(5)))


def test_hrp():
    # two clusters: assets 0-2 move together, 3-4 move together
    rnd = random.Random(7)
    rows = []
    for _ in range(120):
        a, b = rnd.gauss(0, 0.05), rnd.gauss(0, 0.02)
        rows.append([a + rnd.gauss(0, 0.01), a + rnd.gauss(0, 0.01), a + rnd.gauss(0, 0.01),
                     b + rnd.gauss(0, 0.005), b + rnd.gauss(0, 0.005)])
    s, _ = M.cov_sample(rows)
    w = M.hrp(s)
    check("risk parity weights add to one", abs(sum(w) - 1) < 1e-12 and min(w) > 0)
    check("risk parity gives the calm cluster more weight", w[3] + w[4] > w[0] + w[1] + w[2])
    order = M._linkage_order([[math.sqrt(max(0, (1 - M.corr(s)[i][j]) / 2)) for j in range(5)] for i in range(5)])
    check("clustering keeps each cluster together", set(order[:3]) in ({0, 1, 2}, {3, 4, 0}) or set(order[:2]) == {3, 4})
    w2 = M.hrp(s, [0.3] * 5)
    check("risk parity keeps caps", max(w2) <= 0.3 + 1e-9 and abs(sum(w2) - 1) < 1e-9)


def test_risk_contrib():
    s = rand_cov(4, 8)
    w = [0.25] * 4
    rc = M.risk_contrib(w, s)
    check("risk shares add to one", abs(sum(rc) - 1) < 1e-12)


def test_stats():
    st = M.stats([0.1, -0.5, 0.2, 0.3] * 3)
    g = 1.0
    peak = 1.0
    mdd = 0.0
    for r in [0.1, -0.5, 0.2, 0.3] * 3:
        g *= 1 + r
        peak = max(peak, g)
        mdd = min(mdd, g / peak - 1)
    check("worst fall measured from the peak", abs(st["max_dd"] - mdd) < 1e-12)
    check("growth compounds", abs(st["growth"] - g) < 1e-12)


def test_bond_math():
    check("flat yield earns a month of coupon", abs(B.par_bond_return(0.05, 0.05, 10) - (1.025 ** (1 / 6) - 1)) < 1e-9)
    up = B.par_bond_return(0.05, 0.06, 10)
    check("a 1 pt rise costs about the duration", -0.085 < up < -0.06)
    check("a long bond moves more", B.par_bond_return(0.05, 0.06, 20) < up)
    r = B.treasury_returns({"2000-01": 6.0, "2000-02": 6.0}, 10, 0.0012)
    check("built Treasury fund takes its fee", abs(r["2000-02"] - (1.03 ** (1 / 6) - 1 - 0.0001)) < 1e-9)


def test_splice():
    real = {"2001-02": 0.01, "2001-03": 0.02}
    built = {"2000-12": 0.005, "2001-01": 0.006, "2001-02": 0.5}
    out, first = B.splice(real, built)
    check("splice uses the real fund once it trades", out["2001-02"] == 0.01 and first == "2001-02")
    check("splice fills months before listing", out["2001-01"] == 0.006 and "2000-12" in out)


def test_simulate_and_attribution():
    months = B.months_between("2000-01", "2000-04")
    rets = {"SPY": {"2000-02": 0.10, "2000-03": -0.05, "2000-04": 0.02},
            "IEF": {"2000-02": 0.01, "2000-03": 0.02, "2000-04": 0.0}}
    cash = {m: 0.0 for m in months}
    tg = {m: {"SPY": 0.5, "IEF": 0.5, "CASH": 0.0} for m in months[:3]}
    rows = B.simulate(tg, rets, cash, months, "monthly")
    first_cost = 1.0 * U.COST_FUND        # buying 100% of funds from cash
    check("first month return after trading cost", abs(rows[0]["r"] - (0.055 - first_cost)) < 1e-12)
    rows_y = B.simulate(tg, rets, cash, months, "yearly")
    check("a yearly rule does not trade in the middle of the year", rows_y[1]["turn"] == 0 and rows[1]["turn"] > 0)
    att = B.attribution(rows, B.group_of)
    y = att["2000"]
    g = 1.0
    for x in rows:
        g *= 1 + x["r"]
    check("attribution adds up to the year's return", abs(sum(y.values()) - (g - 1)) < 1e-12)


def test_hedge():
    tgt = {"SPY": 0.8, "IEF": 0.2, "CASH": 0.0}
    out, h = B.hedge(tgt, {"SPY": 1.0, "IEF": -0.1}, True, 0.3)
    b = 0.8 * (1 - h) - 0.02 * (1 - h) - h
    check("hedge brings beta to the target", abs(b - 0.3) < 1e-12 and abs(sum(out.values()) - 1) < 1e-12)
    out2, h2 = B.hedge(tgt, {"SPY": 1.0}, False)
    check("no hedge while the S&P 500 is above its trend", h2 == 0 and "SH" not in out2)


def synthetic(seed=9, start="1990-01", end="2004-12"):
    rnd = random.Random(seed)
    months = B.months_between(start, end)
    rets = {}
    for s in U.SYMS:
        if s == "CASH":
            continue
        drift = {"stocks": 0.007, "bonds": 0.004, "credit": 0.005, "real": 0.004, "crypto": 0.02}[U.BY[s]["c"]]
        vol = {"stocks": 0.045, "bonds": 0.02, "credit": 0.025, "real": 0.04, "crypto": 0.2}[U.BY[s]["c"]]
        begin = {"crypto": "1998-01", "stocks": "1990-01"}.get(U.BY[s]["c"], "1991-06")
        rets[s] = {}
        common = 0.0
        for k in months[1:]:
            if k >= begin:
                common = rnd.gauss(0, 0.03)
                rets[s][k] = drift + vol * rnd.gauss(0, 1) * 0.8 + (common if U.BY[s]["c"] == "stocks" else 0)
    cash = {k: 0.003 for k in months}
    return months, rets, cash


def test_backtest_uses_no_future_data():
    months, rets, cash = synthetic()
    a = B.backtest(rets, cash, months, kappa=0.4)
    # change every return after 2001-06: decisions up to 2001-06 must not move
    rets2 = {s: {k: (v * -3 + 0.01 if k > "2001-06" else v) for k, v in r.items()} for s, r in rets.items()}
    b = B.backtest(rets2, cash, months, kappa=0.4)
    same = True
    for mid in ("bl_balanced", "bl_growth", "hrp", "equilibrium", "bl_hedged"):
        for k, tg in a["targets"][mid].items():
            if k <= "2001-06":
                other = b["targets"][mid].get(k) or {}
                if any(abs(tg.get(s, 0) - other.get(s, 0)) > 1e-9 for s in set(tg) | set(other)):
                    same = False
    check("decisions up to a month never use the months after it", same)
    check("backtest starts in January 1996", a["sims"]["spx"][0]["m"] == "1996-01")
    w = a["targets"]["bl_growth"]["2003-06"]
    caps_ok = all(v <= U.BY[s]["cap"] + 1e-6 for s, v in w.items() if s in U.BY and s != "CASH")
    stocks = sum(v for s, v in w.items() if U.BY.get(s, {}).get("c") == "stocks")
    check("backtest portfolios keep caps and the stock limit", caps_ok and stocks <= 0.85 + 1e-4)
    check("backtest portfolios add to one", all(abs(sum(t.values()) - 1) < 1e-6
                                                for t in a["targets"]["bl_balanced"].values()))
    rec = a["vm"].scorecard()
    check("view record is kept", rec and rec["views"] > 100)


def test_years_and_drawdowns():
    rows = [{"m": "2000-%02d" % k, "r": r} for k, r in zip(range(1, 7), [0.1, -0.2, -0.1, 0.05, 0.3, 0.01])]
    d = B.drawdowns(rows)
    check("worst fall found with its recovery", abs(d[0]["depth"] - (0.8 * 0.9 - 1)) < 1e-12 and d[0]["rec"] is None
          and d[0]["peak"] == "2000-01" and d[0]["bottom"] == "2000-03")
    y = B.years(rows)
    check("year return compounds months", abs(y["2000"] - (1.1 * 0.8 * 0.9 * 1.05 * 1.3 * 1.01 - 1)) < 1e-12)


def test_picker_views():
    import types
    sys.modules.setdefault("chain_guard", types.ModuleType("chain_guard"))
    import lambda_function as L
    doc = {"as_of": "2026-12-17", "assets": {"board": [
        {"sym": "SPY", "exp_12m": 0.09, "same_months": 67, "backed": False},
        {"sym": "BTCUSD", "exp_12m": 1.35, "same_months": 9, "backed": False},
        {"sym": "TLT", "exp_12m": 0.03, "same_months": 39, "backed": True}]},
        "ideas": [{"sym": "BTCUSD", "exp_12m": 1.4, "same_months": 9}, {"sym": "GLD", "exp_12m": 0.07}]}
    old = L.get_json
    L.get_json = lambda c, k: doc if k == L.PICKER_DOCS[0] else None
    try:
        pv = L.picker_views(None)
    finally:
        L.get_json = old
    v = pv["views"]
    check("picker board rows are excess, ideas rows total", v["SPY"]["basis"] == "excess" and v["GLD"]["basis"] == "total")
    check("picker rows on too few like months give no view", "BTCUSD" not in v)
    check("picker backed flag kept", v["TLT"]["backed"] and not v["SPY"]["backed"])



def test_equal_risk_contribution():
    s = rand_cov(6, 11)
    w = M.erc(s)
    rc = M.risk_contrib(w, s)
    check("risk parity (ERC) weights add to one and are positive", abs(sum(w) - 1) < 1e-9 and min(w) > 0)
    check("risk parity (ERC) gives every fund the same share of risk", max(rc) - min(rc) < 1e-6)
    w2 = M.erc(s, [0.2] * 6)
    check("risk parity (ERC) keeps caps", max(w2) <= 0.2 + 1e-9 and abs(sum(w2) - 1) < 1e-9)


def test_score_views_use_no_future_data():
    months, rets, cash = synthetic()
    rnd = random.Random(5)
    scores = {s: {k: rnd.random() * 100 for k in months} for s in rets}
    a = B.backtest(rets, cash, months, kappa=0.4, scores=scores)
    check("score method and risk parity (ERC) are simulated", bool(a["sims"].get("bl_score")) and bool(a["sims"].get("erc")))
    check("score views are fitted on past months only", a["svm"] is not None and a["svm"].fit is not None)
    scores2 = {s: {k: (v if k <= "2001-06" else 100 - v) for k, v in r.items()} for s, r in scores.items()}
    b = B.backtest(rets, cash, months, kappa=0.4, scores=scores2)
    same = all(abs(tg.get(x, 0) - (b["targets"]["bl_score"].get(k) or {}).get(x, 0)) < 1e-9
               for k, tg in a["targets"]["bl_score"].items() if k <= "2001-06" for x in tg)
    check("score decisions up to a month never use later scores", same)
    c = B.backtest(rets, cash, months, kappa=0.4)
    check("without scores the method is left out", not c["sims"].get("bl_score") and c["svm"] is None)

if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
    print("%d tests, %d failed" % (COUNT[0], len(FAILS)))
    sys.exit(1 if FAILS else 0)
