"""Tested records of the eight tools, from the study of Dec 19, 2026 (scripts in the task notes).

Walk-forward everywhere: every rule and setting was picked on 1996-2010 ("train") and checked untouched on 2011-2026
("test"); forecasts and parameters only ever use data from before the day they are used. Markets: the 85 daily charts in
aws/ops/reports/8011-pattern-bars.json.gz (S&P 500, Nasdaq, Dow, 50+ large US stocks, sector and country funds, gold,
silver, oil, Treasuries, bitcoin) unless a row says otherwise. jh-chart-quant.js carries the same dict
(tests/chart-quant.test.js checks they are equal). Verdicts are plain: "edge", "risk" (cuts risk, not a return edge) or
"none"."""

RECORD = {
    "garch": {
        "verdict": "edge",
        "what": "next 21 trading days' volatility",
        "markets": {"train": 67, "test": 82},
        # QLIKE loss (lower is better; the standard score for volatility forecasts), average over markets
        "qlike": {"train": {"garch": 0.243, "ewma": 0.253, "last_month": 0.314, "last_3m": 0.252, "last_year": 0.330},
                  "test": {"garch": 0.304, "ewma": 0.380, "last_month": 0.461, "last_3m": 0.396, "last_year": 0.393}},
        # share of markets where GARCH beat the simpler forecast
        "beats": {"train": {"last_month": 97, "ewma": 67}, "test": {"last_month": 100, "ewma": 99}},
        # average miss in volatility points (annualised) and typical miss as a share of the actual
        "miss_pts": {"test": {"garch": 3.5, "ewma": 3.6, "last_month": 3.9}},
        "miss_pct": {"test": {"garch": 35, "ewma": 31, "last_month": 33}},
    },
    "cvar": {
        "verdict": "edge",
        "what": "1-day 95% value at risk and expected shortfall (CVaR)",
        "days": {"train": 166645, "test": 309493},
        # breach = share of days the loss went past the VaR (95% means 5% is right); es = actual average loss on those
        # days over the forecast CVaR (1.00 is right)
        "fhs": {"train": {"breach": 4.98, "es": 1.00}, "test": {"breach": 5.07, "es": 1.01}},
        "hist": {"train": {"breach": 5.47, "es": 1.05}, "test": {"breach": 5.25, "es": 1.04}},
        "normal": {"train": {"breach": 4.42, "es": 1.12}, "test": {"breach": 4.35, "es": 1.17}},
    },
    "voltarget": {
        "verdict": "risk",
        "what": "size = the market's own normal volatility / GARCH forecast (capped at 2x), against holding the same average amount",
        "markets": {"train": 67, "test": 82},
        "sharpe_better_pct": {"train": 70, "test": 48},
        "drawdown_better_pct": {"train": 85, "test": 74},
        "median": {"train": {"sharpe": [0.39, 0.47], "mdd": [-68.9, -59.6], "cvar": [4.95, 3.88]},
                   "test": {"sharpe": [0.50, 0.49], "mdd": [-55.5, -52.2], "cvar": [4.04, 3.60]}},
        "spx": {"train": {"hold": {"cagr": 3.9, "vol": 22.5, "sharpe": 0.28, "mdd": -59.1}, "vt": {"cagr": 3.9, "vol": 17.3, "sharpe": 0.31, "mdd": -50.9}},
                "test": {"hold": {"cagr": 11.1, "vol": 16.9, "sharpe": 0.71, "mdd": -33.5}, "vt": {"cagr": 8.8, "vol": 12.9, "sharpe": 0.72, "mdd": -17.4}}},
    },
    "momentum": {
        "verdict": "risk",
        "what": "12-1 month momentum (price change from 12 months ago to 1 month ago), month end",
        # next month's average return after an up signal vs a down signal
        "next_month": {"train": {"up": 1.40, "down": 0.74}, "test": {"up": 1.06, "down": 1.11}},
        "spx_next_month": {"train": {"up": 1.02, "down": -0.77, "down_n": 52}, "test": {"up": 0.87, "down": 1.54, "down_n": 27}},
        # long when the signal is up, cash otherwise, against holding (median market)
        "long_flat": {"train": {"sharpe": [0.45, 0.44], "mdd": [-47.3, -67.8]}, "test": {"sharpe": [0.37, 0.50], "mdd": [-38.2, -46.8]}},
        # 32 index, commodity, currency and Treasury markets, risk-weighted (Moskowitz, Ooi, Pedersen 2012 style)
        "portfolio": {"markets": 32,
                      "train": {"long_short": 1.11, "long_flat": 1.17, "hold": 0.81, "mdd": [-9.2, -6.2, -13.8]},
                      "test": {"long_short": 0.20, "long_flat": 0.24, "hold": 0.18, "mdd": [-10.3, -9.1, -13.1]}},
    },
    "regime": {
        "verdict": "risk",
        "what": "3-state hidden Markov model on S&P 500 daily moves (calm, stressed, crisis), fitted on 1990-2010",
        "states": {"calm": {"ret": 18.2, "vol": 9.3}, "stressed": {"ret": 2.2, "vol": 18.2}, "crisis": {"ret": -43.6, "vol": 44.2}},
        "rule": {"calm": 1.0, "stressed": 0.5, "crisis": 0.25},
        "spx": {"train": {"hold": {"cagr": 4.9, "sharpe": 0.33, "mdd": -56.8}, "rule": {"cagr": 3.5, "sharpe": 0.38, "mdd": -35.8}},
                "test": {"hold": {"cagr": 11.7, "sharpe": 0.73, "mdd": -33.9}, "rule": {"cagr": 7.1, "sharpe": 0.74, "mdd": -13.7}}},
        # chance of an S&P 500 dip of more than 5% within the next month, by state at month end
        "dip5": {"train": {"calm": 7, "stressed": 20, "crisis": 53}, "test": {"calm": 10, "stressed": 21, "crisis": 45}},
    },
    "hurst": {
        "verdict": "none",
        "what": "Hurst exponent on the last 252 days (variance scaling): above 0.5 trending, below mean-reverting",
        "median_h": {"train": 0.45, "test": 0.47},
        # risk-scaled payoff of following the last 3 months' trend over the next month, by Hurst bucket
        "trend_payoff": {"train": {"above_055": 0.12, "all": 0.05}, "test": {"above_055": 0.01, "all": 0.04}},
        "revert_payoff": {"train": {"below_045": 0.010, "all": 0.014}, "test": {"below_045": 0.017, "all": 0.009}},
    },
    "carry": {
        "verdict": "edge",
        "what": "currency carry: long the 4 currencies paying the most interest over the dollar, short the 4 paying the least, monthly (9 major + 5 emerging)",
        "basket": {"train": {"sharpe": 0.77, "cagr": 7.5, "mdd": -17.4}, "test": {"sharpe": 0.50, "cagr": 3.7, "mdd": -17.5}},
        "g10_only": {"train": 0.62, "test": 0.35},
        "single": {"train": {"pos": 0.49, "neg": -0.14}, "test": {"pos": -0.02, "neg": -0.16}},
        # 10-year Treasury held only when the curve is upward sloping (10y above the 3-month bill), else bills
        "bond_curve": {"train": {"rule": 0.32, "hold": 0.35}, "test": {"rule": 0.07, "hold": 0.04, "mdd": [-23.8, -32.6]}},
        "no_data": "commodity carry needs futures curves; no free history, so it is left out",
    },
    "kalman": {
        "verdict": "risk",
        "what": "local linear trend Kalman filter on log prices; trend up when the filtered slope is above 0",
        "spx": {"train": {"kalman": {"sharpe": 0.39, "mdd": -35.5, "switches": 4.3}, "sma200": {"sharpe": 0.49, "mdd": -28.3, "switches": 8.5}, "hold": {"sharpe": 0.33, "mdd": -56.8}},
                "test": {"kalman": {"sharpe": 0.73, "mdd": -22.4, "switches": 4.2}, "sma200": {"sharpe": 0.65, "mdd": -19.7, "switches": 8.4}, "hold": {"sharpe": 0.71, "mdd": -33.9}}},
        "markets": {"train": {"kalman": 0.29, "sma200": 0.31, "hold": 0.42}, "test": {"kalman": 0.37, "sma200": 0.37, "hold": 0.50}},
        # trading days from the 8 big S&P 500 tops and bottoms since 2000 to the signal turning, median
        "lag_days": {"kalman": 26, "sma200": 34, "cross50_200": 74},
        "q_ratio": 0.003,
    },
}

TOOLS = ["momentum", "voltarget", "garch", "regime", "hurst", "carry", "kalman", "cvar"]
