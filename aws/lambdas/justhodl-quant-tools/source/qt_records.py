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

# Second batch (Khalid, 2026-12-19 04:49 UTC: "I loveeeee these mathematical formulas keep adding whatever ones that you
# think would improve my system"). Same walk-forward rule: settings picked on 1996-2010, checked untouched on 2011-2026.
# Markets: the 74 daily series of the first study (funds, 30 large US stocks, metals, oil, the dollar, the 10-year
# Treasury) unless a row says otherwise. S&P 500 rules: next-day returns, cash earns nothing (as in RECORD).
# jh-chart-quant.js carries the same dict (tests/chart-quant.test.js checks they are equal).
RECORD_MORE = {
    "vrp": {
        "verdict": "edge",
        "what": "volatility risk premium: VIX squared minus GARCH's 21-day variance forecast for the S&P 500 (implied minus expected)",
        # holding the S&P 500 only while the premium is above 0 (cash when options price less risk than GARCH expects)
        "spx": {"train": {"hold": {"cagr": 4.9, "sharpe": 0.33, "mdd": -56.8}, "rule": {"cagr": 8.1, "sharpe": 0.51, "mdd": -51.9}, "invested": 90},
                "test": {"hold": {"cagr": 11.7, "sharpe": 0.73, "mdd": -33.9}, "rule": {"cagr": 11.3, "sharpe": 0.79, "mdd": -20.3}, "invested": 84}},
        # S&P 500 return over the next 3 months by premium fifth (top fifth, bottom fifth, any day)
        "next_3m": {"train": {"top": 5.4, "bottom": -1.5, "all": 1.6}, "test": {"top": 4.9, "bottom": 4.5, "all": 3.0}},
        "below_zero_pct": {"train": 10.5, "test": 15.5},
    },
    "corr": {
        "verdict": "edge",
        "what": "correlation with the S&P 500 over the next 3 months: exponential average of daily moves (lambda 0.99) blended 80/20 with the 10-year correlation",
        "markets": {"train": 69, "test": 73},
        # average miss against the next 3 months' actual correlation
        "miss": {"train": {"forecast": 0.118, "last_year": 0.125, "last_3y": 0.139}, "test": {"forecast": 0.139, "last_year": 0.148, "last_3y": 0.152}},
        "beats_last_year_pct": {"train": 81, "test": 96},
        # crash-day capture: move on the S&P 500's worst 5% of days over the S&P's, last 3 years; rank correlation with the
        # next year's capture across markets (plain beta for comparison), and next year's capture of the lowest and highest third
        "capture_rank": {"train": {"capture": 0.73, "beta": 0.75, "corr": 0.53}, "test": {"capture": 0.83, "beta": 0.84, "corr": 0.61}},
        "capture_thirds": {"train": {"low": 0.34, "high": 1.23}, "test": {"low": 0.18, "high": 1.21}},
        "lam": 0.99, "blend": 0.2,
    },
    "cusum": {
        "verdict": "risk",
        "what": "two-sided CUSUM on daily moves over their own GARCH volatility: a break is flagged when the moves since the last flag add up to 12 standard deviations",
        "markets": {"train": 64, "test": 64},
        # half position after a break down until a break up, against holding
        "sharpe_better_pct": {"train": 58, "test": 30},
        "drawdown_better_pct": {"train": 97, "test": 95},
        "median_mdd_cut": {"train": 13.8, "test": 9.1},
        "switches": {"train": 1.2, "test": 1.3},
        "spx": {"train": {"hold": {"cagr": 4.9, "sharpe": 0.33, "mdd": -56.8}, "rule": {"cagr": 6.1, "sharpe": 0.46, "mdd": -36.5}},
                "test": {"hold": {"cagr": 11.7, "sharpe": 0.73, "mdd": -33.9}, "rule": {"cagr": 8.8, "sharpe": 0.73, "mdd": -23.2}}},
        "k": 0.0, "h": 12.0,
    },
    "credit": {
        "verdict": "risk",
        # Khalid, 2026-12-19 14:37 UTC: "In the credit spread trebd instead of baa use below CCC". ICE BofA's CCC & lower history
        # starts 1996-12-31, so the 1-year average and the rule start in Dec 1997: early years are 1998-2010 here.
        "what": "credit spread trend: the ICE BofA CCC & lower US high-yield spread (the riskiest junk bonds) against its own 1-year average (above = widening)",
        "series": "BAMLH0A3HYC", "from": "1996-12-31", "train_from": 1998,
        "spx": {"train": {"hold": {"cagr": 2.2, "sharpe": 0.21, "mdd": -56.8}, "rule": {"cagr": 2.8, "sharpe": 0.26, "mdd": -40.6}, "invested": 74},
                "test": {"hold": {"cagr": 11.7, "sharpe": 0.73, "mdd": -33.9}, "rule": {"cagr": 9.5, "sharpe": 0.84, "mdd": -20.0}, "invested": 77}},
        # chance of an S&P 500 dip of more than 5% within the next month: while widening, and on any day
        "dip5": {"train": {"widening": 17.6, "all": 13.2}, "test": {"widening": 11.2, "all": 7.6}},
        # the Baa version it replaced, same rule and same years (1998-2010, 2011-2026)
        "baa": {"train": {"rule": {"cagr": 3.7, "sharpe": 0.33, "mdd": -33.1}, "invested": 74},
                "test": {"rule": {"cagr": 9.0, "sharpe": 0.77, "mdd": -21.3}, "invested": 80}, "dip5_test": 10.6},
    },
    # Khalid, 2026-12-19 15:25 UTC: "On 12-1 momwntum add change aver a year go and add it a new icon. Lets test and see".
    # Month ends; 12-1 momentum = price a month back over price twelve months back; its change on a year = that minus its
    # reading 12 months earlier. Rule picked on 1996-2010 (half a position while the change is negative), checked on 2011-2026.
    "momyoy": {
        "verdict": "risk",
        "what": "12-1 momentum's change on a year: today's 12-1 momentum minus its reading 12 months earlier (is the trend gaining or losing strength); month ends",
        "markets": {"train": 31, "test": 35},
        "drawdown_better_pct": {"train": 97, "test": 86}, "median_mdd_cut": {"train": 12.3, "test": 5.4},
        "sharpe_better_pct": {"train": 61, "test": 31},
        "spx": {"train": {"hold": {"cagr": 6.7, "sharpe": 0.48, "mdd": -50.8}, "rule": {"cagr": 5.9, "sharpe": 0.57, "mdd": -34.2}, "invested": 72,
                          "mom": {"cagr": 8.3, "sharpe": 0.68, "mdd": -33.9}},
                "test": {"hold": {"cagr": 13.6, "sharpe": 0.99, "mdd": -23.9}, "rule": {"cagr": 10.1, "sharpe": 0.94, "mdd": -19.4}, "invested": 74,
                         "mom": {"cagr": 12.8, "sharpe": 0.99, "mdd": -19.4}}},
        # early warning: with 12-1 momentum still positive, how often it was negative 6 months later when its change on a year
        # was negative vs any positive month; and the mirror for up turns
        "turn_down_6m": {"train": [23.2, 19.0], "test": [28.9, 21.1]},
        "turn_up_6m": {"train": [48.0, 38.8], "test": [50.0, 48.2]},
        # next 3 months: average return when the change was up vs down; share of months its sign called the next 3 months
        "next_3m": {"train": {"up": 2.16, "down": 1.78, "hit": 51.6, "always_up": 60.3}, "test": {"up": 4.15, "down": 2.85, "hit": 50.9, "always_up": 63.3}},
    },
    # Khalid, 2026-12-19 16:19 UTC: "Do the same for volume Add another indicator for volume change over year". Daily bars with
    # volume of 82 large US stocks and funds (today's names, so survivorship), month ends; rules judged on 1996-2010, checked on
    # 2011-2026. Volume change = the last 21 days' average volume over the same 21 days a year earlier (log, shown in %).
    "volyoy": {
        "verdict": "none",
        "what": "volume change on a year: the last 21 days' average volume against the same 21 days a year earlier",
        "markets": 82,
        # next 3 months, percentage points over the average of all markets that month, quarters apart (t-stat, share of quarters ahead)
        "top_fifth": {"train": {"edge": 0.76, "t": 1.26, "won": 55}, "test": {"edge": 1.12, "t": 1.95, "won": 54}},
        # volume up more than 25% on a year while the price rose more than 5% over 3 months (volume confirms the move)
        "confirm": {"train": {"edge": 1.43, "t": 1.18, "won": 48, "next3m": 5.04, "all": 3.91}, "test": {"edge": 6.86, "t": 3.17, "won": 66, "next3m": 7.19, "all": 4.04}},
        # volume up more than 25% while the price fell more than 5% over 3 months: worse before 2011, better after (it flipped)
        "diverge": {"train": {"next3m": 2.15, "all": 3.91}, "test": {"next3m": 5.61, "all": 4.04}},
        # S&P 500 (SPY volume): next 3 months after volume up more than 25%, vs any month
        "spx": {"train": {"vol_up": 1.78, "all": 1.88}, "test": {"vol_up": 4.51, "all": 3.15}},
    },
    "spryoy": {
        "verdict": "risk",
        "what": "price spread change on a year: the last 21 days' average daily range (high minus low, % of the prior close) against the same 21 days a year earlier",
        "markets": {"train": 67, "test": 83},
        # rule picked on 1996-2010 among +0/+25/+50% by the share of markets with a better Sharpe: half a position while the spread is up 50%+ on a year
        "th": 50,
        "drawdown_better_pct": {"train": 93, "test": 83},
        "sharpe_better_pct": {"train": 73, "test": 42},
        "median_mdd_cut": {"train": 5.9, "test": 4.0},
        "spx": {"train": {"rule": {"cagr": 4.5, "sharpe": 0.35, "mdd": -45.0}, "hold": {"cagr": 4.9, "sharpe": 0.33, "mdd": -56.8}},
                "test": {"rule": {"cagr": 9.5, "sharpe": 0.74, "mdd": -23.5}, "hold": {"cagr": 11.3, "sharpe": 0.71, "mdd": -33.9}}},
        # month ends, all markets: a fall of more than 10% within 3 months, spread up 50%+ vs the other months
        "dip10": {"train": [54, 32], "test": [32, 30]},
        # next 3 months' return, spread up 50%+ vs the other months (it flipped after 2010: wide spreads were followed by rebounds)
        "next3m": {"train": [1.90, 4.29], "test": [6.72, 3.54]},
        # next 3 months' average spread as a multiple of today's: spikes fade
        "spread_next": {"train": [0.94, 1.06], "test": [0.85, 1.11]},
    },
    "pain": {
        "verdict": "none",
        "what": "drawdown from the high, Ulcer index (root mean square drawdown over a year), and the Martin, Sortino and Calmar ratios over 3 years",
        "markets": 74,
        # rank correlation of each year-end reading with the next year's worst drop, across markets
        "predict_drawdown": {"train": {"ulcer": 0.45, "volatility": 0.67}, "test": {"ulcer": 0.57, "volatility": 0.72}},
        # next year's return of the top and bottom third by the 3-year ratio
        "rank_next_year": {"train": {"martin": [15.3, 26.4], "sortino": [16.4, 26.4], "calmar": [16.5, 26.4]},
                           "test": {"martin": [15.3, 13.8], "sortino": [15.4, 13.7], "calmar": [15.1, 13.7]}},
        # holding half below a 20% drawdown and a quarter below 35% (the best of four step-downs on 1996-2010), against holding
        "stepdown": {"train": {"sharpe_better_pct": 31, "median_mdd_cut": 17.5}, "test": {"sharpe_better_pct": 18, "median_mdd_cut": 6.7}},
    },
    "fragility": {
        "verdict": "none",
        "what": "absorption ratio (share of the risk of 41 large US stocks in their top fifth of eigenvectors, shift of 15 days against a year) and financial turbulence (how unusual 13 markets' moves are)",
        # half the S&P 500 when the absorption shift is 1 or more
        "absorb": {"train": {"hold": {"cagr": 4.9, "sharpe": 0.33, "mdd": -56.8}, "rule": {"cagr": 6.6, "sharpe": 0.50, "mdd": -35.4}},
                   "test": {"hold": {"cagr": 11.7, "sharpe": 0.73, "mdd": -33.9}, "rule": {"cagr": 9.4, "sharpe": 0.68, "mdd": -27.0}},
                   "dip5": {"train": {"signal": 20.8, "all": 12.0}, "test": {"signal": 7.5, "all": 7.6}}},
        # half the S&P 500 when turbulence (10-day average) is in its top 20% so far
        "turb": {"train": {"hold": {"cagr": 4.5, "sharpe": 0.31, "mdd": -53.0}, "rule": {"cagr": 4.8, "sharpe": 0.37, "mdd": -49.6}},
                 "test": {"hold": {"cagr": 11.3, "sharpe": 0.71, "mdd": -33.9}, "rule": {"cagr": 8.0, "sharpe": 0.62, "mdd": -26.4}},
                 "dip5_top10": {"train": {"signal": 16.0, "all": 12.5}, "test": {"signal": 4.8, "all": 7.7}},
                 # next month's volatility explained (R squared, logs) by last month's volatility alone and with turbulence added
                 "r2_vol": {"train": [0.541, 0.554], "test": [0.282, 0.287]}},
    },
    "left_out": {
        "kelly": "half-Kelly sizing (expected return shrunk halfway to 5% a year over GARCH variance, capped at 1x): return per unit of risk below volatility targeting on 67% of markets after 2010 (91% when allowed up to 2x), so it adds nothing to the vol target size already on the Quant line",
    },
}

TOOLS_MORE = ["vrp", "corr", "cusum", "credit", "pain", "fragility", "momyoy", "volyoy", "spryoy"]


# Third batch (2026-12-19 12:57 UTC, Khalid: "Add more proven hedge funds and institutional investors tools that my system dont
# have. Start with the most popular ones"): six market timing tools, qt_timing.py. S&P 500 = SPY with dividends, cash earns
# the 3-month bill. Calendar, SKEW and risk appetite: rules from 1996-2010, checked on 2011-2026. VIX term structure: the
# 3-month VIX starts in December 2007, so 2008-2015 / 2016-2026. Net liquidity: the Fed's weekly H.4.1 starts in December
# 2002, so 2003-2012 / 2013-2026 (weekly, the week after each release). Valuation: forecasts made at each month end from
# outcomes known then (out-of-sample R squared against the running average; "test" = forecasts made 2011-2016, the last
# whose 10 years are known). Study scripts in the task notes; jh-chart-quant.js carries the same dict.
RECORD_TIMING = {"calendar":{"verdict":"none","what":"turn of the month (last trading day + first 3), pre-holiday days, scheduled FOMC announcement days and the day before, Halloween (November-April vs May-October) and the Santa Claus rally window, on the S&P 500 (SPY, dividends in)","tom":{"train":{"in_bp":9.8,"out_bp":2.0,"t":1.45,"days":720},"test":{"in_bp":6.2,"out_bp":5.5,"t":0.17,"days":767}},"pre":{"train":{"in_bp":11.7,"out_bp":3.2,"t":0.83,"days":132},"test":{"in_bp":11.0,"out_bp":5.4,"t":0.84,"days":149}},"fomc":{"train":{"in_bp":36.5,"out_bp":2.4,"t":3.06,"days":120},"test":{"in_bp":11.4,"out_bp":5.5,"t":0.58,"days":127}},"feve":{"train":{"in_bp":25.0,"out_bp":2.8,"t":1.53,"days":120},"test":{"in_bp":4.7,"out_bp":5.7,"t":-0.11,"days":127}},"hall":{"train":{"in_bp":5.7,"out_bp":1.2,"t":1.04,"days":1857},"test":{"in_bp":6.4,"out_bp":5.0,"t":0.41,"days":1966}},"santa":{"train":{"in_bp":19.5,"out_bp":3.0,"t":1.48,"days":105},"test":{"in_bp":5.4,"out_bp":5.7,"t":-0.03,"days":107}},"combined":{"train":{"hold":{"cagr":6.7,"sharpe":0.26,"mdd":-55.2},"rule":{"cagr":10.4,"sharpe":0.73,"mdd":-21.8},"invested":24},"test":{"hold":{"cagr":13.6,"sharpe":0.74,"mdd":-33.7},"rule":{"cagr":5.8,"sharpe":0.54,"mdd":-13.1},"invested":24}}},"vts":{"verdict":"risk","what":"VIX over the 3-month VIX (VXV); above 1 = backwardation (short-dated fear above 3-month fear)","threshold":1.0,"periods":{"train":"2008-2015","test":"2016-2026"},"spx":{"train":{"hold":{"cagr":6.5,"sharpe":0.38,"mdd":-52.3},"rule":{"cagr":7.6,"sharpe":0.56,"mdd":-31.4},"invested":86},"test":{"hold":{"cagr":14.2,"sharpe":0.7,"mdd":-33.7},"rule":{"cagr":11.9,"sharpe":0.72,"mdd":-29.0},"invested":92}},"next_3m":{"train":{"backwardation":0.88,"contango":2.3,"backwardation_days":277},"test":{"backwardation":9.23,"contango":3.4,"backwardation_days":201}},"backwardation_pct":{"train":13.7,"test":7.7}},"skew":{"verdict":"none","what":"Cboe SKEW index: how much S&P 500 options price a fall of 2 or more standard deviations, as a percentile of its own history since 1990","next_3m":{"train":{"low":1.01,"high":2.96,"all":2.03,"dip5_high":17.8,"dip5_low":26.1,"dip5_all":22.4},"test":{"low":4.94,"high":1.7,"all":3.48,"dip5_high":11.9,"dip5_low":19.5,"dip5_all":14.7}},"spx":{"train":{"hold":{"cagr":6.7,"sharpe":0.27,"mdd":-55.2},"rule":{"cagr":8.2,"sharpe":0.34,"mdd":-46.0},"invested":85},"test":{"hold":{"cagr":13.6,"sharpe":0.74,"mdd":-33.7},"rule":{"cagr":11.5,"sharpe":0.79,"mdd":-20.7},"invested":63}}},"rai":{"verdict":"none","what":"risk appetite index: average of seven 3-year z-scores of 63-day moves (stocks vs Treasuries, small vs large caps, copper vs gold, Australian dollar vs yen, cyclicals vs defensives, falling Baa spread, low VIX)","next_3m":{"train":{"low":2.86,"high":2.41,"all":2.02,"dip5_high":19.2,"dip5_low":34.0,"dip5_all":22.5},"test":{"low":5.9,"high":3.45,"all":3.48,"dip5_high":4.6,"dip5_low":23.2,"dip5_all":14.7}},"spx":{"train":{"hold":{"cagr":6.7,"sharpe":0.26,"mdd":-55.2},"rule":{"cagr":4.3,"sharpe":0.15,"mdd":-41.2},"invested":76},"test":{"hold":{"cagr":13.6,"sharpe":0.74,"mdd":-33.7},"rule":{"cagr":10.2,"sharpe":0.75,"mdd":-26.9},"invested":78}},"risk_on_only":{"train":{"hold":{"cagr":6.7,"sharpe":0.26,"mdd":-55.2},"rule":{"cagr":1.2,"sharpe":-0.1,"mdd":-38.1},"invested":51},"test":{"hold":{"cagr":13.6,"sharpe":0.74,"mdd":-33.7},"rule":{"cagr":6.3,"sharpe":0.54,"mdd":-33.3},"invested":56}}},"val":{"verdict":"none","what":"Shiller CAPE and the excess CAPE yield (1/CAPE minus the 10-year real yield), and the 10-year real return an expanding regression on the excess CAPE yield forecast at each month end","r2":{"ecy":{"10y":{"train":0.52,"test":-0.2,"test_months":72},"1y":{"train":0.04,"test":-0.06}},"cape":{"10y":{"train":0.32,"test":-2.32},"1y":{"train":-0.05,"test":-0.55}}},"miss_pts":{"train":2.8,"test":4.7},"actual_minus_forecast":{"train":-0.1,"test":4.7},"samples":[["1996-01",4.1,6.6],["1998-01",3.5,2.5],["2000-01",2.1,-3.0],["2002-01",3.9,0.8],["2004-01",4.7,4.5],["2006-01",4.8,4.4],["2008-01",5.6,7.8],["2010-01",5.8,11.6],["2012-01",6.7,13.1],["2014-01",5.6,9.2],["2016-01",5.8,12.0]]},"liq":{"verdict":"edge","what":"Fed net liquidity: Fed balance sheet minus the Treasury General Account minus overnight reverse repos, and its 4-week change (hold the S&P 500 the week after it rose)","weeks":4,"periods":{"train":"2003-2012","test":"2013-2026"},"spx":{"train":{"hold":{"cagr":7.0,"sharpe":0.37,"mdd":-54.6},"rule":{"cagr":6.9,"sharpe":0.4,"mdd":-43.9},"invested":62,"next_week":{"rising":0.22,"falling":0.07,"t":0.7}},"test":{"hold":{"cagr":14.0,"sharpe":0.79,"mdd":-31.8},"rule":{"cagr":12.4,"sharpe":0.85,"mdd":-31.8},"invested":56,"next_week":{"rising":0.4,"falling":0.13,"t":1.65}}},"other_windows":{"13":{"train_sharpe":0.26,"test_sharpe":0.81},"26":{"train_sharpe":0.32,"test_sharpe":0.9}}}}
RECORD_TIMING["left_out"] = {
    "put_call": "equity put/call ratio: Cboe's free files and FRED's copies stopped (the system's sentiment composite notes the same), so no history to test",
    "revisions": "analyst estimate revisions and earnings surprise breadth: no free point-in-time history before 2014 (the picking models already use earnings drift)",
    "short_interest": "short interest: no free history to test",
    "commodity_curve": "commodity roll yield: needs futures curves, which have no free history",
}

TOOLS_TIMING = ["calendar", "vts", "skew", "rai", "val", "liq"]
