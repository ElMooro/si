/* GO command layer (Khalid 2026-12-16: "change the Bloomberg Go name to just GO") — short commands onto JustHodl harvests + GP. */
(function () {
  if (window.__jhBbGo) return;
  window.__jhBbGo = true;

  var YELLOW = ["US", "EQUITY", "INDEX", "COMDTY", "CURNCY", "GOVT", "CORP", "CMDTY", "<GO>", "GO"];
  var MAG7 = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA"];
  var CATALOG = [
    { id: "DES", n: "Security description", g: "Equity", tab: "over" },
    { id: "FA", n: "Financial analysis", g: "Equity", tab: "fin" },
    { id: "GP", n: "Price graph (default studies)", g: "Chart" },
    { id: "GPC", n: "Candle chart", g: "Chart", kind: "candles" },
    { id: "GPO", n: "Bar chart (OHLC)", g: "Chart", kind: "bars" },
    { id: "GPL", n: "Line chart", g: "Chart", kind: "line" },
    { id: "GIP", n: "Intraday graph + RTH shade", g: "Chart", tf: "5m" },
    { id: "HP", n: "Historical prices", g: "Chart" },
    { id: "RV", n: "Relative value / vs S&P 500", g: "Equity" },
    { id: "EE", n: "Earnings & estimates", g: "Equity", tab: "est" },
    { id: "ANR", n: "Analyst ratings", g: "Equity", href: "/analyst-actions.html" },
    { id: "CN", n: "Company news", g: "Equity", tab: "news" },
    { id: "DVD", n: "Dividend history", g: "Equity", tab: "div" },
    { id: "HDS", n: "Holders / 13F", g: "Equity", tab: "inst" },
    { id: "OWN", n: "Ownership (13F book)", g: "Equity", ws: "13f" },
    { id: "13F", n: "13F institutional book", g: "Equity", ws: "13f" },
    { id: "13D", n: "Activist 13D / 13G filings", g: "Equity", href: "/institutional-money.html?tab=stakes" },
    { id: "SPLC", n: "Supply chain", g: "Equity", ws: "splc" },
    { id: "CF", n: "Company filings", g: "Equity", ws: "cf" },
    { id: "MA", n: "M&A / merger arb", g: "Equity", ws: "ma" },
    { id: "CACS", n: "Corporate actions on chart", g: "Equity" },
    { id: "ERN", n: "Earnings desk", g: "Equity", ws: "earn" },
    { id: "PEAD", n: "Post-earnings drift", g: "Equity", ws: "pead" },
    { id: "SPIN", n: "Spin-offs", g: "Equity", ws: "spin" },
    { id: "OMON", n: "Options monitor", g: "Equity", tab: "opt" },
    { id: "OVME", n: "Options valuation", g: "Equity", ws: "opt" },
    { id: "IVOL", n: "Implied vol / options", g: "Equity", ws: "opt" },
    { id: "QR", n: "Quote recap / tape", g: "Equity" },
    { id: "BQ", n: "Quote panel (DES)", g: "Equity", tab: "over" },
    { id: "ALLQ", n: "All quotes / tape", g: "Equity" },
    { id: "TSM", n: "Trade summary / tape", g: "Equity" },
    { id: "EVT", n: "Events on chart", g: "Chart", ind: "earn" },
    { id: "GPEX", n: "GP with events + news + DVD", g: "Chart" },
    { id: "GPV", n: "GP with volume", g: "Chart" },
    { id: "GPF", n: "Fundamentals overlay (FA)", g: "Chart", tab: "val" },
    { id: "TRA", n: "Total return (indexed 100)", g: "Chart", osc: "tra" },
    { id: "BETA", n: "Beta vs S&P 500", g: "Chart", osc: "beta" },
    { id: "RRG", n: "Relative rotation graph · this symbol and its compares, S&P sectors, asset classes, world markets or style factors against a benchmark, weekly tails", g: "Chart", pv: "rrg" },
    { id: "SEAG", n: "Seasonal years · every year's path, the 5 to 30-year average and this year", g: "Chart", pv: "seag" },
    { id: "HRA", n: "Regression · beta, adjusted beta, alpha, R squared against any benchmark, weekly or daily", g: "Chart", pv: "hra" },
    { id: "RANK", n: "Strategy ranking · 18 popular and breadth rules on this symbol ranked by gain for the risk, S&P 500 on top, checked in both halves (like Bloomberg BTST)", g: "Chart", pv: "rank" },
    { id: "STDY", n: "Scoring model · tick the studies you trust, each votes every day, test the score on this symbol's history with a luck check (like Bloomberg STDY / TSIG)", g: "Chart", pv: "model" },
    { id: "TPO", n: "Market Profile (TPO) · time at price, point of control, value area, initial balance", g: "Studies", ind: "tpo" },
    { id: "SVP", n: "Session volume profile · volume at price per session, point of control, value area", g: "Studies", ind: "svp" },
    { id: "CORR", n: "Correlation", g: "Market", ws: "corr" },
    { id: "CMP", n: "Compare (add overlay)", g: "Chart" },
    { id: "CGRAPH", n: "Compare graphs · two, three or more on one chart, stacked or side by side: prices, company numbers, economies, on the same dates", g: "Chart", href: "/compare-graphs.html" },
    { id: "NOWTHEN", n: "Compare graphs · now against then: the S&P 500 lined up at the starts of its bull markets", g: "Chart", href: "/compare-graphs.html#r-bulls" },
    { id: "YCCOMP", n: "Compare yield curves · any countries, each on its own date, with the table", g: "Chart", href: "/compare-graphs.html#r-curves" },
    { id: "MMAP", n: "Macro maps · the world by inflation, interest rates, growth, unemployment, yields or debt, with a slider through time", g: "Global macro", href: "/macro-maps.html" },
    { id: "MMRATE", n: "Macro maps · central bank interest rates around the world since the 1940s", g: "Global macro", href: "/macro-maps.html#rate" },
    { id: "CALW", n: "Calendar · economic releases of every country, a week at a time", g: "Global macro", href: "/market-calendar.html" },
    { id: "CALE", n: "Calendar · earnings a week at a time, S&P 500 or your watchlists", g: "Equity", href: "/market-calendar.html#earnings" },
    { id: "CALD", n: "Calendar · dividends a week at a time", g: "Equity", href: "/market-calendar.html#dividends" },
    { id: "CALI", n: "Calendar · new listings and splits a week at a time", g: "Equity", href: "/market-calendar.html#listings" },
    { id: "ETFSCR", n: "Fund screener · every US fund by kind, return, risk, flows, yield and cost, with ready-made screens", g: "Ideas & discovery", href: "/fund-screener.html" },
    { id: "ETFINC", n: "Fund screener · income: regular payers that also made money", g: "Ideas & discovery", href: "/fund-screener.html#income" },
    { id: "INDSCR", n: "Indicator screener · any indicator with your own settings over 2,000 stocks and funds, daily or weekly", g: "Ideas & discovery", href: "/indicator-screener.html" },
    { id: "GOLDX", n: "Indicator screener · golden crosses now", g: "Ideas & discovery", href: "/indicator-screener.html#golden" },
    { id: "NFLOW", n: "News flow · headlines for the stock on your chart, a watchlist, or the market", g: "Market", href: "/news-flow.html" },
    { id: "NWATCH", n: "News flow · one of your watchlists", g: "Market", href: "/news-flow.html#watchlist" },
    { id: "MAGS", n: "Magnificent 7 vs this name", g: "Chart" },
    { id: "GF", n: "Fundamentals / valuation", g: "Equity", tab: "val" },
    { id: "GE", n: "Estimates graph", g: "Equity", tab: "est" },
    { id: "INS", n: "Insider clusters", g: "Equity", href: "/institutional-money.html?tab=insiders" },
    { id: "SHORT", n: "Short interest", g: "Equity", tab: "short" },
    { id: "SIQ", n: "Short interest quote", g: "Equity", tab: "short" },
    { id: "HOLD", n: "Holders", g: "Equity", tab: "hold" },
    { id: "MEMB", n: "Index members (S&P)", g: "Market", ws: "memb" },
    { id: "FL", n: "Fund flows · money in and out of every ETF, by day, week, month and quarter", g: "Market", href: "/institutional-money.html?tab=flows" },
    { id: "ETF", n: "ETF desk / holdings", g: "Market", ws: "etf" },
    { id: "PORT", n: "Portfolio · your holdings and weights, 1-month, 3-month and 1-year ranges, risk against reward, suggested weights and hedges", g: "Market", href: "/portfolio-engine.html" },
    { id: "JOUR", n: "Trading journal · my own trades: results beside the same dollars in the S&P 500, calendar, habits, risk and score", g: "Market", href: "/trade-journal.html" },
    { id: "JADD", n: "Trading journal · add a trade", g: "Market", href: "/trade-journal.html#add" },
    { id: "JFILE", n: "Trading journal · load the file my broker lets me download", g: "Market", href: "/trade-journal.html#file" },
    { id: "JCAL", n: "Trading journal · calendar of my results by day, month and year", g: "Market", href: "/trade-journal.html#s-cal" },
    { id: "JSPX", n: "Trading journal · every trade against the S&P 500 over the same days", g: "Market", href: "/trade-journal.html#s-spx" },
    { id: "JHAB", n: "Trading journal · my habits: what makes and what costs me money", g: "Market", href: "/trade-journal.html#s-habits" },
    { id: "JDEC", n: "Decision journal · calls I locked in before the outcome, graded later", g: "Market", href: "/journal.html" },
    { id: "PORTL", n: "Portfolio live book · the older positions page", g: "Market", ws: "port" },
    { id: "POPT", n: "Portfolio optimizer · efficient frontier, risk share, VaR, stress since 1996", g: "Market", href: "/portfolio-lab.html" },
    { id: "BTST", n: "Strategy backtest · test a rule on any symbol since 1996 against buy and hold and the S&P 500", g: "Market", href: "/strategy-backtest.html" },
    { id: "PSTR", n: "Portfolio stress replay · every S&P 500 slump since 1996", g: "Market", href: "/portfolio-lab.html#s-stress" },
    { id: "PORTS", n: "Portfolio scenarios · recession, black swan, financial crisis, boom, Fed liquidity and Fed tightening on your mix", g: "Market", href: "/portfolio-engine.html#s-scen" },
    { id: "PORTW", n: "Suggested portfolio weights for today · cautious, balanced or aggressive, eight ways side by side", g: "Market", href: "/portfolio-engine.html#s-sug" },
    { id: "PORTT", n: "Portfolio tested record since 1998 · growth, change on a year, forecasts graded", g: "Market", href: "/portfolio-engine.html#s-test" },
    { id: "RISK", n: "Portfolio risk engine · value at risk, expected shortfall, crisis replays, risk by holding", g: "Market", href: "/risk-engine.html" },
    { id: "VAR", n: "Value at risk · one-day and ten-day VaR and expected shortfall six ways, back tested", g: "Market", href: "/risk-engine.html#s-var" },
    { id: "CRSH", n: "Crisis replays · your holdings through 2008, 2020, 2022 and 14 more since 1997", g: "Market", href: "/risk-engine.html#s-crisis" },
    { id: "PBLD", n: "Portfolio builder · Black-Litterman, risk parity, risk budgets, index hedge, tested since 1996", g: "Market", href: "/portfolio-builder.html" },
    { id: "PBLT", n: "Portfolio methods tested since 1996 against the S&P 500 and 60/40 · return, worst fall, Sharpe", g: "Market", href: "/portfolio-builder.html#s-test" },
    { id: "PHDG", n: "Index hedge sizer · inverse S&P 500 fund to bring a portfolio's beta down", g: "Market", href: "/portfolio-builder.html#s-hedge" },
    { id: "REBL", n: "Rebalancing bands and what made or lost money each year", g: "Market", href: "/portfolio-builder.html#s-rebal" },
    { id: "RGM", n: "Regime board · rates, inflation, liquidity, risk, carry and growth; best assets, sectors, ETFs and S&P 500 stocks for today, with hold time, tested since 2001", g: "Market", href: "/regime-board.html" },
    { id: "RGMT", n: "Regime board test · how the top picks did month by month since 2001", g: "Market", href: "/regime-board.html#s-test" },
    { id: "QUANT", n: "Quant tools · 12-1 momentum, vol targeting, GARCH, market regime, Hurst, carry, Kalman trend, CVaR, tested since 1996", g: "Market", href: "/quant-tools.html" },
    { id: "QREG", n: "Market regime (hidden Markov model) · calm, stressed, crisis since 1996 and how every market does in each", g: "Market", href: "/quant-tools.html#s-regime" },
    { id: "QSCR", n: "Quant tools tested scorecard · what worked 1996-2010 and 2011-2026", g: "Market", href: "/quant-tools.html#s-score" },
    { id: "QRISK", n: "Quant risk board · drawdown, Ulcer, Martin, Sortino, Calmar, correlation and crash link with the S&P 500, CUSUM breaks", g: "Market", href: "/quant-tools.html#s-rboard" },
    { id: "QVRP", n: "Market risk gauges since 1996 · volatility risk premium (VIX vs GARCH), credit spread trend, fragility", g: "Market", href: "/quant-tools.html#s-gauges" },
    { id: "QTIME", n: "Timing tools tested since 1996 · Fed net liquidity, VIX term structure, risk appetite, CAPE, SKEW, calendar effects", g: "Market", href: "/quant-tools.html#s-timing" },
    { id: "QTGAU", n: "Timing gauges since 1996 · net liquidity, VIX over 3-month VIX, risk appetite, SKEW, CAPE and its 10-year forecast", g: "Market", href: "/quant-tools.html#s-timing-hist" },
    { id: "RISKR", n: "Risk versus reward meter · reward to risk, odds of target before stop, expected value, Sharpe, Sortino, Calmar, capture vs S&P 500", g: "Market", symHash: true, href: "/risk-reward.html" },
    { id: "RRPK", n: "Picks with stop and target · reward to risk, Monte Carlo odds, tested since 1996", g: "Market", href: "/risk-reward.html#s-picks" },
    { id: "RRBD", n: "Best return for the risk · every market, fund, stock and coin, S&P 500 first", g: "Market", href: "/risk-reward.html#s-board" },
    { id: "RRMC", n: "Monte Carlo ranges and plan tests for one symbol · your own target and stop", g: "Market", symHash: true, href: "/risk-reward.html#s-one" },
    { id: "RROP", n: "Options payoff map · calls, puts, spreads, collars with odds from 30 years of history", g: "Market", symHash: true, href: "/risk-reward.html#s-opt" },
    { id: "SELL", n: "When to sell · Sell / Watch / Hold today on every S&P 500 stock, fund, bond, commodity, currency and coin", g: "Market", href: "/sell.html" },
    { id: "EXIT", n: "Sell rules tested since 1996 · stops, trend breaks, momentum, take profit, time stop vs holding", g: "Market", href: "/sell.html#s-board" },
    { id: "TOP", n: "Top news · today's headlines, busiest names", g: "Market", href: "/news-tape.html" },
    { id: "N", n: "News tape", g: "Market", href: "/news-tape.html" },
    { id: "NL", n: "News line", g: "Market", href: "/news-tape.html" },
    { id: "MOST", n: "Most active / movers", g: "Market", href: "/movers.html" },
    { id: "WEI", n: "World equity indices", g: "Market", href: "/world-indices.html" },
    { id: "TRAY", n: "Cross-asset returns · every asset class 1 day to 10 years", g: "Market", href: "/asset-returns.html" },
    { id: "MRR", n: "Market returns by year since 1996 (asset classes ranked)", g: "Market", href: "/asset-returns.html#s-quilt" },
    { id: "MOV", n: "Index movers · members' points of the S&P 500, Dow, Russell 2000", g: "Market", href: "/index-movers.html" },
    { id: "IMAP", n: "Index moves by sector, in points", g: "Market", href: "/index-movers.html#s-bars" },
    { id: "SCAT", n: "Market scatter · every stock on any two measures, S&P 500 and sector medians", g: "Equity", href: "/market-scatter.html" },
    { id: "DRAW", n: "Drawdowns · every asset below its high, worst since 1996", g: "Market", href: "/drawdowns.html" },
    { id: "DECL", n: "S&P 500 declines of 10% or more since 1996 and recoveries", g: "Market", href: "/drawdowns.html#s-declines" },
    { id: "RRSK", n: "Risk against return · every asset class, 1 to 10 years", g: "Market", href: "/drawdowns.html#s-risk" },
    { id: "GLCO", n: "Commodity monitor · energy, metals, grains, softs, livestock futures", g: "Macro", href: "/commodity-monitor.html" },
    { id: "CSEA", n: "Commodity seasonality · each month's usual move since 1996", g: "Macro", href: "/commodity-monitor.html#s-season" },
    { id: "CCRV", n: "Futures curves · 24 commodities by delivery month, backwardation vs contango, roll yield", g: "Macro", href: "/futures-curves.html" },
    { id: "CTM", n: "Futures curve history · energy contract 1 vs 2 since 1983, tested rule", g: "Macro", href: "/futures-curves.html#s-hist" },
    { id: "ECFC", n: "Economic forecasts · IMF outlook for every economy, Fed projections", g: "Macro", href: "/econ-forecasts.html" },
    { id: "FEDP", n: "Fed projections · median path at every meeting since 2015", g: "Macro", href: "/econ-forecasts.html#s-fed" },
    { id: "CENB", n: "Central bank monitor · every policy rate, last move, real rate", g: "Macro", href: "/central-banks.html" },
    { id: "CBMV", n: "Central bank moves · who is hiking and cutting since 1996", g: "Macro", href: "/central-banks.html#s-cycle" },
    { id: "TAYL", n: "Fed policy rule · the Fed's rate against the Taylor rule, the balanced approach and a slow-moving rule from core inflation and the output gap, every month since 1990, tested (FRED)", g: "Macro", href: "/central-banks.html#s-rule" },
    { id: "RECP", n: "US recession odds · the New York Fed's yield-curve model, the Sahm rule and a model on both re-fitted on what was known then, every month since 1960, scored on every recession (FRED)", g: "Macro", href: "/recession-odds.html" },
    { id: "EVTS", n: "Corporate events calendar · dividends, splits, IPOs, earnings", g: "Equity", href: "/corp-calendar.html" },
    { id: "WCRS", n: "Currency strength ranking", g: "Macro", href: "/fx-matrix.html" },
    { id: "FXC", n: "Currency cross rates and moves", g: "Macro", href: "/fx-matrix.html#s-matrix" },
    { id: "WFX", n: "World currencies against the dollar", g: "Macro", href: "/fx-matrix.html#s-every" },
    { id: "EQS", n: "Equity screener", g: "Market" },
    { id: "WATC", n: "Watchlist", g: "Market" },
    { id: "ALRT", n: "Alerts", g: "Market", ws: "alert" },
    { id: "ECO", n: "Economic calendar", g: "Macro", ws: "eco" },
    { id: "OUTL", n: "Return outlook · S&P 500 over 1 month, 6 months, 1 year", g: "Macro", href: "/return-outlook.html" },
    { id: "YCRV", n: "Yield curve", g: "Macro", href: "/yield-curve.html" },
    { id: "WIRP", n: "Rate-move probabilities", g: "Macro", href: "/implied-prob.html" },
    { id: "FOMC", n: "FOMC monitor", g: "Macro", href: "/fomc.html" },
    { id: "BTMM", n: "Bonds / money markets", g: "Macro", ws: "bonds" },
    { id: "ECST", n: "Economic statistics", g: "Macro", ws: "macro" },
    { id: "COT", n: "CFTC positioning", g: "Macro", ws: "cot" },
    { id: "VIX", n: "VIX curve", g: "Macro", ws: "vix" },
    { id: "CRPR", n: "Credit desk · company bond spreads, CDS, stress", g: "Macro", href: "/credit-before-equity.html" },
    { id: "YAS", n: "Yields & spreads", g: "Macro", href: "/yield-curve.html" },
    { id: "DARK", n: "Dark pool / ATS", g: "Market", href: "/institutional-money.html?tab=dark" },
    { id: "ATS", n: "ATS / institutional volume", g: "Equity", tab: "ivol" },
    { id: "HIVOL", n: "Historical volatility", g: "Studies", osc: "hv" },
    { id: "RSI", n: "RSI 14 study", g: "Studies", osc: "rsi" },
    { id: "MACD", n: "MACD study", g: "Studies", osc: "macd" },
    { id: "STOCH", n: "Stochastic", g: "Studies", osc: "stoch" },
    { id: "ADX", n: "DMI / ADX", g: "Studies", osc: "adx" },
    { id: "ATR", n: "ATR 14", g: "Studies", osc: "atr" },
    { id: "BOLL", n: "Bollinger bands", g: "Studies", ind: "bb" },
    { id: "ICHI", n: "Ichimoku cloud", g: "Studies", ind: "ich" },
    { id: "VWAP", n: "VWAP", g: "Studies", ind: "vwap" },
    { id: "SAR", n: "Parabolic SAR", g: "Studies", ind: "sar" },
    { id: "PIV", n: "Classic pivots", g: "Studies", ind: "piv" },
    { id: "FIB", n: "Auto Fibonacci", g: "Studies", ind: "fibauto" },
    { id: "GAP", n: "Unfilled gaps", g: "Studies", ind: "gaps" },
    { id: "HILO", n: "52-week high / low", g: "Studies", ind: "hilo52" },
    { id: "EMA", n: "EMA 21/50/200 pack", g: "Studies" },
    { id: "SMA", n: "SMA 20/50/200 pack", g: "Studies" },
    { id: "NEWS", n: "News markers", g: "Studies", ind: "news" },
    { id: "INSC", n: "Insider clusters on chart", g: "Studies", ind: "ins" },
    { id: "BUYB", n: "Buyback markers on chart", g: "Studies", ind: "buyb" },
    { id: "GSEAS", n: "Seasonality", g: "Studies", osc: "gseas" },
    { id: "AVG", n: "Historical average ±σ", g: "Studies", ind: "avgdev" },
    { id: "VOL", n: "Volume pane", g: "Studies" },
    { id: "SESS", n: "RTH session shading", g: "Studies", ind: "sess" },
    { id: "FVG", n: "Fair value gaps", g: "Studies", ind: "fvg" },
    { id: "EQH", n: "Equal highs / lows", g: "Studies", ind: "eqh" },
    { id: "OR", n: "Opening range 15/30", g: "Studies", ind: "or15" },
    { id: "IB", n: "Initial balance", g: "Studies", ind: "ib" },
    { id: "ONH", n: "Overnight high / low", g: "Studies", ind: "onhl" },
    { id: "ADR", n: "ADR 20 expected range", g: "Studies", ind: "adr" },
    { id: "LRCH", n: "LinReg channel 2σ", g: "Studies", ind: "lrch" },
    { id: "XRNG", n: "Expected range · volatility cone ±1σ / ±2σ ahead", g: "Studies", ind: "xrng" },
    { id: "ANRT", n: "Analyst price target on the chart", g: "Studies", ind: "anrt" },
    { id: "EAVWAP", n: "AVWAP from last earnings", g: "Studies", ind: "eavwap" },
    { id: "GSESS", n: "Asia / London / NY sessions", g: "Studies", ind: "gsess" },
    { id: "SEP", n: "Session separators", g: "Studies", ind: "sep" },
    { id: "RATIO", n: "Price ratio vs SPY", g: "Studies", osc: "ratio" },
    { id: "VSSPX", n: "vs S&P 500 (full-history RS)", g: "Studies", osc: "vsspx" },
    { id: "RSPX", n: "Relative strength vs SPX", g: "Studies", osc: "vsspx" },
    { id: "REL", n: "Relative vs S&P 500", g: "Studies", osc: "vsspx" },
    { id: "GPDESK", n: "Desk template (SMA/ADR/FVG/events)", g: "Chart" },
    { id: "LIN", n: "Linear scale", g: "Chart", scale: 0 },
    { id: "LOG", n: "Log scale", g: "Chart", scale: 1 },
    { id: "PCT", n: "Percent scale", g: "Chart", scale: 2 },
    { id: "IDX", n: "Index 100 scale", g: "Chart", scale: 3 },
    { id: "MULT", n: "Multi-pane layout", g: "Chart" },
    /* Khalid's own engines by command (2026-12-15: "add all my popular and useful and important engines such as repo,
       heatmaps, Leaders etc to bloomberg go"). Every one opens its page: on bb-go.html, in the chart overlay, in the app. */
    { id: "SPXD", n: "S&P 500 · the index as a stock, its members, breadth and valuation", g: "Leaders & strength", href: "/sp500.html" },
    { id: "LEAD", n: "Leaders vs S&P 500 · the stocks beating the index, largest first", g: "Leaders & strength", href: "/leaders.html" },
    { id: "MLDR", n: "Market leaders · the market's leading stocks", g: "Leaders & strength", href: "/market-leaders.html" },
    { id: "STRG", n: "Strength vs S&P 500 · relative strength of every stock", g: "Leaders & strength", href: "/strong.html" },
    { id: "MOMN", n: "Momentum · sectors and stocks with the most and least momentum", g: "Leaders & strength", href: "/momentum.html" },
    { id: "ATHT", n: "All-time highs · names at or near record highs", g: "Leaders & strength", href: "/ath.html" },
    { id: "GRPS", n: "Sector groups · performance and leadership", g: "Leaders & strength", href: "/groups.html" },
    { id: "SCTR", n: "Sector research · every sector against the S&P 500", g: "Leaders & strength", href: "/sectors.html" },
    { id: "IROT", n: "Industry rotation · where money is rotating", g: "Leaders & strength", href: "/industry-rotation.html" },
    { id: "INDC", n: "Strong vs weak industries · which are about to boom or bust", g: "Leaders & strength", href: "/industry-cycle.html" },
    { id: "STLT", n: "Sector exposure · sector tilt research", g: "Leaders & strength", href: "/sector-tilt.html" },
    { id: "MA2R", n: "200-day average reclaims and retests", g: "Leaders & strength", href: "/ma200-radar.html" },
    { id: "MAXC", n: "Moving-average crosses", g: "Leaders & strength", href: "/ma-crosses.html" },
    { id: "RSLC", n: "Resilience radar · prices refusing to fall on bad news", g: "Leaders & strength", href: "/resilience.html" },
    { id: "CMPD", n: "Compounders · quality growth", g: "Leaders & strength", href: "/compounders.html" },
    { id: "CTUP", n: "Catch-up radar · laggards starting to catch up", g: "Leaders & strength", href: "/catch-up.html" },
    { id: "FCEN", n: "Fundamental census · every S&P 500 company", g: "Leaders & strength", href: "/fundamental-census.html" },
    { id: "FRET", n: "Factor returns", g: "Leaders & strength", href: "/factor-returns.html" },
    { id: "FREG", n: "Factor regime", g: "Leaders & strength", href: "/factor-regime.html" },
    { id: "FMOD", n: "Factor risk model · value, momentum, size, quality, low volatility, beta and sectors; every stock's exposures", g: "Leaders & strength", href: "/factor-model.html" },
    { id: "FCRWD", n: "Factor crowding · how crowded each style is, cheapness, swings, hedge fund tilt", g: "Leaders & strength", href: "/factor-model.html#s-crowd" },
    { id: "STVL", n: "Stock volatility and price spread", g: "Leaders & strength", href: "/stock-volatility.html" },
    { id: "SPMAP", n: "S&P 500 market map · every member by size and move", g: "Heat maps", href: "/market-map.html" },
    { id: "MYHM", n: "My heat map · your own picks (stocks, funds, crypto, any asset), price and 1W to 1Y change, strongest first", g: "Heat maps", href: "/my-heatmap.html" },
    { id: "APMAP", n: "Asset performance heat map · gold, Bitcoin, Ether, S&P 500, top stocks and ETFs, day to year", g: "Heat maps", href: "/asset-performance.html" },
    { id: "CPMAP", n: "Crypto buy/sell heat map · which coins are bought and sold, sized by dollars traded", g: "Heat maps", href: "/crypto-pressure.html#s-map" },
    { id: "HM", n: "Universe heatmap · every stock, fund and market", g: "Heat maps", href: "/universe-heatmap.html" },
    { id: "ILMAP", n: "Industry leaders map · the largest companies of every industry", g: "Heat maps", href: "/industry-leaders-map.html" },
    { id: "MOMAP", n: "Momentum map · most and least momentum", g: "Heat maps", href: "/momentum-map.html" },
    { id: "MFMAP", n: "Money flow map · what is bought and sold the most", g: "Heat maps", href: "/money-flow-map.html" },
    { id: "RTMAP", n: "Retail heat map · stocks, ETFs, crypto and metals retail is buying and selling", g: "Heat maps", href: "/retail-flow.html#s-heat" },
    { id: "CYMAP", n: "Carry trade heat map · every carry pair borrowed in yen, franc, euro and dollar, plus the world map", g: "Heat maps", href: "/carry-trade.html#s-heat" },
    { id: "CTAMAP", n: "CTA heat map · trend fund positions week by week and month by month since 1996", g: "Heat maps", href: "/systematic-flows.html#s-heat" },
    { id: "SOMAHM", n: "Fed holdings heat map · every security the Fed holds outright, by type and maturity, since 1996", g: "Heat maps", href: "/securities-held-outright.html#fh" },
    { id: "BOFAHM", n: "ICE BofA heat map · credit spreads, yields and returns of every index by rating, maturity and region", g: "Heat maps", href: "/ice-bofa-indices.html#fh" },
    { id: "INDHM", n: "Industry heatmap · attractiveness by industry", g: "Heat maps", href: "/heatmap.html" },
    { id: "GMHM", n: "Global macro heatmap · every economy's measures", g: "Heat maps", href: "/global-macro.html" },
    { id: "RMAP", n: "Risk map · what is booming and what is being destroyed", g: "Heat maps", href: "/regime-map.html" },
    { id: "XAHM", n: "Cross-asset heatmap · regime across asset classes", g: "Heat maps", href: "/cross-asset.html" },
    { id: "SGHM", n: "Signal correlation heatmap · which signals overlap", g: "Heat maps", href: "/signal-orthogonality.html" },
    { id: "HFSMAP", n: "Hedge fund sector heat map · where hedge funds put their money each quarter since 2013", g: "Heat maps", href: "/hf-crowding.html#s-sectors" },
    { id: "RTAT", n: "Retail trading · what retail buys, sells and capitulates on (Nasdaq tracker)", g: "Smart money & flows", href: "/retail-flow.html" },
    { id: "RTCAP", n: "Retail capitulation · where retail is capitulating, chasing or buying the dip", g: "Smart money & flows", href: "/retail-flow.html#s-capitulation" },
    { id: "SMFP", n: "Smart money footprints · every stock, fund and market", g: "Smart money & flows", href: "/smart-money-footprints.html" },
    { id: "INST", n: "Institutional money · block trades, dark pools, 13F", g: "Smart money & flows", href: "/institutional-money.html" },
    { id: "HFCR", n: "Hedge fund crowding · stocks most owned by hedge funds at once, ranked by forced-exit risk", g: "Smart money & flows", href: "/hf-crowding.html" },
    { id: "HFSQ", n: "Short squeeze risk · heavy short interest, days to cover, borrow cost", g: "Smart money & flows", href: "/hf-crowding.html#s-short" },
    { id: "IFP", n: "Institutional footprint · positioning in every market", g: "Smart money & flows", href: "/institutional-money.html?tab=positioning" },
    { id: "SMOV", n: "What the big managers share · overlap, stock by stock", g: "Smart money & flows", href: "/institutional-money.html?tab=whales" },
    { id: "WHAL", n: "Whales · what the big names hold, buy and sell", g: "Smart money & flows", href: "/institutional-money.html?tab=whales" },
    { id: "ETFF", n: "ETF inflows and outflows · money in and out of every fund", g: "Smart money & flows", href: "/institutional-money.html?tab=flows" },
    { id: "MMFL", n: "Money market fund inflows and outflows · week, month, quarter and year, S&P 500 beside it", g: "Smart money & flows", href: "/inflows-outflows.html#jh-mmf" },
    { id: "INOUT", n: "Inflows and outflows · across asset classes", g: "Smart money & flows", href: "/inflows-outflows.html" },
    { id: "MFLW", n: "Global money flow desk · where money is flowing in and out", g: "Smart money & flows", href: "/global-flow-desk.html" },
    { id: "FCON", n: "Flow confluence · where flows agree", g: "Smart money & flows", href: "/flow-confluence.html" },
    { id: "ELOOK", n: "ETF holdings look-through", g: "Smart money & flows", href: "/institutional-money.html?tab=look" },
    { id: "HOTM", n: "Hot money · exchange trading evidence", g: "Smart money & flows", href: "/hot-money.html" },
    { id: "CFRD", n: "Capital flow radar", g: "Smart money & flows", href: "/institutional-money.html?tab=flows" },
    { id: "CEVI", n: "Capital evidence research", g: "Smart money & flows", href: "/capital-flow.html" },
    { id: "TICF", n: "TIC capital flows · foreign buying of US securities", g: "Smart money & flows", href: "/capital-inflows.html" },
    { id: "WCFL", n: "World capital flows · portfolio liabilities", g: "Smart money & flows", href: "/global-flows.html" },
    { id: "FSRS", n: "Foreign securities research", g: "Smart money & flows", href: "/foreign-flows.html" },
    { id: "APFR", n: "Asia-Pacific to US flow radar", g: "Smart money & flows", href: "/apac.html" },
    { id: "FTDX", n: "Fails to deliver", g: "Smart money & flows", href: "/fails-to-deliver.html" },
    { id: "BRWC", n: "Borrow cost · what a short costs today", g: "Smart money & flows", href: "/borrow-cost.html" },
    { id: "OFFX", n: "Off-exchange trading · dark pools", g: "Smart money & flows", href: "/institutional-money.html?tab=dark" },
    { id: "COTX", n: "COT extremes · futures positioning at extremes", g: "Smart money & flows", href: "/cot-extremes.html" },
    { id: "SHRF", n: "Share flows · buybacks, dilution and insider money", g: "Smart money & flows", href: "/share-flows-desk.html" },
    { id: "CSTR", n: "Capital structure research", g: "Smart money & flows", href: "/share-flows.html" },
    { id: "BBKS", n: "Buyback research", g: "Smart money & flows", href: "/buybacks.html" },
    { id: "CANB", n: "Capital-return cannibals · companies shrinking their share count", g: "Smart money & flows", href: "/capital-return.html" },
    { id: "INSD", n: "Insider trades", g: "Smart money & flows", href: "/institutional-money.html?tab=insiders" },
    { id: "POLS", n: "Political stocks · Congress trades", g: "Smart money & flows", href: "/political.html" },
    { id: "LOBY", n: "Lobbying · official filings by company and issue", g: "Smart money & flows", href: "/lobbying.html" },
    { id: "SYSFL", n: "Systematic flows · trend funds (CTAs), vol control, risk parity and the flow calendar (estimates)", g: "Smart money & flows", href: "/systematic-flows.html" },
    { id: "CTAPOS", n: "CTA positions · where trend funds are long or short in 30 markets and the prices that flip them", g: "Smart money & flows", href: "/systematic-flows.html#s-cta" },
    { id: "VOLCTL", n: "Vol-control funds · stock exposure and what a volatility jump forces them to sell", g: "Smart money & flows", href: "/systematic-flows.html#s-vc" },
    { id: "RISKPAR", n: "Risk-parity funds · leverage, stock-bond mix and forced selling", g: "Smart money & flows", href: "/systematic-flows.html#s-rp" },
    { id: "FLOWCAL", n: "Flow calendar · buyback blackouts, pension rebalancing, index changes, options expiry with $ sizes", g: "Smart money & flows", href: "/systematic-flows.html#s-cal" },
    { id: "QEND", n: "Quarter-end and month-end · who has to buy or sell stocks, how much, and what held since 1996", g: "Smart money & flows", href: "/flow-dates.html" },
    { id: "OPEX", n: "Options expiry dates · how much ends each date, and the strikes that matter", g: "Smart money & flows", href: "/flow-dates.html#s-opt" },
    { id: "MEND", n: "Month-end pattern · the gap between stocks and Treasuries, and the last five sessions", g: "Smart money & flows", href: "/flow-dates.html#s-pattern" },
    { id: "PENS", n: "Pension plans · stocks they should have traded each quarter, and did", g: "Smart money & flows", href: "/flow-dates.html#s-plans" },
    { id: "JPMC", n: "Quarter-end hedge · the JPMorgan fund's strikes against the S&P 500", g: "Smart money & flows", href: "/flow-dates.html#s-hedge" },
    { id: "WSCL", n: "Selling climax · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=sc" },
    { id: "WBC", n: "Buying climax · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=bc" },
    { id: "WSPR", n: "Effort against result · Wyckoff spread", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=spread" },
    { id: "WSPG", n: "Springs · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=spring" },
    { id: "WACM", n: "Accumulation · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=accum" },
    { id: "WBOT", n: "Bottoms · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=bottom" },
    { id: "WPMP", n: "Pumps · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=pump" },
    { id: "WDST", n: "Distribution · Wyckoff desk", g: "Wyckoff & setups", href: "/wyckoff-desk.html?tab=dist" },
    { id: "CAPT", n: "Capitulation · panic volume at the lows", g: "Wyckoff & setups", href: "/capitulation-desk.html" },
    { id: "BOTD", n: "Bottom desk · climax, rally, test", g: "Wyckoff & setups", href: "/bottom.html" },
    { id: "FORT", n: "Fortress coil · dump-resilient accumulation", g: "Wyckoff & setups", href: "/fortress.html" },
    { id: "KATL", n: "Katlin buy desk · asymmetric bottoms", g: "Wyckoff & setups", href: "/katlin.html" },
    { id: "SNPR", n: "Khalid sniper", g: "Wyckoff & setups", href: "/khalid.html#k-sniper" },
    { id: "KHAL", n: "Khalid engine", g: "Wyckoff & setups", href: "/khalid.html" },
    { id: "TREV", n: "Early trend-reversal radar", g: "Wyckoff & setups", href: "/trend-reversal.html" },
    { id: "BRTH", n: "Breadth thrust · Zweig, Whaley, Coppock", g: "Wyckoff & setups", href: "/breadth-thrust.html" },
    { id: "PHAS", n: "Accumulation and distribution phases", g: "Wyckoff & setups", href: "/phases.html" },
    { id: "ACDR", n: "Accumulation and distribution radar", g: "Wyckoff & setups", href: "/accumulation.html" },
    { id: "CNSL", n: "Consolidation radar · coils and distribution", g: "Wyckoff & setups", href: "/consolidation.html" },
    { id: "ATTN", n: "Pre-pump attention", g: "Wyckoff & setups", href: "/attention.html" },
    { id: "CMBK", n: "Comeback desk", g: "Wyckoff & setups", href: "/comeback.html" },
    { id: "EPIS", n: "Episode compass · tops, bottoms, black swans", g: "Wyckoff & setups", href: "/episode-compass.html" },
    { id: "MEXT", n: "Market extremes", g: "Wyckoff & setups", href: "/market-extremes.html" },
    { id: "FLOR", n: "Asset floor auditor", g: "Wyckoff & setups", href: "/floor.html" },
    { id: "GRDQ", n: "Grid queue", g: "Wyckoff & setups", href: "/grid-queue.html" },
    { id: "PAIR", n: "Pairs trading scanner", g: "Wyckoff & setups", href: "/pairs.html" },
    { id: "SARB", n: "Pairs and baskets scanner · cointegrated spreads, z-score, half-life, record since 1996", g: "Wyckoff & setups", href: "/stat-arb.html" },
    { id: "ZMAP", n: "Pairs heat map · every S&P 500 leader against its sector fund or basket", g: "Wyckoff & setups", href: "/stat-arb.html#s-heat" },
    { id: "EVDK", n: "Event-driven desk · merger arb spreads and deal odds, index adds, spin-offs, activists", g: "Wyckoff & setups", href: "/event-desk.html" },
    { id: "MRGO", n: "Merger arb odds · pending deals priced from SEC filings, implied odds (estimate)", g: "Wyckoff & setups", href: "/event-desk.html#s-deals" },
    { id: "IDXA", n: "S&P 500 addition candidates · what an addition did since 1996", g: "Wyckoff & setups", href: "/event-desk.html#s-index" },
    { id: "SEASON", n: "Season · when in the year each stock and ETF tends to pump or dump, by how much, and which seasons held up", g: "Ideas & discovery", href: "/season.html" },
    { id: "SEAYR", n: "Season · the year at a glance: what each month usually does to the S&P 500, sectors, metals, bonds and bitcoin", g: "Ideas & discovery", href: "/season.html#s-year" },
    { id: "SEATST", n: "Season · do seasons repeat? Tested each month since 2008", g: "Ideas & discovery", href: "/season.html#s-test" },
    { id: "HIDE", n: "Where to hide · stocks, ETFs and asset classes that swing least and fell least in every crisis since 1987", g: "Ideas & discovery", href: "/where-to-hide.html" },
    { id: "HIDETF", n: "Where to hide · ETFs that fell least, by kind", g: "Ideas & discovery", href: "/where-to-hide.html#s-etfs" },
    { id: "HIDSTK", n: "Where to hide · stocks that fell least, by sector", g: "Ideas & discovery", href: "/where-to-hide.html#s-stocks" },
    { id: "HIDTST", n: "Where to hide · did the hiding places hold the next time?", g: "Ideas & discovery", href: "/where-to-hide.html#s-test" },
    { id: "BSIGN", n: "Booms and busts ahead · which industries' orders, prices, customers and freight point to a boom or a bust, and the stocks inside them", g: "Ideas & discovery", href: "/boom-signs.html" },
    { id: "BSALL", n: "Booms and busts ahead · every industry by its signs today, three months and a year ago", g: "Ideas & discovery", href: "/boom-signs.html#s-all" },
    { id: "METDEM", n: "Metal by metal · price, orders, backlog and how busy the factories that use it are, 13 metals since 1972", g: "Ideas & discovery", href: "/boom-signs.html#s-metals" },
    { id: "ORDFR", n: "Orders, freight and building · what moves first and which industries it feeds", g: "Ideas & discovery", href: "/boom-signs.html#s-series" },
    { id: "BSTEST", n: "Booms and busts ahead · how far to trust it: tested on what was known at the time", g: "Ideas & discovery", href: "/boom-signs.html#s-test" },
    { id: "LEADI", n: "Leading indicators · your 62 tickers: how many countries are rising, who is slowing, and which ones really turned early", g: "Ideas & discovery", href: "/leading-indicators.html" },
    { id: "LEADC", n: "Leading indicators · where each country stands in its cycle: growing, slowing, falling back, recovering", g: "Ideas & discovery", href: "/leading-indicators.html#s-clock" },
    { id: "USLEI", n: "US leading index, rebuilt from its ten public parts · what pulls it up and down", g: "Ideas & discovery", href: "/leading-indicators.html#s-us" },
    { id: "LEADT", n: "Leading indicators · which ones really led recessions and S&P 500 falls, on what was known at the time", g: "Ideas & discovery", href: "/leading-indicators.html#s-score" },
    { id: "NEWORD", n: "New orders · what customers just ordered from factories: US totals, surveys, industries and 43 countries, history since 1952", g: "Ideas & discovery", href: "/new-orders.html" },
    { id: "ORDIND", n: "New orders · by US industry: orders, unfinished orders, months of work, and their stocks", g: "Ideas & discovery", href: "/new-orders.html#s-ind" },
    { id: "ORDMAP", n: "New orders · world map and every country against its own history", g: "Ideas & discovery", href: "/new-orders.html#s-world" },
    { id: "ORDTIK", n: "New orders · every ticker of my TradingView New orders lists", g: "Ideas & discovery", href: "/new-orders.html#s-his" },
    { id: "ORDTST", n: "New orders · what rising and falling orders said about later returns, tested", g: "Ideas & discovery", href: "/new-orders.html#s-test" },
    { id: "KHALID", n: "Khalid engine · your best setup today: long tight base, strong breakout, retest that holds, in every market", g: "Ideas & discovery", href: "/khalid.html#bases" },
    { id: "KHELD", n: "Khalid engine · came back to the old top and held", g: "Ideas & discovery", href: "/khalid.html#bases/held" },
    { id: "KBREAK", n: "Khalid engine · just broke out of a long base on heavy volume", g: "Ideas & discovery", href: "/khalid.html#bases/breakout" },
    { id: "KBASE", n: "Khalid engine · still in a long tight base", g: "Ideas & discovery", href: "/khalid.html#bases/base" },
    { id: "KTEST", n: "Khalid engine · does the setup pay? 1998, 2008 and 2019-20 included", g: "Ideas & discovery", href: "/khalid.html#kb-test" },
    { id: "FALLEN", n: "Fallen giants · the S&P 500's biggest names, how far each one fell and stands over its lowest price, sorted by any figure", g: "Ideas & discovery", href: "/fallen-giants.html" },
    { id: "FALLSQ", n: "S&P 500 companies in a weekly Bollinger squeeze", g: "Ideas & discovery", href: "/fallen-giants.html#only=sq" },
    { id: "FALLDB", n: "S&P 500 weekly double bottoms · forming now", g: "Ideas & discovery", href: "/fallen-giants.html#only=db1" },
    { id: "FALLMA", n: "S&P 500 companies under their 250-week average", g: "Ideas & discovery", href: "/fallen-giants.html#only=ma" },
    { id: "FALLTST", n: "Fallen giants · did the signals work in 1998, 2008 and 2019?", g: "Ideas & discovery", href: "/fallen-giants.html#s-test" },
    { id: "EXPLO", n: "Most explosive · stocks and ETFs that pump big and dump big: usual size, biggest, how often, tested since 1998", g: "Ideas & discovery", href: "/explosive.html" },
    { id: "EXPNOW", n: "Pumping and dumping now · explosive names on the move, against how far they usually go", g: "Ideas & discovery", href: "/explosive.html#s-moving" },
    { id: "WAYS", n: "Ways to invest · type CCC, gold, Japan or a ticker: every fund and stock that gets you in, and the best one", g: "Ideas & discovery", href: "/ways-in.html" },
    { id: "WSCAN", n: "Every market today · rising steadily, cheap and turning up, pulled back, with each look's own record", g: "Ideas & discovery", href: "/ways-in.html#s-scan" },
    { id: "OPPF", n: "Opportunity finder · big upside, small downside, tested odds since 1996 in every asset class", g: "Ideas & discovery", href: "/opportunity-finder.html" },
    { id: "OPPN", n: "Opportunities now · stop, target and odds of each proven setup today", g: "Ideas & discovery", href: "/opportunity-finder.html#s-now" },
    { id: "OPPM", n: "Opportunity methods · each method's record 1996-2010 and 2011 on, misses included", g: "Ideas & discovery", href: "/opportunity-finder.html#s-methods" },
    { id: "PICK", n: "Asset picker · stocks, funds and every asset class ranked by return for the risk, tested since 1996", g: "Ideas & discovery", href: "/asset-picker.html" },
    { id: "PICKS", n: "Stock picks · quality, value, momentum, low volatility, earnings drift and accounting screens, record beside each pick", g: "Ideas & discovery", href: "/asset-picker.html#s-stocks" },
    { id: "PICKA", n: "Every asset class ranked · stocks, bonds, commodities, currencies, crypto by return for the risk", g: "Ideas & discovery", href: "/asset-picker.html#s-assets" },
    { id: "REGM", n: "Growth and inflation regime · which sectors and factors led in each regime since 1996", g: "Ideas & discovery", href: "/asset-picker.html#s-regime" },
    { id: "ETFSC", n: "ETF scorecard · cost, tracking, liquidity, flows, overlap with the S&P 500", g: "Ideas & discovery", href: "/asset-picker.html#s-funds" },
    { id: "STYLE", n: "Fund style analysis · what any fund or S&P 500 stock really behaves like: its mix of 13 plain index funds, fit, drift over ten years, your portfolio's mix (returns-based, Sharpe)", g: "Research & fundamentals", href: "/fund-style.html" },
    { id: "XPOST", n: "Post a chart to X with your view · everyday charts ready, and the white button on every chart", g: "Market", href: "/x-desk.html#s-post" },
    { id: "XMINE", n: "Your posts on X · open each one, read and answer its replies", g: "Market", href: "/x-desk.html#s-mine" },
    { id: "XDESK", n: "X · the accounts, lists and ticker searches you follow", g: "Market", href: "/x-desk.html#s-list" },
    { id: "FAMOUS", n: "Famous investors · what the rules of Buffett, Soros, Livermore, Wyckoff, Druckenmiller, Burry and seven more own today, and why", g: "Ideas & discovery", href: "/investor-styles.html" },
    { id: "FAMBUY", n: "Famous investors · what their rules buy and sell at the next close", g: "Ideas & discovery", href: "/investor-styles.html#s-orders" },
    { id: "FAMMIX", n: "Famous investors · how each style spreads the money", g: "Ideas & discovery", href: "/investor-styles.html#s-mix" },
    { id: "FAMTST", n: "Famous investors · their rules tested since 2000 against the S&P 500", g: "Ideas & discovery", href: "/investor-styles.html#s-test" },
    { id: "HFPICK", n: "Picking models · hedge fund stock, ETF, country, commodity and bond selection models tested since 1996", g: "Ideas & discovery", href: "/pick-models.html" },
    { id: "HFSTK", n: "S&P 500 stocks by picking model · value + momentum + quality, defensive, residual momentum, magic formula, quality minus junk", g: "Ideas & discovery", href: "/pick-models.html#s-stocks" },
    { id: "HFBND", n: "Government bonds by carry, value and momentum · 18 countries, tested since 1996", g: "Ideas & discovery", href: "/pick-models.html#s-bond" },
    { id: "HFETF", n: "Sector rotation and dual momentum · S&P sector funds and Antonacci's global equities momentum", g: "Ideas & discovery", href: "/pick-models.html#s-etf" },
    { id: "SCORE", n: "Combined score · one buy, hold or sell read per market from every tested tool, weighted by its edge", g: "Ideas & discovery", href: "/combined-score.html" },
    { id: "SCOREB", n: "Combined score board · every market by score, S&P 500 first, leaders next", g: "Ideas & discovery", href: "/combined-score.html#s-board" },
    { id: "ONOFF", n: "Risk on, risk off · 28 metrics vote on today's call, each tested in the crises of 1998, 2008 and 2020, what would flip it, every switch since 1996", g: "Ideas & discovery", href: "/risk-on-off.html" },
    { id: "RISKON", n: "Risk on, risk off · every metric and its vote", g: "Ideas & discovery", href: "/risk-on-off.html#s-votes" },
    { id: "REGIME", n: "Market regime verdict · one call from every engine: risk on or off, growth, inflation, liquidity, credit, rates, dollar", g: "Ideas & discovery", href: "/regime-verdict.html" },
    { id: "RGMAX", n: "Regime verdict readings · every engine and series behind each call, with its tested weight", g: "Ideas & discovery", href: "/regime-verdict.html#s-axes" },
    { id: "RGMHIS", n: "Regime calls since 1996 · each axis score against what happened, change on a year", g: "Ideas & discovery", href: "/regime-verdict.html#s-history" },
    { id: "RGMENG", n: "Every regime engine today · crisis score, alarms, cycle, liquidity, credit, S&P 500 first", g: "Ideas & discovery", href: "/regime-verdict.html#s-engines" },
    { id: "DECIDE", n: "Final decisions · one graded call per topic from every engine and one conclusion: stocks, bonds, gold, oil, bitcoin, sectors, macro", g: "Ideas & discovery", href: "/decisions.html" },
    { id: "PROVEN", n: "Proven tools · every tool by its test since 1996: proven, cuts risk, tested with no edge, never tested", g: "Ideas & discovery", href: "/proven-tools.html" },
    { id: "VBND", n: "Valuation bands · P/E, P/S, P/FCF against each company's own ten years, S&P 500 first, tested", g: "Ideas & discovery", href: "/value-bands.html" },
    { id: "WBUY", n: "Who is buying · insiders since 2008, big funds since 2013, retail beside them; S&P 500 first, ETFs, tested", g: "Ideas & discovery", href: "/who-buys.html" },
    { id: "SHDR", n: "Sharadar data · the bundle you pay for: every table, any ticker's prices, statements, insiders and funds, raw rows", g: "Ideas & discovery", href: "/sharadar.html" },
    { id: "DDIS", n: "Debt due within a year · S&P 500 and your holdings against cash and a year of operating cash, tested", g: "Ideas & discovery", href: "/debt-due.html" },
    { id: "SOD", n: "Start of day · your book, what needs you today, what changed, pre-trade check", g: "Ideas & discovery", href: "/start-of-day.html" },
    { id: "PMIX", n: "Proven mix · the proven tools held together against a plain 60/40, after costs", g: "Ideas & discovery", href: "/proven-tools.html#s-mix" },
    { id: "STRICT", n: "Strict test · every tool after trading costs, survivors and the luck bar", g: "Ideas & discovery", href: "/proven-tools.html#s-strict" },
    { id: "LIVE", n: "Live scorecard · every pick and final decision logged the day it is made and graded against the S&P 500", g: "Ideas & discovery", href: "/live-scorecard.html" },
    { id: "LIVEC", n: "Every logged call · open, closed, right and wrong, with price, date and lead over the S&P 500", g: "Ideas & discovery", href: "/live-scorecard.html#s-calls" },
    { id: "LIVEA", n: "Where the lists agree · names several picking lists call at once, buy against sell", g: "Ideas & discovery", href: "/live-scorecard.html#s-agree" },
    { id: "HOT", n: "What's hot · hottest themes, ETFs and stocks today, biggest inflows and outflows, most mentioned", g: "Ideas & discovery", href: "/whats-hot.html" },
    { id: "HOTIO", n: "Biggest inflows and outflows · ETFs and stocks, one day, one week, one month", g: "Smart money & flows", href: "/whats-hot.html#s-money" },
    { id: "HOTSAY", n: "Most mentioned · stocks, ETFs and themes in headlines and on Reddit, against a usual week", g: "Ideas & discovery", href: "/whats-hot.html#s-talk" },
    { id: "THEME", n: "Hottest themes · themes, funds and stocks gaining momentum, attention and fund inflows, heat maps, tested since 1996", g: "Ideas & discovery", href: "/theme-heat.html" },
    { id: "THMAP", n: "Theme heat map · every theme by heat, momentum, attention or inflows", g: "Ideas & discovery", href: "/theme-heat.html#s-map" },
    { id: "THETF", n: "Theme fund heat map · theme ETFs ranked by heat and inflows", g: "Ideas & discovery", href: "/theme-heat.html#s-etfs" },
    { id: "THSTK", n: "Theme stock heat map · the stocks of the hottest themes ranked", g: "Ideas & discovery", href: "/theme-heat.html#s-stocks" },
    { id: "THHOT", n: "Hottest stocks · the hottest themes' hottest stocks, and the market's hottest stocks with their themes, with money in and out", g: "Ideas & discovery", href: "/theme-heat.html#s-hot" },
    { id: "THREC", n: "Hottest themes record · the hottest five themes against the average since 1996", g: "Ideas & discovery", href: "/theme-heat.html#s-record" },
    { id: "DECENG", n: "Every engine on a topic · ranked by importance and graded A to F from its tested record", g: "Ideas & discovery", href: "/decisions.html#s-engines" },
    { id: "DECHIS", n: "Final decisions since 1996 · each topic's score against the market, change on a year", g: "Ideas & discovery", href: "/decisions.html#s-history" },
    { id: "DECREC", n: "Final decisions tested record · hit rate, rule vs hold, worst fall since 2011", g: "Ideas & discovery", href: "/decisions.html#s-record" },
    { id: "TRADES", n: "Best trades today · one short list of stocks, funds and other assets from the methods that kept working, with why, risk against reward and when to sell", g: "Ideas & discovery", href: "/best-trades.html" },
    { id: "TRREC", n: "Best trades record · the list since 1996 against holding the S&P 500, change on a year, every past list", g: "Ideas & discovery", href: "/best-trades.html#s-record" },
    { id: "BUY", n: "Buy checklist · should I buy it? Your market rules and the asset's own rules for any stock, ETF or asset, and if not why", g: "Ideas & discovery", href: "/buy-check.html" },
    { id: "BUYSCR", n: "Buy screener · every stock, ETF and asset class that fits the buy checklist, S&P 500 and leaders first", g: "Ideas & discovery", href: "/buy-screener.html" },
    { id: "COPPR", n: "Copp buy rule · may stocks be bought today? The S&P 500, the sector, the stock and the dollar in Copp, and its record through 1998, 2008 and 2019 to 2020", g: "Ideas & discovery", href: "/copp-rule.html" },
    { id: "SPXOV", n: "S&P 500 options volume · each day against a normal day, calls against puts, and what followed huge days since 2003", g: "Ideas & discovery", href: "/copp-rule.html#s-options" },
    { id: "BUYMAC", n: "Buy checklist market rules · S&P 500 trend, DXY, credit, 10Y and auctions, Fed liquidity, repo, inflation, CISS, world, jobs, crisis", g: "Ideas & discovery", href: "/buy-check.html#s-macro" },
    { id: "BUYREC", n: "Buy checklist tested record · every rule since 1996, judged on 2011 on", g: "Ideas & discovery", href: "/buy-check.html#s-record" },
    { id: "DECGLN", n: "Final decisions at a glance · every call on one scale, reward vs risk map, engine agreement, grade mix", g: "Ideas & discovery", href: "/decisions.html#s-glance" },
    { id: "DECALL", n: "Overall call since 1996 · Offensive to Defensive month by month, change on a year, what the S&P 500 did after each", g: "Ideas & discovery", href: "/decisions.html#s-overall" },
    { id: "DECMAP", n: "Which engines agree · every engine against every topic, weighted first", g: "Ideas & discovery", href: "/decisions.html#s-map" },
    { id: "DECHM", n: "Every final decision since 1996 as one heat map · score or change on a year", g: "Ideas & discovery", href: "/decisions.html#s-heat" },
    { id: "CTA", n: "Trend-following fund replica · 1/3/12-month trend on 32 futures-like markets, and the 10-month trend for funds", g: "Ideas & discovery", href: "/combined-score.html#s-trend" },
    { id: "EDRIFT", n: "Earnings surprise drift · S&P 500 reports since 1994, tested; latest strong surprises", g: "Ideas & discovery", href: "/combined-score.html#s-earn" },
    { id: "SIGALRT", n: "Signal alerts · nine tested signals and their flips, e-mailed when one changes", g: "Ideas & discovery", href: "/combined-score.html#s-alerts" },
    { id: "BEST", n: "Best ideas", g: "Ideas & discovery", href: "/best-ideas.html" },
    { id: "UPRD", n: "Upside radar · market-wide multi-bagger discovery", g: "Ideas & discovery", href: "/upside-radar.html" },
    { id: "BAGR", n: "100x bagger engine", g: "Ideas & discovery", href: "/baggers.html" },
    { id: "CYCB", n: "Cyclical 20x radar", g: "Ideas & discovery", href: "/equity-cyclical-bagger.html" },
    { id: "DPVL", n: "Deep value", g: "Ideas & discovery", href: "/deep-value.html" },
    { id: "DVCO", n: "Deep value with a catalyst", g: "Ideas & discovery", href: "/deep-value-overlap.html" },
    { id: "NOBR", n: "Nobrainer hunter", g: "Ideas & discovery", href: "/nobrainers.html" },
    { id: "CONV", n: "Conviction engine", g: "Ideas & discovery", href: "/conviction.html" },
    { id: "EDGN", n: "Edge intelligence", g: "Ideas & discovery", href: "/edge.html" },
    { id: "EDGD", n: "Edge discovery · research factory", g: "Ideas & discovery", href: "/edge-discovery.html" },
    { id: "ALPC", n: "Alpha compass", g: "Ideas & discovery", href: "/alpha-compass.html" },
    { id: "ALPA", n: "Alpha atlas · every opportunity mechanism", g: "Ideas & discovery", href: "/alpha-atlas.html" },
    { id: "ALPS", n: "Daily alpha scoreboard", g: "Ideas & discovery", href: "/alpha-scoreboard.html" },
    { id: "ALCN", n: "Alpha council", g: "Ideas & discovery", href: "/alpha-council.html" },
    { id: "APXE", n: "Apex evidence", g: "Ideas & discovery", href: "/apex.html" },
    { id: "EQCF", n: "Confluence radar", g: "Ideas & discovery", href: "/equity-confluence.html" },
    { id: "CHOK", n: "Chokepoint radar", g: "Ideas & discovery", href: "/equity-chokepoint.html" },
    { id: "BTLN", n: "Bottleneck · consolidated", g: "Ideas & discovery", href: "/bottleneck.html" },
    { id: "BTBM", n: "Bottleneck boom", g: "Ideas & discovery", href: "/bottleneck-boom.html" },
    { id: "BMBD", n: "Boom board", g: "Ideas & discovery", href: "/boom-board.html" },
    { id: "BMRD", n: "Boom radar", g: "Ideas & discovery", href: "/boom-radar.html" },
    { id: "BMST", n: "Boom stage research", g: "Ideas & discovery", href: "/boom-stage.html" },
    { id: "RRAT", n: "Re-rating radar · every sector", g: "Ideas & discovery", href: "/ai-rerating.html" },
    { id: "CPGP", n: "Capture gap", g: "Ideas & discovery", href: "/capture-gap.html" },
    { id: "THMS", n: "Themes · curated watchlists", g: "Ideas & discovery", href: "/themes.html" },
    { id: "NARR", n: "Narrative density", g: "Ideas & discovery", href: "/narrative.html" },
    { id: "DIGT", n: "Digest trends", g: "Ideas & discovery", href: "/digest-trends.html" },
    { id: "FVZS", n: "Finviz signals", g: "Ideas & discovery", href: "/finviz-signals.html" },
    { id: "DEAL", n: "Deal scanner · big orders and big deals", g: "Ideas & discovery", href: "/deal-scanner.html" },
    { id: "ORDB", n: "Company order book", g: "Ideas & discovery", href: "/orderbook.html" },
    { id: "BKLG", n: "Backlog and filing observations", g: "Ideas & discovery", href: "/backlog.html" },
    { id: "SUPC", n: "Supply-chain graph", g: "Ideas & discovery", href: "/supply-chain.html" },
    { id: "METM", n: "Metals and miners", g: "Ideas & discovery", href: "/metals-miners.html" },
    { id: "EUDR", n: "EU dump radar", g: "Ideas & discovery", href: "/eu-dump-radar.html" },
    { id: "CBST", n: "Central-bank stocks and rates", g: "Ideas & discovery", href: "/cb-injection.html" },
    { id: "MBRD", n: "Master board", g: "Ideas & discovery", href: "/master-board.html" },
    { id: "SIGB", n: "Signal board", g: "Ideas & discovery", href: "/signal-board.html" },
    { id: "CALS", n: "Calls", g: "Ideas & discovery", href: "/calls.html" },
    { id: "STGT", n: "The strategist · whole-fleet reading", g: "Ideas & discovery", href: "/strategist.html" },
    { id: "MMCH", n: "Market machine", g: "Ideas & discovery", href: "/market-machine.html" },
    { id: "REPO", n: "Repo market · today's cost of cash, who lends and borrows, what the Fed did", g: "Rates, credit & plumbing", href: "/repo.html" },
    { id: "REPX", n: "Repo at market tops, crashes and money squeezes, and today", g: "Rates, credit & plumbing", href: "/repo.html#s-like" },
    { id: "ROLLD", n: "Treasury carry and roll-down · what each maturity earns over three-month money if the curve holds still, breakevens, since 1972, tested (Fed Board fitted curve)", g: "Rates, credit & plumbing", href: "/yield-curve.html#s-carry" },
    { id: "REPH", n: "Repo measures through time · since 1996 where official figures exist, change on a year", g: "Rates, credit & plumbing", href: "/repo.html#s-hist" },
    { id: "REPT", n: "Repo at month, quarter and year ends since 1998", g: "Rates, credit & plumbing", href: "/repo.html#s-turns" },
    { id: "ALARM", n: "Crisis alarm · the dollar's Copp, CCC bonds' Copp and overnight repo: no buys, major warning, or red and cash", g: "Rates, credit & plumbing", href: "/crisis-alarm.html" },
    { id: "ALARMT", n: "Crisis alarm tested since 1996 · 1998, 2008, 2019, 2020 and every false alarm", g: "Rates, credit & plumbing", href: "/crisis-alarm.html#s-test" },
    { id: "ALARMR", n: "Crisis alarm, red · the day Lehman failed, replayed", g: "Rates, credit & plumbing", href: "/crisis-alarm.html#r2008" },
    { id: "MONEY", n: "Money markets · is cash easy or scarce: overnight rates, bills, commercial paper, CDs, money funds, the Fed and 28 markets abroad", g: "Rates, credit & plumbing", href: "/money-markets.html" },
    { id: "MONEYS", n: "Money market spikes · newest and biggest since 1998", g: "Rates, credit & plumbing", href: "/money-markets.html#s-spike" },
    { id: "MONEYF", n: "Money market funds · flows, what they hold, who they lend to, what they earn", g: "Rates, credit & plumbing", href: "/money-markets.html#s-funds" },
    { id: "MONEYC", n: "Commercial paper and CDs · rates, amounts owed, new paper by length", g: "Rates, credit & plumbing", href: "/money-markets.html#s-cp" },
    { id: "MONEYW", n: "Money markets abroad · overnight and 3-month rates in 29 markets", g: "Rates, credit & plumbing", href: "/money-markets.html#s-world" },
    { id: "MONEYT", n: "Money market warning signs through 1998, 2008, 2019 and 2020", g: "Rates, credit & plumbing", href: "/money-markets.html#s-test" },
    { id: "PLMB", n: "Plumbing and stress", g: "Rates, credit & plumbing", href: "/plumbing.html" },
    { id: "FPLB", n: "Funding plumbing", g: "Rates, credit & plumbing", href: "/funding-plumbing.html" },
    { id: "LIQD", n: "Liquidity intelligence", g: "Rates, credit & plumbing", href: "/liquidity.html" },
    { id: "LIQTURN", n: "Liquidity turn signal · corporate yields turned upside down, in Copp, with every turn and its record", g: "Rates, credit & plumbing", href: "/liquidity.html#liquidity-turn" },
    { id: "LQRV", n: "Liquidity reversal", g: "Rates, credit & plumbing", href: "/liquidity-reversal.html" },
    { id: "LQIN", n: "Liquidity inflection research", g: "Rates, credit & plumbing", href: "/inflection.html" },
    { id: "LCRD", n: "Liquidity and credit research", g: "Rates, credit & plumbing", href: "/lce.html" },
    { id: "BYCV", n: "Bonds and the yield curve", g: "Rates, credit & plumbing", href: "/bonds.html" },
    { id: "AUCT", n: "Treasury auctions · the day's sales, every maturity, who bought", g: "Rates, credit & plumbing", href: "/auctions.html" },
    { id: "AUCX", n: "Treasury auctions at market tops, crashes and money squeezes, and today", g: "Rates, credit & plumbing", href: "/auctions.html#s-crisis" },
    { id: "AUCN", n: "Treasury auctions coming up", g: "Rates, credit & plumbing", href: "/auctions.html#s-next" },
    { id: "AUCI", n: "Treasury auctions · every input, grade and model behind them", g: "Rates, credit & plumbing", href: "/auction-inputs.html" },
    { id: "AUCO", n: "Treasury auction observations", g: "Rates, credit & plumbing", href: "/auction-crisis.html" },
    { id: "TBUY", n: "Treasury buyers · Fed purchases, auction buyers, investor classes", g: "Rates, credit & plumbing", href: "/treasury-buyers.html" },
    { id: "QEQT", n: "QE and QT · what the Fed is doing with its bonds now, every program since 2008, how near the next one is", g: "Rates, credit & plumbing", href: "/qe-qt.html" },
    { id: "QENEXT", n: "Is QE next · the 30-year yield dumping hard, 23 more signs, and how each did", g: "Rates, credit & plumbing", href: "/qe-qt.html#s-next" },
    { id: "QEPROG", n: "Every QE and QT program · dates, sizes, and what stocks, bonds, the dollar and gold did", g: "Rates, credit & plumbing", href: "/qe-qt.html#s-prog" },
    { id: "QTNEXT", n: "Is QT next · what stood before each start and each end", g: "Rates, credit & plumbing", href: "/qe-qt.html#s-qt" },
    { id: "FEDBUY", n: "Fed Treasury buying · bought today, total so far, owned, planned", g: "Rates, credit & plumbing", href: "/fed-buying.html" },
    { id: "FEDPLAN", n: "Fed purchase schedule · dates, maturities, largest sizes", g: "Rates, credit & plumbing", href: "/fed-buying.html#s-plan" },
    { id: "FEDHIST", n: "Fed Treasury holdings · since the 1990s, change on a year", g: "Rates, credit & plumbing", href: "/fed-buying.html#s-hist" },
    { id: "FEDPROG", n: "Fed buying programmes · QE1 to today and what markets did", g: "Rates, credit & plumbing", href: "/fed-buying.html#s-prog" },
    { id: "FEDREPO", n: "Fed repo · cash lent today, every day since 2000, balance since 1945", g: "Rates, credit & plumbing", href: "/fed-buying.html#s-repo" },
    { id: "FEDRRP", n: "Fed reverse repo · cash parked today, by whom, since 1996", g: "Rates, credit & plumbing", href: "/fed-buying.html#s-rrp" },
    { id: "FEDSWAP", n: "Fed dollar swaps · who has dollars out, every central bank since 2007", g: "Rates, credit & plumbing", href: "/fed-buying.html#s-swaps" },
    { id: "TNSE", n: "Treasury and funding stress", g: "Rates, credit & plumbing", href: "/treasury-noise.html" },
    { id: "TPRM", n: "Term premium", g: "Rates, credit & plumbing", href: "/term-premium.html" },
    { id: "PDLR", n: "Primary dealers", g: "Rates, credit & plumbing", href: "/primary-dealers.html" },
    { id: "CBND", n: "Corporate bonds · companies, TRACE, euro book", g: "Rates, credit & plumbing", href: "/corpbonds.html" },
    { id: "CDSD", n: "CDS desk · sovereign and corporate credit default swaps", g: "Rates, credit & plumbing", href: "/cds.html" },
    { id: "ICEB", n: "ICE BofA bond indices", g: "Rates, credit & plumbing", href: "/ice-bofa-indices.html" },
    { id: "SOMA", n: "Fed securities held outright", g: "Rates, credit & plumbing", href: "/securities-held-outright.html" },
    { id: "HELD", n: "Funds holding company bonds", g: "Rates, credit & plumbing", href: "/credit-before-equity.html#s-funds" },
    { id: "SOVD", n: "Sovereign stress desk · spreads, TARGET, crisis peaks", g: "Rates, credit & plumbing", href: "/sovereign-desk.html" },
    { id: "SOVR", n: "Sovereign stress", g: "Rates, credit & plumbing", href: "/sovereign-stress.html" },
    { id: "GSOV", n: "Global sovereign research", g: "Rates, credit & plumbing", href: "/global-sovereign.html" },
    { id: "EFRG", n: "Euro fragmentation", g: "Rates, credit & plumbing", href: "/euro-fragmentation.html" },
    { id: "EURD", n: "Eurodollar funding", g: "Rates, credit & plumbing", href: "/eurodollar.html" },
    { id: "DXYI", n: "Dollar indexes", g: "Rates, credit & plumbing", href: "/dollar-indexes.html" },
    { id: "CARRY", n: "Carry trade worldwide · liquidity adding or draining, unwind risk gauge", g: "Rates, credit & plumbing", href: "/carry-trade.html" },
    { id: "UNWND", n: "Carry unwind warning · the factors that lead to unwinds and their tested record", g: "Rates, credit & plumbing", href: "/carry-trade.html#s-unwind" },
    { id: "CRRY", n: "Carry and income", g: "Rates, credit & plumbing", href: "/carry.html" },
    { id: "OFRF", n: "OFR financial stress and funding", g: "Rates, credit & plumbing", href: "/ofr.html" },
    { id: "CISS", n: "CISS · composite stress", g: "Rates, credit & plumbing", href: "/ciss.html" },
    { id: "CRPL", n: "Crisis plumbing research", g: "Rates, credit & plumbing", href: "/crisis.html" },
    { id: "CRSC", n: "Crisis score · six areas of financial stress", g: "Rates, credit & plumbing", href: "/crisis-score.html" },
    { id: "WBAR", n: "Your watchlists as barometers · every TradingView list, its reading and its record", g: "Rates, credit & plumbing", href: "/barometers.html" },
    { id: "ALBD", n: "Alarm board · auctions, liquidity, black swan, stress", g: "Rates, credit & plumbing", href: "/alarm-board.html" },
    { id: "CNRY", n: "Early-warning war room", g: "Rates, credit & plumbing", href: "/canaries.html" },
    { id: "BSWN", n: "Black swan watch", g: "Rates, credit & plumbing", href: "/blackswan-watch.html" },
    { id: "RSKR", n: "Risk regime", g: "Rates, credit & plumbing", href: "/risk-regime.html" },
    { id: "ECBH", n: "ECB hub", g: "Rates, credit & plumbing", href: "/ecb.html" },
    { id: "ECBX", n: "ECB history since 1999", g: "Rates, credit & plumbing", href: "/ecb-history.html" },
    { id: "BOJL", n: "Bank of Japan liquidity and yen carry", g: "Rates, credit & plumbing", href: "/boj-detail.html" },
    { id: "SNBL", n: "Swiss National Bank liquidity and franc", g: "Rates, credit & plumbing", href: "/snb-detail.html" },
    { id: "MECO", n: "Macro and economic data · every US series", g: "Global macro", href: "/macro-economic-data.html" },
    { id: "MCYC", n: "Market cycle · every bull and bear market, its age, the days it may have left, S&P 500 first", g: "Global macro", href: "/market-cycle.html" },
    { id: "MCTP", n: "Turning points · tops and bottoms in every asset class, confirmed and possible", g: "Global macro", href: "/market-cycle.html#s-turns" },
    { id: "GCYC", n: "Global business cycle · world map", g: "Global macro", href: "/global-cycle.html" },
    { id: "GREC", n: "Global recession", g: "Global macro", href: "/global-recession.html" },
    { id: "GMKT", n: "Global markets · world map", g: "Global macro", href: "/global-markets.html" },
    { id: "WCRV", n: "World yield curves · US, Europe, carry trade, 40 countries", g: "Rates, credit & plumbing", href: "/world-curves.html" },
    { id: "WB", n: "World bonds · every country's government bond yields and curves", g: "Rates, credit & plumbing", href: "/world-curves.html" },
    { id: "FWCV", n: "Forward rates · every curve priced 1 and 5 years ahead, 5Y in 5Y, what last year foretold", g: "Rates, credit & plumbing", href: "/forwards.html#s-rates" },
    { id: "FXFA", n: "Currency forwards · 3- and 12-month prices from the rate gap, and what currencies really did", g: "Rates, credit & plumbing", href: "/forwards.html#s-fx" },
    { id: "BTPB", n: "BTP − Bund spread · Italy against Germany since 1989", g: "Rates, credit & plumbing", href: "/world-curves.html#l=BTPBUND" },
    { id: "EUCRV", n: "European yield gaps · every country against Germany", g: "Rates, credit & plumbing", href: "/world-curves.html#g=bund" },
    { id: "CRYCV", n: "Carry trade yield gaps · with the currency beside them", g: "Rates, credit & plumbing", href: "/world-curves.html#g=carry" },
    { id: "WCINV", n: "Share of the world's curves upside down", g: "Rates, credit & plumbing", href: "/world-curves.html#l=WINV" },
    { id: "EMFX", n: "Emerging market currencies basket · against the dollar since 1994", g: "Global macro", href: "/em-baskets.html" },
    { id: "EMBD", n: "Emerging market bonds basket · returns, yields, spread over Treasuries", g: "Global macro", href: "/em-baskets.html#s=EMUSD" },
    { id: "FMFX", n: "Frontier market currencies basket · against the dollar since 1994", g: "Global macro", href: "/em-baskets.html#s=FMFX" },
    { id: "FMBD", n: "Frontier market bonds basket · returns, yields, spread over Treasuries", g: "Global macro", href: "/em-baskets.html#s=FMUSD" },
    { id: "UNEM", n: "Unemployment worldwide · every country and US state", g: "Global macro", href: "/unemployment.html" },
    { id: "MFGC", n: "Manufacturing · output, capacity use, orders", g: "Global macro", href: "/manufacturing.html" },
    { id: "TTRN", n: "Trend turns · every measure's change from a year earlier", g: "Global macro", href: "/trend-turns.html" },
    { id: "ESUR", n: "Economic surprise · is the data beating expectations", g: "Global macro", href: "/economic-surprise.html" },
    { id: "NOWC", n: "Nowcast desk", g: "Global macro", href: "/nowcast-desk.html" },
    { id: "MPRD", n: "Macro predict", g: "Global macro", href: "/macro-predict.html" },
    { id: "PHYE", n: "Physical economy", g: "Global macro", href: "/physical-economy.html" },
    { id: "PHYT", n: "Physical trade", g: "Global macro", href: "/physical-trade.html" },
    { id: "PRTW", n: "PortWatch shipping", g: "Global macro", href: "/portwatch.html" },
    { id: "CRGO", n: "Port cargo", g: "Global macro", href: "/port-cargo.html" },
    { id: "FRGT", n: "Freight and trade", g: "Global macro", href: "/freight-pulse.html" },
    { id: "IMPC", n: "Import canary", g: "Global macro", href: "/import-canary.html" },
    { id: "INVD", n: "Inventory observations", g: "Global macro", href: "/inventory-drawdown.html" },
    { id: "PPIA", n: "Producer price acceleration", g: "Global macro", href: "/ppi-acceleration.html" },
    { id: "BLSE", n: "Employment crisis detection · BLS", g: "Global macro", href: "/bls.html" },
    { id: "HSNG", n: "Housing and construction", g: "Global macro", href: "/construction-housing.html" },
    { id: "CONP", n: "Consumer and labour pulse", g: "Global macro", href: "/consumer-pulse.html" },
    { id: "BISX", n: "BIS cross-border claims", g: "Global macro", href: "/bis-crossborder.html" },
    { id: "GEOR", n: "Geopolitical news research", g: "Global macro", href: "/geo-risk.html" },
    { id: "CATC", n: "Catalyst calendar", g: "Global macro", href: "/catalyst-calendar.html" },
    { id: "CHMN", n: "China money and credit · the People's Bank's own figures", g: "Global macro", href: "/china-money.html" },
    { id: "TWSL", n: "Taiwan monthly sales · the hardware chain", g: "Global macro", href: "/taiwan-revenue.html" },
    { id: "WSTS", n: "World chip sales · WSTS monthly", g: "Global macro", href: "/wsts-chip-sales.html" },
    { id: "KORT", n: "Korea trade · exports and semiconductors", g: "Global macro", href: "/korea-trade.html" },
    { id: "DIVG", n: "Cross-asset divergence", g: "Global macro", href: "/divergence-v2.html" },
    { id: "ACMP", n: "Asset compass", g: "Global macro", href: "/asset-compass.html" },
    { id: "CCMP", n: "Capital compass", g: "Global macro", href: "/compass.html" },
    { id: "BRCK", n: "Brain check · market ideas tested since 1996", g: "Global macro", href: "/brain-check.html" },
    { id: "OPTD", n: "Options desk", g: "Options & volatility", href: "/options.html" },
    { id: "GAMX", n: "Dealer gamma and squeezes · options analytics", g: "Options & volatility", href: "/options-analytics.html" },
    { id: "OPCF", n: "Options confluence", g: "Options & volatility", href: "/options-confluence.html" },
    { id: "OFLW", n: "Options flow and sentiment", g: "Options & volatility", href: "/flow.html" },
    { id: "OTAL", n: "Options tail research", g: "Options & volatility", href: "/tail-risk.html" },
    { id: "GEX", n: "Dealer gamma · flip, call wall, put wall, vanna, charm (S&P 500, QQQ, big stocks)", g: "Options & volatility", href: "/dealer-gamma.html" },
    { id: "GEXL", n: "Dealer gamma levels for every market", g: "Options & volatility", href: "/dealer-gamma.html#s-board" },
    { id: "VOLS", n: "Volatility desk · VIX, surfaces, skew, premium", g: "Options & volatility", href: "/vol-desk.html" },
    { id: "VIXT", n: "VIX term structure and futures curve", g: "Options & volatility", href: "/vol-desk.html#s-curve" },
    { id: "VSRF", n: "Implied volatility surface by strike and expiry", g: "Options & volatility", href: "/vol-desk.html#s-surface" },
    { id: "SKEW", n: "Skew and implied vs realised, every market", g: "Options & volatility", href: "/vol-desk.html#s-skew" },
    { id: "VRP", n: "Variance risk premium month by month since 1990", g: "Options & volatility", href: "/vol-desk.html#s-years" },
    { id: "CRYPTO", n: "Crypto desk · every crypto tool in one place and what each says today", g: "Crypto", href: "/crypto-desk.html" },
    { id: "CSTRAT", n: "Crypto strategies · 24 buy and sell rules on Bitcoin, tested early and recent, dead coins in", g: "Crypto", href: "/crypto-strategies.html" },
    { id: "CPICK", n: "Picking coins · twelve ways to choose coins, tested with the coins that died", g: "Crypto", href: "/crypto-strategies.html#s-picks" },
    { id: "CMIX", n: "How much Bitcoin beside the S&P 500 · 1% to 50%, tested since 2011", g: "Crypto", href: "/crypto-strategies.html#s-mix" },
    { id: "CDOM", n: "Bitcoin dominance and stablecoin dominance · who owns crypto, history and change on a year", g: "Crypto", href: "/crypto-dominance.html" },
    { id: "ALTSN", n: "Altseason · index, breadth, ratios and every past altseason, tested", g: "Crypto", href: "/crypto-dominance.html#s-alt" },
    { id: "CMINE", n: "Bitcoin miners · giving up or growing, their income, what listed miners hold", g: "Crypto", href: "/crypto-miners.html" },
    { id: "CXFER", n: "Huge Bitcoin and Ether transfers into and out of exchanges, since 2011", g: "Crypto", href: "/crypto-miners.html#s-flow" },
    { id: "CSCRN", n: "Crypto screener · 800 coins by return, falls, trend, funding, buying, dilution and fees", g: "Crypto", href: "/crypto-screener.html" },
    { id: "CFEES", n: "Crypto fees and revenue · what protocols and chains earn against what their coins cost", g: "Crypto", href: "/crypto-fees.html" },
    { id: "CPAY", n: "Coins that pay their holders", g: "Crypto", href: "/crypto-fees.html#s-pay" },
    { id: "CSEAS", n: "Bitcoin seasons · months, weekdays, halvings and every big fall", g: "Crypto", href: "/crypto-seasons.html" },
    { id: "HALVE", n: "Bitcoin halvings · each cycle laid over the last", g: "Crypto", href: "/crypto-seasons.html#s-half" },
    { id: "CCORR", n: "What Bitcoin moves with · stocks, gold, bonds, the dollar and other coins", g: "Crypto", href: "/crypto-together.html" },
    { id: "COPT", n: "Crypto options · how far Bitcoin and ether can move, what a fall costs to insure, where the big bets sit", g: "Crypto", href: "/crypto-options.html" },
    { id: "CETF", n: "Crypto funds · money in and out of the US Bitcoin and ether funds, day by day", g: "Crypto", href: "/crypto-funds.html" },
    { id: "CTREAS", n: "Companies that hold Bitcoin, ether and Solana, and what they paid", g: "Crypto", href: "/crypto-funds.html#s-comp" },
    { id: "CFUND", n: "Crypto funding map · what it costs to stay long, coin by coin and exchange by exchange", g: "Crypto", href: "/crypto-funding.html" },
    { id: "ETHER", n: "Ether · staking, supply, use, layer 2s and Ether against Bitcoin", g: "Crypto", href: "/ether-desk.html" },
    { id: "CMOOD", n: "Crypto fear and greed, attention, and whether fear was a time to buy", g: "Crypto", href: "/crypto-mood.html" },
    { id: "CODDS", n: "Crypto odds · what bettors with real money expect", g: "Crypto", href: "/crypto-mood.html#s-odds" },
    { id: "CYIELD", n: "Crypto yields · what dollars and staked coins earn against Treasury bills", g: "Crypto", href: "/crypto-yields.html" },
    { id: "CHACK", n: "Crypto hacks · every theft since 2011 by year, size and cause", g: "Crypto", href: "/crypto-yields.html#s-hacks" },
    { id: "CCYC", n: "Crypto cycle signals · MVRV, NUPL, Puell, Pi cycle and 22 more, with what followed each", g: "Crypto", href: "/crypto-cycle.html" },
    { id: "CHOLD", n: "Bitcoin holders · what they paid, who is under water, wallets by size", g: "Crypto", href: "/crypto-holders.html" },
    { id: "CWAVE", n: "HODL waves · how long Bitcoin's coins have been held", g: "Crypto", href: "/crypto-holders.html#s-waves" },
    { id: "CCOST", n: "Bitcoin cost map · how many coins were bought at each price", g: "Crypto", href: "/crypto-holders.html#s-map" },
    { id: "CNET", n: "Bitcoin network · mining power, difficulty, pools, fees and lightning", g: "Crypto", href: "/crypto-network.html" },
    { id: "CWHALE", n: "Big crypto traders · what the richest and best accounts hold right now", g: "Crypto", href: "/crypto-traders.html" },
    { id: "CWIPE", n: "Crypto liquidations · the prices where big bets are wiped out", g: "Crypto", href: "/crypto-traders.html#s-liq" },
    { id: "CEXCH", n: "Crypto exchanges · who trades most, and who holds what", g: "Crypto", href: "/crypto-exchanges.html" },
    { id: "CRES", n: "Coins on exchanges · Bitcoin, ether and stablecoins held since 2022", g: "Crypto", href: "/crypto-exchanges.html#s-hold" },
    { id: "CCHAIN", n: "Blockchains side by side · money locked, trading, fees, stablecoins", g: "Crypto", href: "/crypto-chains.html" },
    { id: "CTVL", n: "DeFi · money locked through time, by use and by service", g: "Crypto", href: "/crypto-chains.html#s-all" },
    { id: "CSTOCK", n: "Crypto stocks · 26 miners, exchanges and coin holders against Bitcoin", g: "Crypto", href: "/crypto-stocks.html" },
    { id: "CDCA", n: "Drip buying calculator · a little every week against all at once", g: "Crypto", href: "/crypto-tools.html" },
    { id: "CGAP", n: "CME gaps · do they fill, and which are open", g: "Crypto", href: "/crypto-tools.html#s-gaps" },
    { id: "CBUZZ", n: "Crypto buzz · what Reddit talks about and people search for", g: "Crypto", href: "/crypto-buzz.html" },
    { id: "CDEV", n: "Crypto builders · which projects still write code", g: "Crypto", href: "/crypto-buzz.html#s-dev" },
    { id: "CRYP", n: "Crypto intelligence", g: "Crypto", href: "/crypto/" },
    { id: "CPRS", n: "Crypto buy/sell pressure · altcoin spot imbalance, bought most, sold most", g: "Crypto", href: "/crypto-pressure.html" },
    { id: "CFLO", n: "Crypto volume flowing in and out · most bought, most sold", g: "Crypto", href: "/crypto-pressure.html#s-boards" },
    { id: "CPOS", n: "Crypto leverage and positioning · open interest, funding, crowding score, Korea and Coinbase premium", g: "Crypto", href: "/crypto-positioning.html" },
    { id: "CLEV", n: "Crypto leverage history since 2020 · crowding, open interest to market value, year over year", g: "Crypto", href: "/crypto-positioning.html#s-hist" },
    { id: "ALTB", n: "Altcoins against bitcoin · 1,000 coins as bubbles, grid, bullseye or list", g: "Crypto", href: "/alts-vs-btc.html" },
    { id: "ALTBR", n: "Altcoin breadth · how many beat bitcoin, the median coin, since 2017", g: "Crypto", href: "/alts-vs-btc.html#s-hist" },
    { id: "ALTMK", n: "Bitcoin dominance by market size, altcoin risk gauges, crypto and macro ratios", g: "Crypto", href: "/alts-vs-btc.html#s-markets" },
    { id: "CEXV", n: "Crypto exchanges · volume, open interest, funding, liquidations on eleven exchanges", g: "Crypto", href: "/alts-vs-btc.html#s-venues" },
    { id: "DEXV", n: "DEX volume by blockchain", g: "Crypto", href: "/alts-vs-btc.html#s-dex" },
    { id: "BTCB", n: "Bitcoin cycle bands", g: "Crypto", href: "/btc-cycle.html" },
    { id: "ONCH", n: "On-chain desk", g: "Crypto", href: "/onchain.html" },
    { id: "CLIQ", n: "Crypto liquidity · dry powder", g: "Crypto", href: "/crypto-liquidity.html" },
    { id: "CRSK", n: "Crypto dump risk", g: "Crypto", href: "/crypto-risk.html" },
    { id: "CRPO", n: "Crypto opportunities", g: "Crypto", href: "/crypto-opportunities.html" },
    { id: "CNAR", n: "Crypto narratives", g: "Crypto", href: "/crypto-narratives.html" },
    { id: "ALTS", n: "Altseason tribunal", g: "Crypto", href: "/altseason.html" },
    { id: "RSCH", n: "Research desk", g: "Research & fundamentals", href: "/why.html" },
    { id: "XRAY", n: "Every engine on one ticker · each JustHodl engine's reading on one stock or fund today, beside that engine's test record (the symbol page's Every engine tab)", g: "Research & fundamentals", href: "/symbol.html?tab=views" },
    { id: "MYBOOK", n: "Your book, holding by holding · sell rules and every tested engine's lean for each holding of your saved portfolio", g: "Research & fundamentals", href: "/start-of-day.html#s-book-views" },
    { id: "COMPS", n: "Comparable companies · a stock's valuation, margins and returns against the others in its industry, from SEC filings, with the closest peers in size", g: "Research & fundamentals", href: "/symbol.html?tab=peers" },
    { id: "WORDS", n: "Filing word trends · how often US companies bring up recession, layoffs, tariffs, supply chain, material weakness, AI and more in SEC filings since 2001, up to three on one chart, who says it, tested against the S&P 500", g: "Research & fundamentals", href: "/filing-words.html" },
    { id: "FSRCH", n: "Search every SEC filing · any word or phrase across every 10-K, 10-Q and 8-K since 2001, in the SEC's own full-text search", g: "Research & fundamentals", href: "/filing-words.html#s-search" },
    { id: "XSIG", n: "Cross-signal evidence", g: "Research & fundamentals", href: "/why-cross-signal.html" },
    { id: "VALU", n: "Valuations · cheap against expensive", g: "Research & fundamentals", href: "/valuations.html" },
    { id: "EVAS", n: "EVA spread · return on capital against its cost", g: "Research & fundamentals", href: "/eva.html" },
    { id: "WACC", n: "Cost of capital", g: "Research & fundamentals", href: "/cost-of-capital.html" },
    { id: "FHIS", n: "Fundamentals history · every filed year and quarter", g: "Research & fundamentals", href: "/fundamentals-history.html" },
    { id: "FSTM", n: "Financial statements · forensic", g: "Research & fundamentals", href: "/forensic.html" },
    { id: "EREV", n: "Estimate revisions", g: "Research & fundamentals", href: "/estimate-revisions.html" },
    { id: "ERNB", n: "Earnings desk · beat league, growth calls", g: "Research & fundamentals", href: "/earnings.html" },
    { id: "ERNW", n: "Earnings whisper", g: "Research & fundamentals", href: "/earnings-whisper.html" },
    { id: "EPSS", n: "Earnings season scorecard · S&P 500 beats, surprises, growth, every season since 1996", g: "Research & fundamentals", href: "/earnings-season.html" },
    { id: "ESEC", n: "Earnings by sector heat map · beat rates and growth, last 12 seasons", g: "Heat maps", href: "/earnings-season.html#s-sectors" },
    { id: "EARNG", n: "S&P 500 earnings growth · which companies grow, hold flat or fall, breadth since 1996, tested gauges", g: "Research & fundamentals", href: "/earnings-growth.html" },
    { id: "EBRTH", n: "Earnings breadth · share of S&P 500 companies growing, flat or falling every month since 1996", g: "Research & fundamentals", href: "/earnings-growth.html#s-breadth" },
    { id: "EGSEC", n: "Sector earnings growth · growing vs falling companies by sector, leaders first", g: "Research & fundamentals", href: "/earnings-growth.html#s-sectors" },
    { id: "EGCO", n: "Every S&P 500 company's earnings growth · leaders first, turned up and turned down", g: "Research & fundamentals", href: "/earnings-growth.html#s-companies" },
    { id: "EGAUGE", n: "Earnings gauges funds watch · beat rate, surprise, margins, earnings yield vs the 10-year", g: "Research & fundamentals", href: "/earnings-growth.html#s-gauges" },
    { id: "EGDXY", n: "Dollar index against S&P 500 earnings growth · since 1990, lead tested", g: "Research & fundamentals", href: "/earnings-growth.html#s-dxy" },
    { id: "FFIL", n: "Fund filings · money funds, fund portfolios, lent shares", g: "Research & fundamentals", href: "/fund-filings.html" },
    { id: "PRVM", n: "Private markets · private raises, private credit marks", g: "Research & fundamentals", href: "/private-markets.html" },
    { id: "FILA", n: "Filing activity · SEC filings by kind since 1994", g: "Research & fundamentals", href: "/filing-activity.html" },
    { id: "SECF", n: "SEC filing search", g: "Research & fundamentals", href: "/sec-filings.html" },
    { id: "ANLG", n: "Historical analogs", g: "Research & fundamentals", href: "/analogs.html" },
    { id: "ACCY", n: "Accuracy · how the signals scored", g: "Research & fundamentals", href: "/accuracy.html" },
    { id: "ENGL", n: "Engine leaderboard", g: "Research & fundamentals", href: "/engine-leaderboard.html" },
    { id: "RPNL", n: "Research panels", g: "Research & fundamentals", href: "/panels.html" },
    { id: "PGEO", n: "Sales by country and region · every S&P 500 company, and the index's sales by region since filings start", g: "Research & fundamentals", href: "/company-book.html#s-geo" },
    { id: "SEG", n: "Sales by product line · each company's segments year by year and quarter by quarter", g: "Research & fundamentals", href: "/company-book.html#s-lines" },
    { id: "MGMT", n: "Management and pay · officers, proxy pay with SEC links, best-paid chief executives", g: "Research & fundamentals", href: "/company-book.html#s-pay" },
    { id: "IPO", n: "New listings · coming IPOs, prices and deal sizes, prospectus links", g: "Research & fundamentals", href: "/company-book.html#s-ipo" },
    { id: "BDVD", n: "Dividend forecasts · next four payments for every S&P 500 payer, usual raise and month", g: "Research & fundamentals", href: "/dividend-book.html" },
    { id: "DDM", n: "Dividend discount model · value and the growth each price assumes", g: "Research & fundamentals", href: "/dividend-book.html#s-company" },
    { id: "EXDIV", n: "Ex-dividend calendar · coming ex-dates of S&P 500 members, 45 days", g: "Research & fundamentals", href: "/dividend-book.html#s-cal" },
    { id: "CROP", n: "Crop book · world supply, use and stocks of 13 crops since 1960, stocks to use against price", g: "Global macro", href: "/crops.html" },
    { id: "WASDE", n: "What USDA changed this month · world crop revisions, US balance sheets", g: "Global macro", href: "/crops.html#s-rev" },
    { id: "MEAT", n: "Livestock, meat and dairy · world beef, pork, chicken, cattle and hog herds, milk, cheese, butter since 1960, who makes and trades them, world meat prices (USDA)", g: "Global macro", href: "/crops.html#s-meat" },
    { id: "WETR", n: "Weather · US heating and cooling days against normal, NOAA's next week, every winter since 1996", g: "Global macro", href: "/weather.html" },
    { id: "HDD", n: "Gas heating days and the natural gas price · cold months since 1997", g: "Global macro", href: "/weather.html#s-gas" },
    { id: "BMAP", n: "Energy map · every US power plant by fuel and size, new plants and planned retirements (EIA)", g: "Global macro", href: "/energy-map.html" },
    { id: "PWR", n: "US power capacity by fuel since 2008 and by state", g: "Global macro", href: "/energy-map.html#s-history" },
    { id: "REFN", n: "US oil refineries · every refinery on a map, crude capacity each January since 1994, owners and closures (EIA)", g: "Global macro", href: "/energy-map.html#s-ref" },
    { id: "LNG", n: "US gas exports · LNG export plants on a map, capacity by year, exports a month since 2016 and where they went (EIA)", g: "Global macro", href: "/energy-map.html#s-gas" },
    { id: "PIPE", n: "US gas pipelines · capacity between states each year since 1990, biggest links on a map, states in and out (EIA)", g: "Global macro", href: "/energy-map.html#s-gas" },
    { id: "FDA", n: "Drug approvals · every FDA new medicine since 1985, new uses, generics, S&P 500 drug makers (Drugs@FDA)", g: "Research & fundamentals", href: "/drug-approvals.html" },
    { id: "LOBSP", n: "Lobbying spend · what S&P 500 companies spend lobbying Washington each quarter since 2008, firms hired and issues (lda.gov)", g: "Research & fundamentals", href: "/lobbying-spend.html" },
    { id: "BEIGE", n: "Beige Book · every Fed report since 1970 scored for tone, the twelve districts, jobs, prices, consumers, real estate, and whether weak readings warned of recessions", g: "Global macro", href: "/beige-book.html" },
    { id: "DROUGHT", n: "Drought · US Drought Monitor every week since 2000, every state on a map, the corn, soybean, wheat and cattle states, every year, and whether a belt going dry moved its crop's price", g: "Global macro", href: "/drought.html" },
    { id: "GOLDCB", n: "Central bank gold · every country's gold from the IMF monthly since 1950 in tonnes, buyers and sellers over 12 months, share of reserves, net buying each year, tested against the gold price", g: "Global macro", href: "/cb-gold.html" },
    { id: "JPINT", n: "Yen interventions · every day Japan bought or sold yen since April 1991 from the Ministry of Finance, on the dollar-yen line, episodes and what the rate did after, yearly totals, did it work", g: "Global macro", href: "/fx-intervention.html" },
    { id: "CRDGAP", n: "Credit cycle · every country's BIS credit-to-GDP gap (the Basel warning gauge), debt service, real house prices, household and company debt, quarterly, tested against house price slumps", g: "Global macro", href: "/credit-cycle.html" },
    { id: "CBTONE", n: "Central bank tone · every central banker's speech since 1996 from the BIS scored hawkish or dovish, each bank beside its policy rate, tone by year, tested against rate moves", g: "Global macro", href: "/cb-tone.html" },
    { id: "TARIFF", n: "US tariff tracker · effective tariff rate overall, by country and by product monthly from Census, customs cash daily from the Treasury, the long view since 1947", g: "Global macro", href: "/tariffs.html" },
    { id: "INFL", n: "Inflation breakdown · US consumer prices item by item from the BLS, hottest items, how wide inflation is, the Fed's price gauges, every year since 1977", g: "Global macro", href: "/inflation.html" },
    { id: "GDPB", n: "GDP breakdown · what drove US growth each quarter: consumer spending, investment, inventories, trade, government and their parts since 1947, core demand, GDP against income, the Atlanta Fed nowcast", g: "Global macro", href: "/gdp.html" },
    { id: "JOBS", n: "Jobs breakdown · US payroll jobs industry by industry from the BLS: the month's change, 3-month average, change on a year, distance from the record, pay, hours, unemployment and participation, breadth of hiring since 1990, revisions, every year since 1940, tested", g: "Global macro", href: "/jobs.html" },
    { id: "WCPI", n: "World inflation and real rates · every country's consumer price inflation beside its central bank's rate: inflation now and a year ago, rank in its own history, the real policy rate, the currency against the dollar, the world year by year since 1960 (BIS)", g: "Global macro", href: "/world-inflation.html" },
    { id: "WGDP", n: "World growth monitor · every country's real GDP growth each quarter: the quarter at an annual rate, growth on a year, rank in its own history, two quarters of shrinking, beside inflation, the real policy rate and the stock market, the world year by year since 1990 (OECD)", g: "Global macro", href: "/world-growth.html" },
    { id: "CONF", n: "World confidence monitor · consumer and business confidence in every country ranked in its own history since 2001, changes, where business and consumers disagree, the stock market, the world month by month, tested (OECD)", g: "Global macro", href: "/world-confidence.html" },
    { id: "FXVAL", n: "Currency valuation monitor · every currency's real exchange rate against its own averages since 1994 and over ten years, cheap or dear, rank in its own history, the world since 1974, tested (BIS)", g: "Global macro", href: "/fx-value.html" },
    { id: "FXSTY", n: "Currency carry, value and momentum · each currency scored on the three styles currency funds use, tested since 1990: carry and the three together held up (BIS)", g: "Global macro", href: "/fx-value.html#s-styles" },
    { id: "DISP", n: "Dispersion and correlation monitor · how closely S&P 500 stocks move together and how far apart their returns are, every day since 1998, tested", g: "Options & volatility", href: "/dispersion.html" },
    { id: "BKRP", n: "Bankruptcy monitor · public companies that told the SEC they filed for bankruptcy since 2004: newest cases, month by month, 12-month count against a year before, industries, tested against S&P 500 falls (SEC filings)", g: "Rates, credit & plumbing", href: "/bankruptcy.html" },
    { id: "POWW", n: "World electricity · every country's power by fuel since 1985, demand growth, clean, coal, wind and solar shares, carbon intensity (Ember)", g: "Global macro", href: "/power-world.html" },
    { id: "EVS", n: "Electric car sales · share of new cars by country since 2005, battery vs plug-in, cars on the road, oil displaced (Ember)", g: "Global macro", href: "/power-world.html#s-cars" },
    { id: "DRUG", n: "Newest FDA approvals: new medicines, biosimilars and S&P 500 companies' new uses", g: "Research & fundamentals", href: "/drug-approvals.html#s-recent" },
    { id: "ESG", n: "Emissions · US greenhouse gases by sector since 2010 and S&P 500 companies' reported emissions (EPA)", g: "Research & fundamentals", href: "/emissions.html" },
    { id: "GHG", n: "S&P 500 companies' reported greenhouse gas emissions and their change", g: "Research & fundamentals", href: "/emissions.html#s-companies" },
    { id: "NIM", n: "New issues · bond deals of S&P 500 companies from their SEC term sheets: size, coupon, spread, ratings", g: "Rates, credit & plumbing", href: "/new-issues.html" },
    { id: "NI", n: "New bond deal filings month by month since 2006 and by sector", g: "Rates, credit & plumbing", href: "/new-issues.html#s-months" },
    { id: "MUNI", n: "Munis · US municipal bond yields by maturity against Treasuries, since 2007, taxable-equivalent", g: "Rates, credit & plumbing", href: "/munis.html" },
    { id: "MUNS", n: "Muni yields by state and by sector", g: "Rates, credit & plumbing", href: "/munis.html#s-states" },
    { id: "EXCH", n: "Market hours · which of 26 exchanges are open now, next open and close, the next 24 hours", g: "Market", href: "/market-hours.html" },
    { id: "CDR", n: "Exchange holidays · closures and early closes coming, every exchange's holiday list", g: "Market", href: "/market-hours.html#s-coming" },
    { id: "TZ", n: "World clock · local time in every market city", g: "Market", href: "/market-hours.html#s-clock" },
    { id: "CHPR", n: "Second chart · chart pro", g: "Chart", href: "/chart-pro.html" },
    { id: "CMAC", n: "Macro chart", g: "Chart", href: "/chart-macro.html" },
    { id: "TVLT", n: "TradingView vault", g: "Chart", href: "/tradingview.html" },
    { id: "LAUNCH", n: "Launcher · your biggest tools on one page, each over its own latest data", g: "System", href: "/launcher.html" },
    { id: "DESK", n: "Command desk · home", g: "System", href: "/index.html" },
    { id: "ENGD", n: "Engine directory", g: "System", href: "/engines.html" },
    { id: "EDAT", n: "Engine data · every engine's output", g: "System", href: "/engine-data.html" },
    { id: "LIBR", n: "Data library · every series from every provider", g: "System", href: "/library.html" },
    { id: "WDAT", n: "Data providers and world data map", g: "System", href: "/data.html" },
    { id: "DIRP", n: "Directory · every page", g: "System", href: "/directory.html" },
    { id: "AIDK", n: "AI desk", g: "System", href: "/ai.html" },
    { id: "ASK", n: "My assistant · ask it a question, send it to research, give it a project", g: "Ideas & discovery", href: "/assistant.html" },
    { id: "MYAI", n: "My AI model · what it learned today and up until now, and whether it got better", g: "Ideas & discovery", href: "/ai-progress.html" },
    { id: "YT", n: "YouTube transcripts · paste a link, read and copy what is said", g: "Ideas & discovery", href: "/brain.html#yt-box" },
    { id: "PRED", n: "Market AI · today's odds, asset classes, stocks and ETFs, its record", g: "Ideas & discovery", href: "/ai.html#mai" },
    { id: "BRAN", n: "Brain", g: "System", href: "/brain.html" },
    { id: "BRNC", n: "Brain compiler", g: "System", href: "/brain-compiler.html" },
    { id: "LLMC", n: "AI cost desk", g: "System", href: "/llm-cost.html" },
    { id: "HELP", n: "Function list", g: "System", ws: "go" }
  ];
  var BY = {};
  CATALOG.forEach(function (f) { BY[f.id] = f; });
  /* Board order on bb-go.html: leaders first (S&P 500 at the top of it), then the heat maps, then the rest. */
  var GROUPS = ["Leaders & strength", "Heat maps", "Smart money & flows", "Wyckoff & setups", "Ideas & discovery", "Rates, credit & plumbing", "Global macro", "Options & volatility", "Crypto", "Research & fundamentals", "Equity", "Market", "Macro", "Chart", "Studies", "System"];
  var POPULAR = ["SPXD", "LEAD", "SPMAP", "REPO", "MYHM", "APMAP", "HM", "SMFP", "MOMN", "INDC", "ILMAP", "MFMAP", "WBAR", "RTAT", "CARRY", "STRG", "CRSC", "ALBD", "LIQD", "13F", "WSCL", "TBUY", "UNEM", "ONOFF", "EXPLO", "MCYC", "GCYC", "MOST", "WEI"];

  function catalog() { return CATALOG.slice(); }

  function parse(raw) {
    var s = String(raw || "").toUpperCase().replace(/<GO>/g, " ").replace(/\s+/g, " ").trim();
    if (!s) return null;
    var tok = s.split(" ").filter(function (t) { return t && YELLOW.indexOf(t) < 0; });
    if (!tok.length) return null;
    var fn = null, syms = [];
    tok.forEach(function (t) {
      if (BY[t] && !fn) fn = t;
      else if (/^[A-Z][A-Z0-9.\-]{0,15}$/.test(t) && t !== fn) syms.push(t);
    });
    if (!fn && tok.length === 1 && BY[tok[0]]) fn = tok[0];
    /* a lone ticker is not stolen from symbol search; yellow-key / page GO still treat it as GP */
    if (!fn) return { fn: null, sym: tok[0] || null, extra: tok };
    return { fn: fn, sym: syms[0] || null, extra: tok };
  }

  function activeSym() {
    return String(window.jhActive || window.active || "SPY").split(":").pop();
  }

  function ctxWin() {
    if (window.parent && window.parent !== window && window.parent.INDS) return window.parent;
    if (window.parent && window.parent !== window && window.parent.jhGoSymbol) return window.parent;
    return window;
  }
  function toggleInd(id, on) {
    var ctx = ctxWin();
    var list = ctx.INDS || [];
    for (var i = 0; i < list.length; i++) if (list[i].id === id) list[i].on = on !== false ? true : !list[i].on;
    if (ctx.paint && ctx.lastBars) ctx.paint(ctx.lastBars);
    if (ctx.jhSaveLay) ctx.jhSaveLay();
  }
  function toggleOsc(id) {
    var ctx = ctxWin();
    var list = ctx.OSC || [];
    for (var i = 0; i < list.length; i++) if (list[i].id === id) list[i].on = true;
    if (ctx.paint && ctx.lastBars) ctx.paint(ctx.lastBars);
    if (ctx.jhSaveLay) ctx.jhSaveLay();
  }
  function setKind(k) {
    var ctx = ctxWin();
    if (ctx.jhSetKind) { ctx.jhSetKind(k); return; }
    var drop = document.getElementById("btn-kind");
    if (drop) {
      drop.click();
      setTimeout(function () {
        var b = document.querySelector("#menu [data-k='" + k + "']");
        if (b) b.click();
      }, 0);
    }
  }
  function setTf(tf) {
    var ctx = ctxWin();
    if (ctx.jhSetTf) { ctx.jhSetTf(tf); return; }
    var b = document.querySelector("#tfbar [data-tf='" + tf + "']");
    if (b) b.click();
    else {
      var more = document.getElementById("btn-tfmore");
      if (more) {
        more.click();
        setTimeout(function () {
          var x = document.querySelector("#menu [data-tfm='" + tf + "']");
          if (x) x.click();
        }, 0);
      }
    }
  }
  function setScale(m) {
    var ctx = ctxWin();
    if (ctx.jhSetScale) ctx.jhSetScale(m);
  }

  function openPage(href, title) {
    clearFull();
    if (window.jhOpenWorkspace) {
      var ov = document.getElementById("ws-overlay");
      if (ov) {
        ov.className = "on";
        ov.innerHTML = "<div class=wsbox><div class=wshd><span>" + (title || href) + "</span><a href='" + href + "' target=_blank rel=noopener>Open page ↗</a><button type=button class=x id=wsx>×</button></div><iframe src='" + href + "' title='" + (title || "") + "'></iframe></div>";
        var x = document.getElementById("wsx");
        if (x) x.onclick = function () { ov.className = ""; };
        ov.onclick = function (e) { if (e.target === ov) ov.className = ""; };
        return true;
      }
    }
    if (window.top && window.top !== window) window.top.location.href = href;
    else location.href = href;
    return true;
  }

  /* Chart desks whose own page stopped updating open a live page instead (Khalid, 2026-12-13: every command should open
     a page with data and charts). jh-chart-tvrail.js is byte-pinned, so the swap happens here, around jhOpenWorkspace. */
  var REROUTE = {
    act: ["/institutional-money.html?tab=stakes", "Activist 13D / 13G filings · every new SEC filing, read today"],
    dark: ["/institutional-money.html?tab=dark", "Dark pools · FINRA weekly off-exchange trading"],
    wei: ["/world-indices.html", "World equity indices · developed, emerging and frontier breadth"]
  };
  /* GO opens full screen with one clear X (Khalid 2026-12-16: "the Go engine should always open full screen and have the mark
     to close it"; "change the Bloomberg Go name to just GO"). The chart's window covers the whole page, Esc closes it, and in
     the desktop app the page asks the app to give it the whole window (app 2.0.x with jhDesktop.fullView) while GO is open. */
  function fullView(on) {
    try { if (window.jhDesktop && typeof window.jhDesktop.fullView === "function") window.jhDesktop.fullView(!!on); } catch (e) {}
  }
  function goStyle() {
    if (document.getElementById("jh-go-full-css")) return;
    var st = document.createElement("style");
    st.id = "jh-go-full-css";
    st.textContent =
      "#ws-overlay.on[data-full=go]{padding:0!important;background:#000!important;z-index:2147480000!important}" +
      "#ws-overlay.on[data-full=go] .wsbox{border:0!important;border-radius:0!important;background:#0b0c0e!important}" +
      "#ws-overlay.on[data-full=go] .wshd{height:44px!important;background:#0b0c0e!important;border-bottom:1px solid #2a2a28!important}" +
      "#ws-overlay.on[data-full=go] .wshd span{color:#f6ae2d;letter-spacing:.08em;font-weight:800}" +
      "#ws-overlay.on[data-full=go] .wshd .x{width:40px!important;height:40px!important;font-size:28px!important;line-height:1!important;color:#f6ae2d!important;background:#000!important;border:1px solid #f6ae2d!important;border-radius:6px!important;cursor:pointer;padding:0 0 3px!important}" +
      "#ws-overlay.on[data-full=go] .wshd .x:hover{background:#f6ae2d!important;color:#000!important}" +
      "#ws-overlay.on[data-full=go] iframe{background:#0b0c0e!important}" +
      /* Khalid 2026-12-16: a clear way back to the chart from GO, beside the X */
      "#ws-overlay.on[data-full=go] .wshd .gob{height:32px;padding:0 12px;background:#f6ae2d;color:#000;border:1px solid #f6ae2d;border-radius:4px;font:700 11.5px 'IBM Plex Mono',monospace;letter-spacing:.08em;cursor:pointer}" +
      "#ws-overlay.on[data-full=go] .wshd .gob:hover{background:#000;color:#f6ae2d}";
    (document.head || document.documentElement).appendChild(st);
  }
  function openGoFull() {
    var ov = document.getElementById("ws-overlay");
    if (!ov) { if (window.top && window.top !== window) window.top.location.href = "/bb-go.html"; else location.href = "/bb-go.html"; return true; }
    goStyle();
    ov.className = "on";
    ov.setAttribute("data-full", "go");
    ov.innerHTML = "<div class=wsbox><div class=wshd><button type=button class=gob id=wsgob title='Back to the chart'>\u25C0 Chart</button><span>GO</span><a href='/bb-go.html' target=_blank rel=noopener>Open page ↗</a>" +
      "<button type=button class=x id=wsx aria-label='Close GO' title='Close GO (Esc)'>×</button></div>" +
      "<iframe src='/bb-go.html' title='GO'></iframe></div>";
    var shut = function () {
      ov.className = ""; ov.removeAttribute("data-full"); ov.innerHTML = "";
      document.removeEventListener("keydown", onKey, true);
      fullView(false);
    };
    var onKey = function (e) { if (e.key === "Escape" && ov.getAttribute("data-full") === "go") { e.preventDefault(); shut(); } };
    document.getElementById("wsx").onclick = shut;
    var gob = document.getElementById("wsgob"); if (gob) gob.onclick = shut;
    ov.onclick = null;
    document.addEventListener("keydown", onKey, true);
    fullView(true);
    return true;
  }
  /* any other desk opened over GO takes the normal window back */
  function clearFull() {
    var ov = document.getElementById("ws-overlay");
    if (ov && ov.getAttribute && ov.getAttribute("data-full") === "go") { ov.removeAttribute("data-full"); fullView(false); }
  }
  function wrapWorkspace() {
    var orig = window.jhOpenWorkspace;
    if (typeof orig !== "function" || orig.__jhReroute) return false;
    var wrapped = function (kind) {
      if (kind === "go") return openGoFull();
      clearFull();
      var r = REROUTE[kind];
      if (r) return openPage(r[0], r[1]);
      return orig.apply(this, arguments);
    };
    wrapped.__jhReroute = true;
    window.jhOpenWorkspace = wrapped;
    return true;
  }
  wrapWorkspace();

  function renderHp() {
    var ctx = ctxWin();
    var d = ctx.lastBars || window.lastBars || [];
    var rows = d.slice(-60).reverse();
    var html = "<div style='padding:14px;font-family:IBM Plex Mono,monospace;font-size:12px;color:#d1d4dc'><b>HP · " + activeSym() + " · last " + rows.length + " bars · " + (window.tf || "") + "</b><table style='width:100%;margin-top:10px;border-collapse:collapse'>";
    html += "<tr style='color:#787b86'><th>Date</th><th>O</th><th>H</th><th>L</th><th>C</th><th>Vol</th><th>%</th></tr>";
    rows.forEach(function (b, i) {
      var prev = rows[i + 1];
      var chg = prev && prev.close ? (b.close - prev.close) / prev.close * 100 : 0;
      var t = new Date(b.time * 1000).toISOString().slice(0, 10);
      html += "<tr><td>" + t + "</td><td>" + n(b.open) + "</td><td>" + n(b.high) + "</td><td>" + n(b.low) + "</td><td>" + n(b.close) + "</td><td>" + (b.volume ? Math.round(b.volume).toLocaleString() : "—") + "</td><td style=color:" + (chg >= 0 ? "#089981" : "#f23645") + ">" + (chg >= 0 ? "+" : "") + chg.toFixed(2) + "</td></tr>";
    });
    html += "</table><div style='color:#787b86;margin-top:8px'>Warehouse bars, delayed. Not Bloomberg HP.</div></div>";
    var ov = document.getElementById("ws-overlay");
    if (!ov) return false;
    ov.className = "on";
    ov.innerHTML = "<div class=wsbox><div class=wshd><span>HP · Historical prices</span><button type=button class=x id=wsx>×</button></div><div id=ws-hp style='overflow:auto;height:100%'>" + html + "</div></div>";
    document.getElementById("wsx").onclick = function () { ov.className = ""; };
    return true;
  }
  function n(x) { x = Number(x); return isFinite(x) ? x.toFixed(2) : "—"; }

  function gpDefault(ctx) {
    var list = ctx.INDS || [];
    var any = false;
    for (var i = 0; i < list.length; i++) if (list[i].on) { any = true; break; }
    if (any) return;
    ["sma50", "sma200", "earn"].forEach(function (id) { toggleInd(id, true); });
    if (ctx.jhSetVol) ctx.jhSetVol(true);
  }

  function runFn(fn, sym, opts) {
    opts = opts || {};
    var spec = BY[fn];
    if (!spec) return { ok: false, err: "Unknown function " + fn };
    var ctx = ctxWin();
    if (sym && ctx.jhGoSymbol) ctx.jhGoSymbol(sym, "chart");
    if (spec.tab && ctx.jhOpenDataTypePanel) {
      setTimeout(function () { ctx.jhOpenDataTypePanel(spec.tab); }, 80);
      return { ok: true, fn: fn, sym: sym || activeSym() };
    }
    if (spec.ws && ctx.jhOpenWorkspace) {
      ctx.jhOpenWorkspace(spec.ws);
      return { ok: true, fn: fn, sym: sym || activeSym() };
    }
    if (spec.href && spec.symHash) {
      /* risk versus reward pages open on the symbol being typed or charted: #t=SYM, and the section after it */
      var hs = String(sym || (ctx.jhActive || ctx.active ? String(ctx.jhActive || ctx.active).split(":").pop() : "") || "").toUpperCase();
      if (/^[A-Z0-9][A-Z0-9.\-^=]{0,14}$/.test(hs)) {
        var parts = spec.href.split("#");
        spec = Object.assign({}, spec, { href: parts[0] + "#t=" + encodeURIComponent(hs) + (parts[1] ? "&sec=" + encodeURIComponent(parts[1]) : "") });
      }
    }
    if (spec.href) {
      /* inside GO's window on the chart (an iframe), open the page in the chart's window, not over the whole chart page */
      if (ctx.jhOpenWorkspace) { if (ctx !== window && ctx.jhBbGo && ctx.jhBbGo.openPage) ctx.jhBbGo.openPage(spec.href, spec.n); else openPage(spec.href, spec.n); }
      else if (opts.page) location.href = spec.href;
      else openPage(spec.href, spec.n);
      return { ok: true, fn: fn, sym: sym || activeSym() };
    }
    if (spec.pv) {
      /* 2026-12-22 Bloomberg-style chart views (jh-chart-proviews.js) open over the chart; GO's own page opens the chart first */
      if (ctx.jhProViews) { ctx.jhProViews.open(spec.pv); return { ok: true, fn: fn }; }
      if (ctx.jhGoSymbol || ctx.INDS || /chart\.html/.test(String(ctx.location && ctx.location.pathname || location.pathname))) { ctx.__jhPvPending = spec.pv; return { ok: true, fn: fn }; }
      location.href = "/chart.html?s=" + encodeURIComponent(sym || activeSym() || "SPY") + "&fn=" + encodeURIComponent(fn);
      return { ok: true, fn: fn };
    }
    if (spec.ind && (spec.ind === "tpo" || spec.ind === "svp") && ctx.INDS && !ctx.INDS.some(function (i) { return i && i.id === spec.ind; })) {
      ctx.INDS.push({ id: spec.ind, n: spec.n.split(" · ")[0], on: 0, cat: "Volume", c: spec.ind === "tpo" ? "#a78bfa" : "#38bdf8" });
    }
    if (spec.ind) { (ctx.toggleInd || toggleInd)(spec.ind, true); return { ok: true, fn: fn }; }
    if (spec.osc) { toggleOsc(spec.osc); return { ok: true, fn: fn }; }
    if (spec.kind) { setKind(spec.kind); return { ok: true, fn: fn }; }
    if (spec.tf) {
      setTf(spec.tf);
      if (fn === "GIP") toggleInd("sess", true);
      return { ok: true, fn: fn };
    }
    if (spec.scale != null) { setScale(spec.scale); return { ok: true, fn: fn }; }
    if (fn === "GP") {
      gpDefault(ctx);
      if (opts.page && !ctx.jhGoSymbol) {
        location.href = "/chart.html?s=" + encodeURIComponent(sym || activeSym() || "SPY");
      }
      return { ok: true, fn: fn, sym: sym || activeSym() };
    }
    if (fn === "HP") { if (!renderHp() && opts.page) location.href = "/chart.html?s=" + encodeURIComponent(sym || activeSym()) + "&fn=HP"; return { ok: true, fn: fn }; }
    if (fn === "RV") {
      toggleOsc("vsspx");
      toggleOsc("beta");
      if (ctx.jhOpenDataTypePanel) ctx.jhOpenDataTypePanel("val");
      return { ok: true, fn: fn };
    }
    if (fn === "CMP" && sym && ctx.jhAddCompare) { ctx.jhAddCompare(sym); return { ok: true, fn: fn, sym: sym }; }
    if (fn === "MAGS") {
      setScale(2);
      MAG7.forEach(function (s) {
        if (s === activeSym()) return;
        if (ctx.jhAddCompare) ctx.jhAddCompare(s);
      });
      return { ok: true, fn: fn };
    }
    if (fn === "GPEX") {
      gpDefault(ctx);
      ["earn", "news", "dvd", "split"].forEach(function (id) { toggleInd(id, true); });
      return { ok: true, fn: fn };
    }
    if (fn === "GPV") {
      gpDefault(ctx);
      if (ctx.jhSetVol) ctx.jhSetVol(true);
      return { ok: true, fn: fn };
    }
    if (fn === "CACS") {
      ["dvd", "split", "earn"].forEach(function (id) { toggleInd(id, true); });
      return { ok: true, fn: fn };
    }
    if (fn === "QR" || fn === "ALLQ" || fn === "TSM") {
      var q = document.getElementById("qqr");
      if (q) q.click();
      return { ok: true, fn: fn };
    }
    if (fn === "WATC") {
      var fab = document.getElementById("listfab");
      if (fab) fab.click();
      return { ok: true, fn: fn };
    }
    if (fn === "EQS") {
      var sc = document.querySelector("[data-w='screen']");
      if (sc) sc.click();
      return { ok: true, fn: fn };
    }
    if (fn === "SMA") {
      ["sma20", "sma50", "sma200"].forEach(function (id) { toggleInd(id, true); });
      return { ok: true, fn: fn };
    }
    if (fn === "EMA") {
      ["ema21", "ema50", "ema200"].forEach(function (id) { toggleInd(id, true); });
      return { ok: true, fn: fn };
    }
    if (fn === "VOL" && ctx.jhSetVol) { ctx.jhSetVol(true); return { ok: true, fn: fn }; }
    if (fn === "GPDESK") {
      gpDefault(ctx);
      ["sma50", "sma200", "earn", "keylv", "adr", "fvg"].forEach(function (id) { toggleInd(id, true); });
      if (ctx.jhSetVol) ctx.jhSetVol(true);
      return { ok: true, fn: fn };
    }
    if (fn === "MULT" && ctx.jhSetLayout) { ctx.jhSetLayout(2); return { ok: true, fn: fn }; }
    if (fn === "HELP" && ctx.jhOpenWorkspace) { ctx.jhOpenWorkspace("go"); return { ok: true, fn: fn }; }
    if (opts.page && spec.href) { location.href = spec.href; return { ok: true, fn: fn }; }
    if (opts.page) {
      location.href = "/chart.html?s=" + encodeURIComponent(sym || "SPY") + "&fn=" + encodeURIComponent(fn);
      return { ok: true, fn: fn, sym: sym };
    }
    return { ok: true, fn: fn, sym: sym || activeSym() };
  }

  /* Recent commands (Khalid 2026-12-16, tools like GO): the last 24 commands run here, kept in this browser only, shown at
     the top of GO. Same store and shape as jh-go-keys.js (jh_go_recent_cmd: {c, t, at}). */
  function rememberRun(p) {
    try {
      var c = (p.sym ? p.sym + " " : "") + p.fn;
      var f = BY[p.fn];
      var a = JSON.parse(localStorage.getItem("jh_go_recent_cmd") || "[]");
      if (!Array.isArray(a)) a = [];
      a = a.filter(function (x) { return x && x.c !== c; });
      a.unshift({ c: c, t: f ? f.n : "", at: Date.now() });
      localStorage.setItem("jh_go_recent_cmd", JSON.stringify(a.slice(0, 24)));
    } catch (e) {}
  }
  function tryRun(raw, opts) {
    opts = opts || {};
    var p = parse(raw);
    if (!p) return { ok: false, err: "Type a ticker or a function (AAPL  ·  AAPL DES  ·  MOST)" };
    if (!p.fn && p.sym && (opts.page || opts.yellow)) p.fn = "GP";
    if (!p.fn) return { ok: false, err: "Type a ticker or a function (AAPL  ·  AAPL DES  ·  MOST)" };
    /* remember first: a page opened from GO on the chart replaces GO's own window, and its storage goes with it */
    var before = null;
    try { before = localStorage.getItem("jh_go_recent_cmd"); } catch (e) {}
    if (BY[p.fn]) rememberRun(p);
    var r = runFn(p.fn, p.sym, opts);
    if (r && r.ok) { if (!BY[p.fn]) rememberRun(p); }
    else if (BY[p.fn]) { try { if (before === null) localStorage.removeItem("jh_go_recent_cmd"); else localStorage.setItem("jh_go_recent_cmd", before); } catch (e2) {} }
    return r;
  }

  window.jhBbGo = {
    catalog: catalog,
    parse: parse,
    tryRun: tryRun,
    run: runFn,
    reroute: REROUTE,
    openPage: openPage,
    openGo: openGoFull,
    groups: function () { return GROUPS.slice(); },
    popular: function () { return POPULAR.filter(function (id) { return BY[id]; }); }
  };

  function bindInputs() {
    document.addEventListener("keydown", function (e) {
      if (e.key !== "Enter") return;
      var el = e.target;
      if (!el || (el.id !== "ssin" && el.id !== "cmdin" && el.id !== "symin")) return;
      var raw = String(el.value || "");
      var p = parse(raw);
      if (!p || !p.fn) return;
      e.preventDefault();
      e.stopPropagation();
      tryRun(raw);
    }, true);
  }

  function applyQuery() {
    try {
      var u = new URLSearchParams(location.search);
      var fn = u.get("fn");
      var s = u.get("s") || u.get("symbol");
      if (fn) setTimeout(function () { runFn(String(fn).toUpperCase(), s ? String(s).toUpperCase() : null); }, 400);
    } catch (e) {}
  }

  /* GO keys everywhere GO is (Ctrl+G opens GO, "?" lists every shortcut, recent pages): jh-go-keys.js */
  try {
    if (!window.__jhGoKeys && !document.querySelector("script[src*='jh-go-keys.js']")) {
      var gk = document.createElement("script");
      gk.src = "/jh-go-keys.js?v=20261216";
      gk.defer = true;
      (document.head || document.documentElement).appendChild(gk);
    }
  } catch (e) {}

  /* a ticker of his watchlists the chart has no history for is drawn from the weekly line his barometers read: jh-chart-own.js */
  try {
    if (!window.JHChartOwn && document.getElementById("rrail") && !document.querySelector("script[src*='jh-chart-own.js']")) {
      var ow = document.createElement("script");
      ow.src = "/jh-chart-own.js?v=20261226-1";
      (document.head || document.documentElement).appendChild(ow);
    }
  } catch (e) {}

  /* TradingView's tools beside the chart, an icon each, comparing graphs first (Khalid, 2027-01-01): jh-chart-tools.js */
  try {
    if (!window.JHChartTools && document.getElementById("rrail") && !document.querySelector("script[src*='jh-chart-tools.js']")) {
      var ct = document.createElement("script");
      ct.src = "/jh-chart-tools.js?v=20270101c"; ct.defer = true;
      (document.head || document.documentElement).appendChild(ct);
    }
  } catch (e) {}

  /* the names he gives his tickers and lists stand on every page GO is on: jh-names.js (Khalid, 2026-12-28) */
  try {
    if (!window.JHNames && !document.querySelector("script[src*='jh-names.js']")) {
      var nj = document.createElement("script");
      nj.src = "/jh-names.js?v=20261228-1"; nj.async = false;
      (document.head || document.documentElement).appendChild(nj);
    }
  } catch (e) {}

  /* an icon for each of his TradingView watchlists on the right side, opposite GO (Khalid, 2026-12-26): jh-watch-rail.js */
  try {
    if (!window.JHWatchRail && !window.jhDesktop && document.getElementById("rrail") && !document.querySelector("script[src*='jh-watch-rail.js']")) {
      var wr = document.createElement("script");
      wr.src = "/jh-watch-rail.js?v=20261228-2";
      wr.defer = true;
      (document.head || document.documentElement).appendChild(wr);
    }
  } catch (e) {}

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", function () { wrapWorkspace(); bindInputs(); applyQuery(); });
  else { bindInputs(); applyQuery(); }
})();
