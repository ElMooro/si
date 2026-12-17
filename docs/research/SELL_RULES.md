# When to sell: how institutions decide, and what JustHodl tests

Khalid, 2026-12-17: "And also we should add stratgies about when to sell not only when to buy".

A sell rule here is a signal beside a pick (cut, take profit, rotate out, de-risk), not an order. Engine:
`aws/lambdas/justhodl-sell-rules`; page: `sell.html` (GO `SELL`, `EXIT`); chip for other pages: `jh-sell-rules.js`
(`window.JHSell`); for other engines: `aws/shared/sell_signals.py`.

## How institutions sell (what the literature and practice say)

| Practice | Who | Evidence | Tested as |
|---|---|---|---|
| Position loss limits | Hedge funds, prop desks, O'Neil | Kaminski & Lo (2014): stops add value when returns trend, cost when they mean-revert; Lo & Remorov (2017) | `stop8`, `stop15` |
| Trailing / volatility stops | CTAs | Clare, Seaton, Smith & Thomas (2013); LeBeau's chandelier exit; Han, Zhou & Zhu (2016) stop-loss on momentum | `trail20`, `chand3` |
| Trend breaks | Tactical allocators | Brock, Lakonishok & LeBaron (1992); Siegel (1994); Faber (2007) 10-month average | `ma50`, `ma200`, `sma10m`, `death` |
| Absolute momentum | Managed futures | Moskowitz, Ooi & Pedersen (2012); Antonacci | `tsmom` |
| Relative strength rotation | Long-only funds | Jegadeesh & Titman (1993) | `rs3m` |
| Volatility targeting | Vol-control, risk parity | Moreira & Muir (2017); Daniel & Moskowitz (2016) | `volshock` |
| Distribution | Volume readers, Wyckoff | O'Neil's distribution days | `dist` |
| Profit targets / climax | Fundamental funds, growth traders | O'Neil 20-25%; buying climax | `tp25`, `tp25trail`, `ext50` |
| Time stops | Hedge funds, CTAs | dead-money practice | `time3m` |
| Market regime | Multi-strategy risk committees | Faber (2007) | `regime` |
| Combined exits | Most funds | | `stack_trend`, `stack_full` |
| Thesis broken (earnings, guidance) | Fundamental L/S | | not testable since 1996 yet (filed fundamentals bank starts 2009) |
| Valuation target | Value funds | | not testable: no point-in-time valuations since 1996 |
| Crowding / forced selling | Quant funds | Khandani & Lo (2007) | not testable yet (factor model crowding has no history) |
| Book drawdown limits | Risk committees | Grossman & Zhou (1993) | portfolio-level: belongs to the portfolio builder |

## The test

* Buys at month-end closes since 1996, each judged over the next 252 sessions (365 days for coins).
* A rule decides on a close with only what was known then and sells at the next close; the money earns 3-month
  Treasury bills (FRED DTB3) until the twelve months are up. The alternative is holding twelve months.
* Two sets of buys: picks of the time (top tenth of S&P 500 members by 12-1 month momentum; other assets with a
  12-month return above cash) and every buy (each quarter for stocks, each month for the rest).
* S&P 500 membership rebuilt for each month end from FMP's change list, so removed members are tested while they were
  members; the page reports how much of the membership had prices.
* Asset classes: S&P 500 stocks, stock funds, stock indexes (price only), bonds (ETFs plus a constant-maturity
  10-year Treasury built from DGS10 since 1990), commodity ETFs (futures skipped: roll jumps), currency ETFs and spot
  pairs, coins.
* Verdict: works = better reward for the risk (average result over the worst 5%) than holding in both 1996-2010 and
  2011 on, a smaller worst 5% overall, and no more than 1.5 points of average result given up; hurts = worse in both
  halves; mixed otherwise. Textbook settings fixed before the test; no tuning, no trading costs.

## Today's signal

Sell when two or more rules that worked in the test for that asset class fire; Watch when one does, or two mixed ones;
Hold otherwise. Rules that hurt are shown, never counted. Levels: chandelier stop (63-day high less 3 x average daily
move), 20% off the 52-week high, 50- and 200-day averages, 10-month average; stops at -8%/-15% and the +25% target are
counted from today's close (count from your own buy).
