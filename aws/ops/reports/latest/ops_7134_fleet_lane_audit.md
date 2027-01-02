# 7134 - before the fleet lane: what the warehouse can answer in Massive's place (read-only), 2026-12-01T22:51+00:00

**Status:** success  
**Duration:** 109.9s  
**Finished:** 2026-12-01T22:53:02+00:00  

## Data

| failed_checks | importers |
|---|---|
| 0 | 95 |

## Log
## A. the engines that read Cboe's site from AWS

- `22:51:14` justhodl-cboe-options-chain, last 3 days: {"runs": 1, "403": 5, "403 e.g.": "[cboe] fetch failed for _NDX: HTTP Error 403: Forbidden", "cboe lines": 6, "cboe lines e.g.": "[cboe] fetch failed for _NDX: HTTP Error 403: Forbidden"}
- `22:51:15` justhodl-vix-curve, last 3 days: {"runs": 1, "403": 0, "cboe lines": 0}
- `22:51:17` justhodl-gap-metrics, last 3 days: {"runs": 1, "403": 0, "cboe lines": 0}
- `22:51:17` justhodl-tape-truth, last 3 days: {"runs": 0, "403": 0, "cboe lines": 0}
- `22:51:17` data/cboe-options-chain.json: written 2026-12-01T16:05+00:00, 0 KB; top level {"generated_at": "2026-12-01T16:05:27.331400+00:00", "risk_free_rate": 0.04, "risk_free_source": "FRED cache FEDFUNDS (fallback 0.04)", "universe": 5, "tickers": 0, "meta": 4}
- `22:51:17` data/vix-curve.json: written 2026-11-30T23:01+00:00, 1 KB; top level {"generated_at": "2026-11-30T23:01:12.310009+00:00", "generated_at_unix": 1796079672, "version": "2.0.0", "source": "cdn.cboe.com/api/global/us_indices/daily_prices", "data_date": "2026-11-27", "elapsed_seconds": 1.35, "current": 8, "spreads": 5, "spread_regimes": 4, "composite_regime": "FLAT_TRANSITION", "composite_signal": "Curve flattening \u00b7 transition zone \u00b7 regime shift possible", "regime_changed_from_prior": true, "z_scores_60d": 5, "percentile_ranks": 3}
## B. the shim as it runs today (what its importers printed in 48 hours)

- `22:52:50` 95 importers; 0 printed their count: {}
## C. one stock's daily bars: the FMP price bank against the Massive bank

- `22:52:50` a row of the FMP price bank carries: ['change', 'changePercent', 'close', 'date', 'high', 'low', 'open', 'symbol', 'volume', 'vwap']; the document is a list
- `22:52:55` AAPL   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` MSFT   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` NVDA   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` TSLA   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2010-06-29); 0 days only Massive has
- `22:52:55` AMZN   500 days: close within 0.1% on 100.0%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` GOOGL  500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` META   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2012-05-18); 1 days only Massive has
- `22:52:55` AVGO   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2009-08-06); 0 days only Massive has
- `22:52:55` JPM    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` XOM    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` SPY    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` QQQ    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` IWM    500 days: close within 0.1% on 100.0%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` TLT    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` HYG    500 days: close within 0.1% on 100.0%, open/high/low within 0.2% on  99.6%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2007-04-11); 0 days only Massive has
- `22:52:55` GLD    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` IBIT   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2024-01-11); 0 days only Massive has
- `22:52:55` SMCI   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2007-03-29); 0 days only Massive has
- `22:52:55` PLTR   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2020-09-30); 0 days only Massive has
- `22:52:55` COIN   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2021-04-14); 0 days only Massive has
- `22:52:55` GME    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` RDDT   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2024-03-21); 0 days only Massive has
- `22:52:55` ARM    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2023-09-15); 0 days only Massive has
- `22:52:55` CAVA   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2023-06-15); 0 days only Massive has
- `22:52:55` BRK.B  500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` BF.B   500 days: close within 0.1% on 100.0%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` F      500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.6%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` T      500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` KO     500 days: close within 0.1% on 100.0%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` NKE    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` CMG    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` WMT    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2006-12-07); 0 days only Massive has
- `22:52:55` SOFI   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2020-11-30); 0 days only Massive has
- `22:52:55` RIVN   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2021-11-10); 0 days only Massive has
- `22:52:55` MARA   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-30 (FMP back to 2012-05-04); 0 days only Massive has
- `22:52:55` UPST   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on  99.8%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2020-12-16); 0 days only Massive has
- `22:52:55` CFR    500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-11-02 (FMP back to 2006-12-07); 19 days only Massive has
- `22:52:55` ASTS   500 days: close within 0.1% on  99.8%, open/high/low within 0.2% on 100.0%, volume ratio 1.000; newest Massive bank 2026-11-30, FMP bank 2026-12-01 (FMP back to 2019-11-01); 0 days only Massive has
- `22:52:55` ALL 38 names: close within 0.1% on a median 99.8% of days (worst 99.8%); open/high/low median 99.8%
- `22:52:55` the FMP price bank's newest day, by name count: {"2026-12-01": 25, "2026-11-30": 12, "2026-11-02": 1}
- `22:52:55` not in the FMP price bank: ['ET', 'DDS']
## D. coins, currencies and indexes: the FMP price bank against Massive's own daily bars

- `22:52:56` X:BTCUSD     FMP price bank has no BTCUSD; Massive 45 days
- `22:52:56` X:ETHUSD     FMP price bank has no ETHUSD; Massive 45 days
- `22:52:56` X:SOLUSD     FMP price bank has no SOLUSD; Massive 45 days
- `22:52:56` X:XRPUSD     FMP price bank has no XRPUSD; Massive 45 days
- `22:52:56` X:DOGEUSD    FMP price bank has no DOGEUSD; Massive 45 days
- `22:52:56` X:AVAXUSD    Massive HTTP 429; FMP price bank AVAXUSD: 2262 rows, newest 2026-12-01
- `22:52:56` X:LINKUSD    FMP price bank has no LINKUSD; Massive HTTP 429
- `22:52:57` X:ADAUSD     Massive HTTP 429; FMP price bank ADAUSD: 3310 rows, newest 2026-12-01
- `22:52:57` X:PEPEUSD    FMP price bank has no PEPEUSD; Massive HTTP 429
- `22:52:57` C:EURUSD     38 days in common: close within 0.5% on 100.0% (median apart 0.029%); newest Massive 2026-11-30, FMP bank 2026-11-30, FMP back to 2007-11-12
- `22:52:57` C:AUDJPY     FMP price bank has no AUDJPY; Massive 38 days
- `22:52:57` C:USDMXN     38 days in common: close within 0.5% on 100.0% (median apart 0.054%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2008-01-02
- `22:52:58` C:USDJPY     38 days in common: close within 0.5% on 100.0% (median apart 0.023%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2008-01-01
- `22:52:58` C:GBPUSD     38 days in common: close within 0.5% on 100.0% (median apart 0.024%); newest Massive 2026-11-30, FMP bank 2026-11-30, FMP back to 2007-12-19
- `22:52:58` C:USDBRL     Massive HTTP 429; FMP price bank USDBRL: 5034 rows, newest 2026-12-01
- `22:52:58` C:USDZAR     Massive HTTP 429; FMP price bank USDZAR: 5033 rows, newest 2026-12-01
- `22:52:59` C:USDCNH     Massive HTTP 429; FMP price bank USDCNH: 5032 rows, newest 2026-12-01
- `22:52:59` C:AUDUSD     Massive HTTP 429; FMP price bank AUDUSD: 5033 rows, newest 2026-12-01
- `22:52:59` C:USDCHF     Massive HTTP 429; FMP price bank USDCHF: 5033 rows, newest 2026-12-01
- `22:52:59` C:USDCLP     Massive HTTP 429; FMP price bank USDCLP: 5034 rows, newest 2026-12-01
- `22:52:59` C:USDINR     Massive HTTP 429; FMP price bank USDINR: 5034 rows, newest 2026-12-01
- `22:52:59` C:USDCAD     Massive HTTP 429; FMP price bank USDCAD: 5033 rows, newest 2026-12-01
- `22:52:59` C:NZDUSD     Massive HTTP 429; FMP price bank NZDUSD: 5032 rows, newest 2026-12-01
- `22:53:00` C:USDNOK     Massive HTTP 429; FMP price bank USDNOK: 5033 rows, newest 2026-12-01
- `22:53:00` C:EURJPY     FMP price bank has no EURJPY; Massive 38 days
- `22:53:00` C:NZDJPY     FMP price bank has no NZDJPY; Massive 38 days
- `22:53:00` C:USDKRW     38 days in common: close within 0.5% on 100.0% (median apart 0.051%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2007-12-21
- `22:53:00` C:USDTRY     38 days in common: close within 0.5% on 100.0% (median apart 0.085%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2007-12-27
- `22:53:01` C:XAUUSD     38 days in common: close within 0.5% on  89.5% (median apart 0.161%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2007-12-13
- `22:53:01` C:XAGUSD     Massive HTTP 429; FMP price bank XAGUSD: 5032 rows, newest 2026-12-01
- `22:53:01` I:SPX        Massive HTTP 403; FMP price bank ^GSPC: 5026 rows, newest 2026-12-01
- `22:53:01` I:NDX        30 days in common: close within 0.5% on 100.0% (median apart 0.000%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2006-12-07
- `22:53:01` I:VIX        Massive HTTP 403; FMP price bank ^VIX: 5026 rows, newest 2026-12-01
- `22:53:01` I:DJI        Massive HTTP 403; FMP price bank ^DJI: 5026 rows, newest 2026-12-01
- `22:53:02` I:RUT        Massive HTTP 403; FMP price bank ^RUT: 5026 rows, newest 2026-12-01
- `22:53:02` I:COMP       30 days in common: close within 0.5% on 100.0% (median apart 0.000%); newest Massive 2026-11-30, FMP bank 2026-12-01, FMP back to 2006-12-07
- `22:53:02` I:TNX        Massive HTTP 403; FMP price bank ^TNX: 5026 rows, newest 2026-12-01
- `22:53:02` I:DXY        Massive DELAYED; FMP price bank DX-Y.NYB: 5031 rows, newest 2026-11-30
- `22:53:02` coins: 0 of 9 measured; close within 0.5% on a median nan% of days
- `22:53:02` pairs: 7 of 21 measured; close within 0.5% on a median 100.0% of days
- `22:53:02` indexes: 2 of 8 measured; close within 0.5% on a median 100.0% of days
## E. what else the warehouse already holds of Massive's

- `22:53:02` the Polygon bank's datasets (32): ['_state', 'conditions', 'dividends', 'etf-global-constituents', 'etf-global-fund-flows-by-date', 'etf-global-fund-flows', 'etf-global-profiles', 'exchanges', 'grouped-crypto', 'grouped-fx', 'ipos', 'market-holidays', 'market-status-now', 'minute-bars', 'options-contracts-expired', 'options-contracts', 'related-companies', 'short-interest', 'short-volume', 'snapshot-gainers', 'snapshot-losers', 'snapshot-stocks-all', 'splits', 'ticker-details', 'ticker-events', 'ticker-types', 'tickers-crypto', 'tickers-fx', 'tickers-indices', 'tickers-otc', 'tickers-stocks-active', 'tickers-stocks-inactive']
- `22:53:02` its manifest's top level: ['bytes', 'datasets', 'datasets_declared', 'endpoints_refused', 'endpoints_served', 'engine', 'key_status', 'label', 'objects', 'pages', 'pages_bytes', 'per_dataset', 'phase', 'run', 'runs', 'skipped', 'spec_version', 'universe_counts', 'updated_at', 'version']
- `22:53:02` data/warm/polygon-full/today-manifest.json: {"engine": "justhodl-polygon-today", "version": "1.1.0", "session": "2026-12-01", "t": 1796135400, "as_of": "2026-12-01T21:40:28+00:00", "delay_minutes": 15, "generated_at": "2026-12-01T21:55:28+00:00", "n": 12650, "key": "data/warm/polygon-full/today.json.gz", "host": "https://api.massive.com", "n_tickers": 13287, "n_stale": 0, "seconds": 1.88}
- `22:53:02` data/warm/us-eod/manifest.json: {"schema": "us-eod-manifest.v1", "engine": "justhodl-us-eod", "version": "1.0.1", "generated_at": "2026-12-01T02:44:32+00:00", "newest_session": "2026-11-30"}
- `22:53:02` data/warm/polygon-full/eod/manifest.json: {"engine": "justhodl-polygon-eod", "version": "1.0.0", "updated_at": "2026-12-01T03:13:37+00:00", "phase": "STEADY", "runs": 45, "sessions_available": 1322, "sessions_folded": 1322, "sessions_pending": 0, "first_session": "2021-08-26", "last_session": "2026-11-30", "tickers": 21217, "objects": 21217, "pages": 21217, "window_start": "2021-08-26", "layout": "data/warm/polygon-full/eod/<T>.json.gz"}
- `22:53:02` ✅ the audit is read
