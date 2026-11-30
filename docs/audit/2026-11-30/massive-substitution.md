# Replacing Massive (Polygon) before the account closes

Khalid, 2026-11-29 19:38 ET: "the next big thing i want you to work on and its extremely important. i want you to
substitute the data i get from massive with free data source ( as much as you can) bcs they are about to cancel my
account".

Massive is Polygon.io under its new name (since 2025-10-30). This record holds the audit, what each stand-in measured
against Massive's own figures while the account still answered, the order of the work and its state.

## What depends on Massive (ops 7067, read-only, 2026-11-30 00:46 UTC)

- The plan: Stocks (15 minutes delayed, five years of history), Options, Futures Basic, ETF Global. It answered 20
  of 23 families asked that night; refused: history older than five years, indices, last trade.
- 138 functions' code asks Massive (137 alive); 89 of them go through the warehouse-first shim
  `aws/shared/polygon_bankfirst.py`. By family: one ticker's bars 98, crypto and currency bars 39, the whole-market
  daily file 18, the delayed snapshot 10, options chains 10, tickers and details 9, ETF Global 6, splits and
  dividends 4, news 3. The Worker (`cloudflare/workers/justhodl-data-proxy`) asks it for `/quotes` and `/ohlc`.
- The warehouse holds 12.3 GB / 376,000 objects of it: 1,321 whole-market sessions (2021-08-26 on) under
  `data/warm/polygon-full/grouped/`, 21,217 per-ticker files under `polygon-full/eod/`, the forming-bar file, and the
  Polygon bank's 32 datasets (minute bars, ETF Global constituents / flows / profiles, short interest and volume,
  splits, dividends, ticker details, option contracts).

## Stand-ins, measured (ops 7068, read-only)

| What Massive gives | Stand-in | Measured |
|---|---|---|
| Whole-market daily file | FMP `/stable/eod-bulk?date=` (one request, 4 MB) | 98.3-98.5% of names, 99.87-99.92% of dollars traded; close within 0.1% on 98.7-99.0%; volume ratio 1.000; no VWAP, no trade count |
| One ticker's history | the bank, then FMP per name | FMP answers back to 1993 |
| Delayed snapshot, forming bar | FMP `/stable/batch-exchange-quote` for NASDAQ, NYSE, AMEX (1.9 MB) | 85.6% of names so far (Cboe-listed funds not asked yet) |
| Intraday bars | FMP 1min / 5min / 1hour per name | answer |
| Options chains | Cboe delayed chains (a browser's headers needed) | 250 of 250 SPY contracts, open interest identical; bid, ask, IV, greeks |
| Short interest, short volume | FINRA's files | 12,523 symbols in the daily short-sale file |
| Tickers and types | Nasdaq Trader symbol directory | 13,309 rows; its CQS Symbol is the warehouse's spelling |
| Splits, dividends, holidays, news | FMP | answer |
| Crypto, currencies | Coinbase, Kraken, ECB / Frankfurter | answer |
| ETF flows, holdings, profiles | issuers' daily files, SEC N-PORT | partial; not measured yet |

Not usable: Stooq (a challenge page), Yahoo (429), Binance (451), the EODHD key held (401), Alpha Vantage (25 calls
a day), Nasdaq's stock screener (its last sale did not match Massive's close). Alpaca's free plan would be the one
free like-for-like for prices and delayed quotes; it needs an account.

FMP lacks about 200 of Massive's names a day (1.7% of names, 0.1% of dollars): preferreds, and a few common names
whose FMP history is stale (Energy Transfer, Dillard's, CECO, ANSYS on 2026-11-27).

## Order of the work

1. The whole-market daily file: `justhodl-us-eod` (below).
2. The shim's second rung: FMP per name instead of a live Massive call; the whole-market address answered from the
   bank.
3. The forming bar, and the Worker's `/quotes` and `/ohlc`.
4. Options chains from Cboe.
5. The Polygon bank's datasets: FINRA, Nasdaq Trader, FMP calendars.
6. ETF Global from issuers' files and SEC N-PORT.
7. Crypto, currencies, news, futures.

## 1. justhodl-us-eod (2026-11-30)

- `aws/lambdas/justhodl-us-eod` (`ue_build.py` pure, `lambda_function.py`; 1024 MB, 300 s; Scheduler
  `justhodl-us-eod-daily` `cron(44 2 * * ? *)` UTC: after `justhodl-polygon-full` 02:29, before the per-ticker fold
  03:10). Once a day it asks FMP for the whole-market file of each of the last four sessions it has not built (at
  most three a run, 61 s apart), keeps the file as it came, builds the session for the US-listed tickers (Nasdaq
  Trader's directory) in Massive's envelope, measures it against Massive's file of the same day, and writes it at
  Massive's key ONLY where Massive's file is missing. It never replaces a file that is there.
- Keys: `data/warm/us-eod/fmp-eod-bulk/<year>/<date>.csv.gz`, `grouped/<year>/<date>.json.gz`,
  `universe/latest.txt.gz`, `manifest.json`, `_state/state.json.gz`; and, as a stand-in only,
  `data/warm/polygon-full/grouped/<year>/<date>.json.gz` (object metadata `stand-in: fmp-eod-bulk`, a `stand_in`
  block in the document).
- Not a session, never written: fewer than 8,000 names, under 85% of the session before, fewer than six names in
  ten traded, or more than half the names repeating the session before.
- Dry run on the runner (ops 7069, twice, 12 checks, 0 failed): three sessions built and measured as in the table;
  Thanksgiving gave no session; with Massive's newest file hidden the session was written in its place and the
  per-ticker fold's own code read it (12,556 tickers; SPY's prices identical to Massive's).
- Tests: `aws/lambdas/justhodl-us-eod/tests/run_tests.py` (10), `tests/deployment/test_us_eod.py` (4).
- Taking it back: disable the schedule `justhodl-us-eod-daily`; the engine's own folder `data/warm/us-eod/` can stay.
  A session it wrote in Massive's folder carries the metadata `stand-in` and can be told apart.

## Open

- When the account ends and why (asked 2026-11-30). If the reason is showing the data publicly, free sources carry
  the same rule.
- A free Alpaca account as a second source for prices and delayed quotes (asked 2026-11-30).
