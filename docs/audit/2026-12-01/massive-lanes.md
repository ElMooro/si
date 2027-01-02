# Replacing Massive — the lanes after the ETF lane (2026-12-01)

Khalid, 2026-12-01 11:01 ET: "Keep adding the other data source so we cover as much of the massive data as possible".

## Where each family of Massive's data comes from now

| What | Until now | Now, with Massive answering | The day Massive stops |
|---|---|---|---|
| Whole-market daily file (every US stock and ETF, one file a session) | Massive | Massive's own file; FMP's whole-market file is kept beside it (justhodl-us-eod, 02:44 UTC) | the FMP stand-in is written at Massive's key: 98.2-98.5% of names, 99.84-99.92% of dollars |
| The chart's daily candles (292 US names in the TradingView bank) | Massive, asked each evening | the warehouse's file for any session it holds; Massive only for tonight's | the stand-in's file, one evening later; no bank gets a hole (justhodl-tv-bars v1.4) |
| Today's forming bar (every US stock and ETF, every five minutes) | Massive's snapshot, 15 minutes delayed | the same | FMP's four whole-exchange quote files, real time: 95.7% of names, 99.85% of dollars (justhodl-polygon-today 1.1.0) |
| ETF list, holdings, flows | ETF Global through Massive | issuers' own files for 48% of ETF dollars (871 funds, $7.64tn); ETF Global for the rest | see docs/audit/2026-11-30/etf-without-massive.md |

## Still on Massive

- The Worker's `/quotes` and `/ohlc` (its own key; live calls for a name with no bank file and for intraday candles).
- The warehouse-first shim's live fall-through (`aws/shared/polygon_bankfirst.py`, about 290 importers): the
  place to answer per-ticker bars from FMP's per-name bank, the whole-market file from the warehouse and the
  snapshot from `today.json.gz` in one fleet deploy.
- Options chains: ten engines call `/v3/snapshot/options/<symbol>` themselves. Stand-in: Cboe's delayed chains
  (measured 2026-11-30: SPY 12,982 contracts with bid, ask, greeks, open interest) kept in a bank of our own.
- The Polygon bank's datasets (short interest and volume, splits, dividends, ticker details, minute bars),
  crypto and currency bars, news, futures.

## Proof

- ops 7071 (read-only): the stand-in's first run on a new session. ops 7129, 7130 (read-only rehearsals with the
  engines' own code, writes kept in memory). ops 7131 (read-only): both lanes' own runs after the deploys.
- Engine tests: tv-bars 22, polygon-today 6. Suites: deployment 1,380, node 5,459.
