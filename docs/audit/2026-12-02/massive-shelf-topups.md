# Massive replacement: the shelf's three top-ups, and where the stock ratios come from (2026-12-02)

Khalid, 2026-12-02 09:32 ET: "Ticker lists, company details, the daily coin file: these answer from copies that stop
refreshing the day Massive ends. Building their refreshers is next. there has to be either free sources and cheap
sources to get these and all the stock ratios such as p/e from".

The stand-in for Massive (`aws/shared/massive_standin.py` 1.1.0, in 119 engines) answers a list of listings, a ticker's
details and the whole-market coin file of a day from the warehouse. Until today those three were only the copies the
Polygon bank made while Massive answered: a list or a details document older than 45 days is no answer, and a coin
file is not made at all for a day Massive did not file.

## 1. What was measured first (read-only ops 7159, 7160)

| Question | Answer |
|---|---|
| Does a free source list the same tickers as Massive? | Nasdaq Trader's symbol directory (already kept daily by `justhodl-us-eod`): 13,266 tickers, every one of them on Massive's list of 13,271. Its exchange letter gives Massive's exchange code on 13,266 of 13,266. |
| Can a NEW listing's type be told without Massive? | The directory's ETF flag plus words in the name give Massive's type on 95.2% of the tickers both hold. Only a ticker nobody has typed before goes through this rule. |
| Shares outstanding, stocks | The company's own filing with the SEC (kept by `justhodl-xbrl-fundamentals`; 6,040 files): within 1% of Massive's weighted count on 75% of one-class stocks with a recent filing, within 5% on 86%. Companies with several share classes: poor (within 5% on 61%). |
| Shares outstanding, FMP's file | One file of 2026-10-25, never refreshed by the FMP bank: not used. |
| Shares outstanding, funds | The funds' ledger (`justhodl-etf-assets`, 6,357 funds, daily): median 0.5% from Massive's count; 251 funds more than 10% away (another basis). |
| Coins | The FMP price bank does not keep the large coins. FMP quotes 312 of the 358 coins Massive files against the dollar. FMP's "volume" of a coin is DOLLARS traded worldwide (about 5 to 13 times Massive's own dollars), never a count of coins. Massive stamps a day's row at the day's last millisecond. |
| An exchange's own free feed for coins? | Coinbase's Market Data Terms of Use allow internal use only: no showing or passing on of the data, or of anything derived from it, without written consent. Not built on. |

## 2. What was built

### justhodl-reference-shelf 1.0.0 (new; reads the bucket only; daily 04:20 UTC)

- **The list** `data/warm/massive-standin/tickers-stocks-active/latest.json.gz`: Massive's own rows while Massive
  feeds the Polygon bank. Once the bank's list has gone unwritten three days, the directory says who is listed; a
  ticker keeps the row Massive last gave it, a new listing gets a row from the directory, a delisted one drops out.
- **Details** `data/warm/massive-standin/ticker-details/<T>.json.gz`: Massive's last document with its share counts
  brought to today: splits applied (the banks' monthly split files), and a NEWER count taken from the company's own
  SEC filing (a stock) or the funds' ledger (a fund) when it is within a tenth of the kept one. A count further away
  is held, and Massive's stays. A count Massive read later always wins, and the difference is tallied in the manifest.
- No identifier (CIK, FIGI) is kept. A document is written again within 30 days so it never reaches the 45-day limit.
- A short list, an old directory, or too few of Massive's documents read: nothing is written in their place.

Dry run (ops 7161), then first light (ops 7162: ONE run by hand, 2026-12-02 15:35:31 UTC, 135 s): 13,271 list rows and
13,271 details documents; no identifier field in any of them; the stand-in's answers from the shelf equal Massive's
live answers on 8 of 8 tickers (plain fields equal; stock share counts identical; fund counts 0.2 to 0.4% apart,
the ledger being a day newer); the list of depositary receipts the same 379 in the same order; a stranger refused
(HTTP 403) on four objects. Rehearsed as if Massive had stopped: 13,266 tickers, 5 gone, none new.

### justhodl-exchange-bars 1.1.0 (the coins bank; daily 00:20 UTC; asks FMP, the subscription already paid)

- Keeps the daily history of every coin in Massive's own newest day files (358; a coin's first fill is one request),
  beside the nine named coins and three crosses it kept before.
- Builds the whole-market coin file of a day from those histories, in Massive's row shape (`v` = FMP's dollars / close):
  `_built/grouped-crypto/<Y>/<date>.json.gz` every day beside Massive's own, and
  `grouped-crypto/<Y>/<date>.json.gz` - the one the stand-in reads - ONLY once Massive's own file has been missing two
  days running. While Massive files the day, Massive's file is the answer.

Dry run (ops 7161, the 40 most traded coins): 37 coins built beside Massive's file of 2026-12-01, the close within 1%
on 36, every stamp equal. Its first run of 1.1.0 is its own of 2026-12-03 00:20 UTC (ops 7153 checks it).

**One difference to know:** the crypto 200-day radar keeps coins with at least $3M traded. On Massive's volume that is
33 coins; on FMP's worldwide volume it will be up to its cap of 150.

## 3. The stock ratios (P/E and the rest)

Not a Massive dependency. Counted in the code: FMP's ratios and key-metrics are asked by 44 and 32 engines, Finviz by
46, Yahoo by 29; Massive's financials by 2 (earnings-tracker, financial-secretary). The FMP bank keeps no ratios.

Free route, measured (ops 7164, 45 companies, a first rough pass from the raw SEC facts the warehouse keeps, the price
bank's close and the details document's share count, beside FMP's ratios-ttm):

| Ratio | Both give one | Within 5% | Within 10% | Median apart |
|---|---|---|---|---|
| P/E | 33 | 19 | 26 | 3.5% |
| P/S | 37 | 30 | 33 | 1.7% |
| P/B | 40 | 25 | 30 | 3.2% |
| ROE | 29 | 12 | 20 | 6.7% |

What separates them: the warehouse's copy of a company's filings is weeks old for many companies (NVDA, AMZN and KO
were a quarter behind), a few companies use other tags (XOM), and ROE is defined differently. A ratios bank from SEC
filings is feasible and free; it is not built.

## 4. Requests made of providers today for this work

FMP: 1 (ops 7160) + 37 (ops 7161) + 90 (ops 7164), all light. Massive: 9 (ops 7161) + 9 (ops 7162) reference
requests. One engine run by hand: `justhodl-reference-shelf`, 15:35:31 UTC (its first light).

## 5. Still open

- Options chains (set aside by Khalid), unadjusted bars, news, the 13 engines without the shim, the bank engines
  themselves, a full day with Massive switched off (needs Khalid's day).
- New coins after Massive stops do not join the coin universe by themselves.
- Eight engines call Coinbase's or Kraken's public feeds; Coinbase's terms (above) apply to them too.
