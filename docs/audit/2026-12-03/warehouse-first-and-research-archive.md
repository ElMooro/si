# The rewire: the warehouse first, and the research archive's second provider - 2026-12-03 (UTC)

Khalid, 2026-12-02 17:55 CT: "Now rewire the engines to the new sources instead of massive and keep working so that
we can cancel massive subscription as soon as you are done".

## 1. The warehouse first (stand-in 1.5.0, fleet deploy #6, pushed 00:19 UTC, 2c44ad5d)

Until now an engine's Massive request went to Massive, and the warehouse answered only after a refusal (mode `auto`).
Mode `first` turns that round: the warehouse answers what it holds and Massive is asked only for the rest.

- The switch is one object, `data/warm/polygon-full/_switch.json`. `{"massive": "first", "only": [functions]}` is for
  the functions named; without `only` it is every engine. `{"massive": "auto"}` is the way back (ops 7182). Engines
  read it at most every five minutes.
- Each kind of request an engine still sends on is logged once per container by its path alone:
  `[massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/range/4/hour/<day>/<day> - Massive asked`.
  ops 7139 section 3b reads those lines: it is the list of what the account's end would take away.
- Rehearsal ops 7180 (runner, real network, 24 kinds of request, each asked once):

| answered by the warehouse, Massive not asked (17) | still Massive's (7) |
|---|---|
| a stock's daily bars, previous close, bars as traded, monthly bars; the whole market's day; a stock's snapshot; currency, coin and index bars; the coins' whole-market day; the list of stocks; a company's details; dividends; splits; related companies; the newest news; one ticker's news | five-minute bars, weekly bars (no engine asks them), an option chain, option contracts, ETF Global fund flows, the IPO calendar (no engine asks it), a ticker nobody keeps |

- ops 7181 (APPLY, once): the switch to `first` for a first group of twenty engines. ops 7183 lays each of their
  documents written after the switch beside the last one written before it (the bucket keeps versions).

## 2. What still needs Massive in the fleet (ops 7184-7186, read-only)

| what | who | state |
|---|---|---|
| options | 11 live engines | set aside by Khalid |
| ETF Global | 5 engines + the universe | waits on ETF Global's approval of the three Data Exchange requests; issuers' files and FMP net assets cover part |
| 4-hour bars | justhodl-katlin's entry lane (its shortlist, 70 days) | FMP answers 4-hour bars with our key (regular session only); not rewired yet |
| 1-minute bars | justhodl-tape-truth | the engine has not run since 2026-08-18: nothing to rewire |
| IPO calendar | nobody (the secretary's address is built and never asked) | nothing to do; the FMP bank keeps `ipos-calendar/<month>` anyway |
| financials | earnings-tracker, financial-secretary | Massive already answers 404 |
| Benzinga | benzinga-earnings, estimate-revisions | Massive already refuses |
| the chart's proxy (the Worker) | /stream, /quotes, /ohlc, /poly | left in auto on purpose: it turns to FMP by itself at the first refusal (rehearsed 2026-12-02); `first` there would take the trades outside the regular session off the chart while Massive is still paid for |
| the banks | polygon-full 02:29 UTC, us-eod 02:44 UTC (writes its own day file where Massive's is missing), polygon-today (FMP rung), tv-bars (warehouse first), exchange-bars, reference-shelf | each takes over by itself; a day with the banks refused has not been lived yet |

Engines with no stand-in in them that do ask Massive: narrative-density-tracker (news), symdir (the ticker list),
signal-logger (previous close; has an FMP fallback), liquidity-inflection (daily bars; its own test fails on a clean
tree), katlin (coin bars, splits, the 4-hour lane), polygon-daily-snapshot (files the raw snapshot), fleet-monitor
(a health ping).

## 3. The research archive (the daily report), deployed to seven engines 01:08 UTC (64009839)

The daily report retains each provider answer as an original (`data/evidence/<provider>/<request>/<sha>.bin.gz`) and
publishes rows only from originals; four sector engines and the price engine replay them with the same compiler.
The provider name `polygon` was fixed in that compiler, so the day Massive ends every stock would have read HTTP_403.

- `aws/shared/daily_market_model.py`: an equity original comes from `polygon` or `warehouse`, each under its own
  name. A warehouse answer says so in its bytes (`stand_in`); the compiler refuses it under Polygon's name and refuses
  Polygon's bytes under the warehouse's. A Polygon row is byte for byte what it was (old and new compiler compared).
  A warehouse row words `price_kind`, `identity_scope` and `adjustment` as its own; no field is added.
- `daily_market_store.py`: Polygon first while the switch says auto, the warehouse after HTTP 401 / 402 / 403; the
  warehouse first when the switch says `first` or `off` for this engine. The warehouse's answer is
  `massive_standin.stand_in()` for the same request, retained under `data/evidence/warehouse/`, with the price bank's
  own file as its address. An answer whose newest bar is the forming bar is not retained (not a completed day).
  A failure that is not a refusal stays a failure.
- `aws/shared/sector_market_replay.py`: `original()` accepts either provider by the same rule.

Rehearsal ops 7187 (runner, the report's own 198 stocks, every original kept in memory, twice clean):

| | retained | compiled | Massive asked |
|---|---|---|---|
| A  Massive answers | 198 polygon | 197 (SQ is invalid today already: a renamed ticker) | 198 |
| B  Massive refuses | 197 warehouse | 197 | 198 (each refused) |
| C  the warehouse first | 197 warehouse + 1 polygon | 197 | 1 |

A beside B: the same session on 197 of 197; the same close (0.1%) and the same changes (0.15 points) on 193.
The four apart (ops 7188):

| stock | what differs | why |
|---|---|---|
| FDX | changes that reach back before 2026-06-01, by up to 28.5 points | FMP's history is adjusted for the spin-off (x 0.8052); Massive's is not |
| HON | changes that reach back before 2026-06-29, by up to 5.7 points | Massive's history is adjusted for the spin-off (x 1/1.0488); FMP's is not |
| CMCSA | 18 sessions, 2025-12-08 to 2026-01-02, 6.3% lower in FMP's file | FMP's file only; both agree before and after |
| BRK.B | the newest close, 574.46 against 573.72 | the price bank's newest row for that name; earlier sessions agree |

Volume, warehouse over Massive: median 0.998. A day's originals: 197 objects, 1.2 MB compressed.

Deploy window: the sector engines require the report's compiler to be their own, so the seven engines went out
together between the last sector run (23:37 UTC) and the report's next run (13:00 UTC).

## 4. The guard for evidence lanes (stand-in 1.6.0, fleet deploy #7, pushed 01:52 UTC, success 02:51 UTC)

Two more engines retain Polygon's answer as Polygon's own bytes and ask with the key in the address while carrying the
stand-in: the price engine (justhodl-tradingview, `price_io.py`) and justhodl-prospective-evaluator. At a refusal, or
in mode `first`, the warehouse's answer would have been retained under Polygon's name. Nothing was ever filed that way
(Massive has refused nothing). A request sent under one of three User-Agents (`EVIDENCE_AGENTS`) is now left to Massive
in every engine and every mode (proven on the real network, ops 7180). The switch takes `"except": [functions]`.
The news tracker engine carries the fleet's block. ops 7172 and 7139 after the deploy: clean, 120 of 120.

## 5. Coin volume (ops 7189-7193; justhodl-exchange-bars 1.2.0; stand-in 1.7.0, fleet deploy #8, pushed 03:10 UTC)

| measured | |
|---|---|
| the warehouse's coin volume (FMP's dollars traded worldwide / the close) over Massive's (its venues) | 31 times at the median of 307 coins; 1.3 to 399 times for the middle 80% |
| a factor per coin fitted on the older days, tried on the newest seven | 0.998 at the median; within half to double on 263 of 307; outside a third to triple on 22 (venue changes: HYPE, MLN, WELL) |
| the stand-in with the factors, beside Massive's own day files (ops 7193, 68 coins) | 1.006 at the median; 66 within half to double; 25.8 times without the factor |

Why it matters: an engine that keeps its own coin series and adds a day at a time would have shown the change of
source as a volume spike on every coin. justhodl-bottom is such an engine and carries the stand-in; justhodl-katlin is
one too and does not carry it yet. The coin bank measures each coin's factor while Massive's own files are there
(median of up to 28 common days) and keeps them in `data/warm/massive-standin/_index/coin-volume-scale.json.gz`; the
factors stand when Massive's files stop. The stand-in multiplies and says so (`stand_in.volume`).

Also found: the buy desk's coin lane fails TODAY with Massive on - 88 of 93 coins answer "HTTP Error 429" (Massive's
coin access is the free tier, five requests a minute). Its 4-hour lane works (69 of 70 names).

Sizes of the other lanes (ops 7189): the price engine resolves 168 of 11,097 rows through Polygon; the prospective
evaluator asks 30 requests a run.

Still to do before the account can end: widen the switch to every engine (with justhodl-bottom left out until the
factor table exists); justhodl-katlin (the fleet's block, 4-hour bars from FMP, the splits list from the warehouse);
a named warehouse provider for the price engine and the prospective evaluator; a day with the banks refused.

## 6. The buy desk (justhodl-katlin) and the recent-splits list (deployed 05:07 UTC, cc630fe2)

The buy desk asks Massive for three things the warehouse's stand-in did not give: its coins' daily bars (88 of 93
answer HTTP 429 today), the whole market's splits since a date (to rebase its own bars), and 4-hour bars for its
shortlist of 70 names.

- `justhodl-actions-index` 1.1.0 also writes `data/warm/massive-standin/splits-recent/latest.json.gz`: every listed
  ticker's splits of the last 500 days in Massive's field names, from the rows it already keeps per ticker (Massive's
  own while it feeds the bank, FMP's calendar after). Laid beside Massive's own answer to the engine's request
  (ops 7194): the same split on 357 of 357 listed tickers.
- `justhodl-katlin` starts through `source/new_sources_door.py`. Its own file is compared function by function with
  a legacy copy by another lane's test, so it is not edited: the door replaces the two names the engine looks up.
  The splits list has the warehouse's list as a second source; the 4-hour lane has FMP's bars (a stock's are the
  regular session's, two a day - a standard 4h chart; Massive's also carry the thin bars before and after the
  session). The order follows the fleet's switch. FMP gave 97 bars a name for 70 days; the session's last close within
  1% of Massive's on 6 of 7 names (ops 7194).
- The coin lane needs no code: with the stand-in in place and the switch on `first`, the coins come from the warehouse
  at the level of Massive's venues. The buy desk and the bottom desk join the switch only after the coin factors are
  verified (ops 7192).
- The release of a governed engine validates its candidate by running it: the buy desk ran once more at 05:04 UTC
  (184 s). In that run FMP filled the one name Massive had no 4-hour bars for (70 of 70).
