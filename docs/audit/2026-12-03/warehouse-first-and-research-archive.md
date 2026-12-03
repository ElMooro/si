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
