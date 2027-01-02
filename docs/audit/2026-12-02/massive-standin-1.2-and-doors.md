# Stand-in 1.2.0 and the door - 2026-12-02

Khalid, 2026-12-01: "Keep finishing the work to cover all massive". 2026-12-02: "Massive will be switched off as soon as
we are done building out system".

## 1. What still asked Massive without the stand-in (audit, afternoon UTC)

135 engines name a Massive host; 106 carried the stand-in. Of the other 29, the ones that really ask:

| engine | asks | when Massive refuses | decision |
|---|---|---|---|
| daily-report-v3 | a year of days and months per ticker; its research lane files the answers as evidence | the report loses its stocks | door; the evidence requests are left to Massive |
| ai-chat | a stock's snapshot, previous close | no quote in the chat | door |
| accumulation-radar, tape-reader | the whole-market day file | empty | door |
| stock-analyzer | daily bars, news | no bars | door (bars) |
| symbol-dictionary | details by ticker | stale | door |
| financial-secretary | snapshots, bars, news, the IPO calendar | - | no door: its `config.json` and its file are both held by another lane's ledger |
| portfolio-snapshot | previous close, filed with `endpoint_origin` | prices unavailable | no door: evidence; needs a named warehouse origin in its own lane |
| polygon-daily-snapshot | the whole-market file, filed as a raw "polygon" snapshot | stops | no door: evidence; readers are brief_compiler and symdir |
| katlin | coin bars into a bank of its own, the splits list | says "degraded" by itself | no door |
| signal-logger | previous close | falls back to FMP | none needed |
| liquidity-inflection | daily bars | partial | cannot deploy: its own test fails on a clean tree |
| symdir | ticker lists | - | left: it decides the chart's routing |
| options-flow-scanner | option contracts | - | options are set aside |
| narrative-density-tracker | news | - | news is not stood in |

## 2. Stand-in 1.2.0 (`aws/shared/massive_standin.py`)

- **Bars as traded** (`adjusted=false`, daily): the price bank's split-adjusted rows multiplied back by the splits executed
  after each day (volume divided), when the ticker's whole split history is on the shelf (`splits/<T>.json.gz`, the
  actions index). corporate-actions asks one such day per dividend; a refusal there was read as "the plan's history ends
  here".
- **Monthly bars** (`range/1/month`): a month is its days put together, on Massive's stamps (the first of the month,
  midnight New York), the window widened to whole months as Massive's is.
- **A coin's `v` is coins** (the sources keep dollars traded): dollars / close.
- **`install(leave=...)`**, `evidence_request`, `LEAVE_IN`: requests the stand-in never touches.

Rehearsal ops 7171 (read-only, on the runner, 29 small questions to Massive): 10 of 10 days as traded equal Massive's
(NVDA, WMT, CMG, AVGO, NFLX before their splits); months sit on Massive's stamps with its prices on 59/59, 59/59 and
58/59 finished months, the all-time high the same; Massive's plan keeps 61 months, the warehouse 241. A coin's volume
is 22 to 33 times Massive's count (worldwide trading against Massive's venues): the unit is right, the level is not
Massive's.

## 3. The door

`aws/lambdas/<engine>/source/massive_door.py`, byte for byte the same in accumulation-radar, ai-chat, daily-report-v3,
stock-analyzer, symbol-dictionary and tape-reader; `config.json`: `"handler": "massive_door.lambda_handler"`,
`"update_handler": true` (tape-reader had no `config.json`: it holds only these two lines). The engines' own files are
not edited. `tests/deployment/test_massive_door.py` names the engines with a door and those without, with the reason.

## 4. What the plan answers today (ops 7173, read-only, 14 questions)

Answered: news, the IPO calendar, ETF Global (constituents, fund flows), the one-call snapshot, options.
Already refused or gone: Benzinga (earnings, ratings, guidance - `data/benzinga-earnings.json` says EXPIRED,
`data/estimate-revisions.json` was last written 53 days ago), bid-and-ask quotes, index bars, financial statements.

## 5. Still on Massive after this

| piece | state |
|---|---|
| news | 4 engines; not stood in (FMP's news is the candidate) |
| the evidence lanes | portfolio-snapshot, the daily report's research archive, polygon-daily-snapshot: a named warehouse origin in their own lanes |
| financial-secretary | no door (ledger); snapshots, bars, news, the IPO calendar |
| the one-call snapshot | trade-ticket-monitor; a rung not built |
| katlin's coin lane, liquidity-inflection, symdir | as in the table above |
| ETF Global | waiting for the entitlement |
| options | set aside by Khalid 2026-12-01 |
| the banks themselves | polygon-bank, polygon-full, polygon-today's Massive rung |

Suites: deployment 1,439; node 5,474. Next free op: 7174.
