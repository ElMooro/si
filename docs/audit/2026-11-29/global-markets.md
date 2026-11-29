# Global Markets 2.0 (2026-11-29)

Khalid, 2026-11-28 21:28 ET: "build an engine that track different global stock market performances and their bonds
also. and identify the catalyst behind the boom or dump and the major stocks leading the boom or the bust. cover as
many countries as possible and also display a global map visual that shows every stock market performace, bond market,
sovereign cds, sovereign ciss . call it global markets".

## What stood (ops 7030, 7031: read-only audits)

- `justhodl-global-markets` 1.0.0 already existed: fifteen region and country funds, a price provider asked on every
  run, one document `data/global-markets.json` (six readers: `justhodl-regime-composite`,
  `justhodl-morning-intelligence`, `justhodl-ai-chat`, `global-macro.html`, `global/`, `composite/`), a Telegram
  message on a regime change. It had no page of its own.
- The warehouse already held everything a desk needs: 391 indexes and every currency in the FMP price bank, every
  US-listed country fund in the Polygon end-of-day bank, the whole-market company profile file banked daily since
  2026-10-24 (96,018 symbols, 108 countries), daily official 10-year yields, the sovereign world table kept day by day
  since 2026-09-26, the CDS desk's sovereign prints, the ECB's SovCISS and CISS, the economic calendar and headlines.
- Found in the banks and worked around, not changed: `^MERV` stale since 2026-10-16; the `FM` fund ended 2025-01-06;
  the profile file carries Berkshire's market value a thousand times too large; the whole-market end-of-day files
  (`fmp-bank/eod-bulk`) reach only 2001-10; the economic calendar holds 2013-2017 and the last two months.

## What was built

Engine `justhodl-global-markets` 2.0.0 (1024 MB, 300 s, Scheduler `global-markets-sched` `cron(46 23 ? * * *)`,
about 40 s a run). It reads the site's bucket only (`gm_warehouse.py` lists every key) and asks no provider.

| Module | What it holds |
|---|---|
| `gm_universe.py` | 51 countries: index, fund, home exchanges, currency, the words that name it in a headline; the first engine's fifteen funds |
| `gm_math.py` | windows by the calendar, dollars, the state rule, weekly beta |
| `gm_warehouse.py` | the readers; a fund's recorded splits carried; today's forming bar |
| `gm_leaders.py` | a market's 60 largest home-listed companies, weight x move, sectors |
| `gm_catalysts.py` | what stood beside a move, each with a strength 0 to 1 |
| `gm_desk.py` | the desk document and one document per country |
| `gm_legacy.py` | the first engine's document, its `composite_analysis` line for line |

Published: `data/global-markets-desk.json` (65 countries; 51 with a stock market: 36 by their own index turned into
dollars day by day, 11 by a US-listed fund, 4 by their listed companies; 44 yields; 60 sovereign CDS; 11 SovCISS and
6 ended; 13 CISS), `data/global-markets/<ISO3>.json` (written only when changed; hashes in
`data/global-markets/state.json`), and `data/global-markets.json` key for key as before, with a `desk` pointer.

Rules, all printed on the page: windows by the calendar (anchor at most ten days before the day asked for); Booming =
up over a month and over three, up 5% in a month or 10% in three, above its 50- and 200-day averages, within 5% of its
52-week high, in dollars; Dumping = the mirror, 10% or more under the high; a series ten days behind the newest close
is left out and named; a one-day move over 35% in a series means it is not rated; a basket under ten companies is
shown and not read as what moved the market.

Page `global-markets.html` + `jh-global-markets.js` (`jh-reskin-skip`; outlines from `/assets/cds-world.json`): the
map with four layers (stocks, bonds, sovereign CDS, sovereign CISS), seven windows, dollars or own currency, five
views; a sheet per country; booming and dumping with the reason; regions; every country in a table. Chart: button
`btn-gm` "Global markets" right after COT, workspace entry `globalmkts`, cache tag `&gm=20261129`, ledger layer
`peelGlobalMarkets*` peeled first inside `peelCotName*` and `peelEvaButtonsRail`.

## Proof

- ops 7032 dry run on the runner against the live warehouse, twice, 0 failed: the first document rebuilt from the
  warehouse equals the live one within 0.01 point on every return; an index in dollars against the country's own fund,
  median gap 1.07 points; the baskets against their indexes, median gap 0.35.
- ops 7033 go-live 2026-11-29 03:38-03:39 UTC, 0 failed: the deployed zip read, the schedule moved from 07:15 to
  23:46 UTC through `cadence_apply` (backup in the private bucket), one run by hand at 03:39:10 UTC (quiet, 40 s).
- ops 7034 live proof in a real browser; ops 7035 reads the engine's own runs (read-only).

## Traps

1. A push that shrinks a handler by half fails the `Guard lambda stubs` check unless a commit in the push says
   `[shrink-ok]`; a rewrite into modules needs it on its first commit.
2. `Detect changed Lambdas` on a push sees only that push's range: a held-back engine deploys with the next push that
   touches its folder (its `config.json` is enough).
3. The profile file's `price` is in pence, cents or agorot on LSE, JNB and TLV, its `marketCap` in whole currency.
4. A market value in the profile file can be wrong by a factor of a thousand: a basket weighted by it needs a ceiling.
5. `"rising".includes("isin")`: a test for identifier fields must look for the quoted key.
6. The Write tool stores `·`-style escapes as the characters themselves: a later byte-exact patch must use them.
7. A grid column does not shrink below its content unless its items have `min-width:0`; a table in a scroll box still
   widens its grid parent without it. The phone check must be run with a sheet open.
8. A US-listed country fund's "last session" spans a US holiday; the local index's does not. Both are shown.

## Take-back

Engine: `git checkout 502ae4ba -- aws/lambdas/justhodl-global-markets` and deploy; the schedule back with
`cadence_apply` (before/after swapped) and the manifest line. Pages: `git checkout 502ae4ba -- chart.html
jh-chart-engine.js jh-chart-tvrail.js` and remove `global-markets.html`, `jh-global-markets.js`.
