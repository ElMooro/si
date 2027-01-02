# The chart's proxy and Massive's smaller pieces (2026-12-02)

Khalid, 2026-12-01 19:54 CT: "Dont worry about options right now. Keep finishing the work to cover all massive".
Continues `docs/audit/2026-12-01/massive-fleet-lane.md`.

## 1. The chart's proxy (the Worker) - live

`cloudflare/workers/justhodl-data-proxy/src/massive-standin.js` + eleven ledgered hunks in `index.js`
(`tests/fixtures/worker-massive-standin/transition.json`). Massive is asked first; only on HTTP 401 / 402 / 403 does
FMP answer the same request in Massive's shape.

| route | what answers on a refusal |
|---|---|
| `/stream`, `/quotes` | FMP `batch-quote`, mapped to Massive's snapshot fields |
| `/ohlc` | day / week / month from `historical-price-eod/full`; minute and hour from `historical-chart/<interval>`, New York's clock, paged; a multiple is formed from the base interval. Source label `polygon stand-in: fmp (warehouse empty)` |
| `/poly/ref`, `/poly/tech` | news, dividends, splits, a name's details (named fields only: no identifier, no logo), related names (US listings), single snapshot; RSI / SMA / EMA / MACD worked from daily bars |
| not stood in | short interest, options, contracts, ETF Global, events, VWAP |

Rehearsal door: `?rehearse=<sha256("massive-off:" + the FMP key)>` makes ONE request behave as if Massive were off.
No binding was added (the Worker's configuration is a reviewed baseline). The proof is never printed or logged.

Live proof (real browser on chart.html, pictures looked at):

| run | what it showed |
|---|---|
| ops 7145 02:45 UTC | every answer from the stand-in; 5m and 1h candles drew; the legend said **Volume Unavailable** |
| fix 6acf4353 | the chart reads volume only from a source it knows (`volumeCodec`: warehouse, yahoo, polygon, forming-session); the stand-in's label now begins `polygon stand-in:` |
| ops 7145 02:52, ops 7142 02:54 | volume drew - but the plain look was handed the rehearsal's answers (1h bars, panels, indicators) |
| cause | the Worker's cache keys leave the query out (`quotes.cache` 30 s, `poly.cache` 120 s, `ohlc.cache` 60 / 120 / 300 s): the rehearsal's answers sat on the visitors' shelf until they expired |
| fix cf68954e | while Massive is switched off the three keys carry `massive-off/`; a refusal by Massive itself stays on the ordinary shelf |
| ops 7145 03:15, ops 7142 03:17 | rehearsal: all stand-in, legend `Volume 2.21M` / `Volume 4.39M`; plain look two minutes later: all Massive |

Known differences of the stand-in: no pre-market or after-hours candles (FMP's intraday bars are the regular session);
hourly candles start on the half hour (9:30 New York) where Massive's start on the hour; bars carry no vw.

A defect on Massive's own path, seen in the pictures and mended (119cab35): the chart's 1h view ended on 2025-03-12.
`/ohlc` asked a window oldest-first with `limit=50000`, and Massive counts that limit in BASE bars (the minutes under an
hour bar), so a long window was cut at the old end - 1h ended 629 days before today, 4h 630, 30m 260 (ops 7149,
read-only). `massiveBars` now asks bars finer than a day newest-first and turns the answer round; the oldest bar of a
cut answer is left out. Live look ops 7142 at 03:56 UTC: the 1h view holds 965 bars, the newest of 2026-12-02 00:00 UTC;
a check now fails the look when the newest candle of a timeframe is more than six days old.

## 2. The fleet stand-in 1.1.0 - reference rungs

`aws/shared/massive_standin.py`. Every answer is read from the bucket; no provider is asked.

| request | answered from |
|---|---|
| `/v3/reference/tickers?market=...` | the banked list (`tickers-stocks-active`, `-crypto`, `-fx`, `-indices` `/latest`), filters `type`, `exchange`, `ticker` ranges, `order`, `limit`; paged with its own `cursor` on the host that was asked |
| `/v3/reference/tickers/<T>` | the banked details; `market_cap` worked again as banked share count x the newest close (only where Massive gives one: a fund has none) |
| `/v1/related-companies/<T>` | the banked answer |
| `/v2/aggs/grouped/locale/global/market/crypto` and `fx` `/<date>` | that day's file as kept |
| `/v3/reference/dividends?ticker=`, `/splits?ticker=` | a ticker's WHOLE history from the shelf, or no answer (the bank keeps these by month: 296 files, 111 MB of dividends - not a ticker's history) |

The shelf: `data/warm/massive-standin/<dataset>/...`, Massive's own shapes, looked at before the Polygon bank's
verbatim copy. Nothing writes there yet. It is where top-up banks will put lists, details, per-ticker dividends and
splits and coin day files that stay fresh after Massive is gone - without another fleet deploy. A list or details
older than 45 days is not an answer (`REFERENCE_STALE_DAYS`), related companies 180 days.

Rehearsal ops 7148 (read-only, runner, live bucket, Massive's own answers beside ours): common stocks 5,299 of 5,299,
every listing 13,271 of 13,271, types equal; related companies 6 of 6; coin and currency day files are Massive's;
the engines' own loops through the door with Massive switched off for the process (resilience 5,678 names, upside
radar 7,972, details, related, the coin day file). Measured: Massive's `market_cap` is weighted shares outstanding x a
daily close, and at 03:25 UTC it is the close BEFORE the newest one.

Audit correction: the static map's "short" family was noise. No engine asks Massive for short interest; they read
`data/short-interest.json` (FINRA). The real smaller pieces, found by the URL paths in engine code:
dividends (asset-compass, corporate-actions, gap-metrics), splits (corporate-actions), the coin day file (crypto-ma200),
news (deal-scanner, one leg among FMP legs), details (etf-flows, market-map), lists (resilience, upside-radar),
related companies (supply-chain-graph), an NBBO quote (liquidity-profile). Monthly bars: daily-report-v3 only.

## 3. justhodl-corporate-actions - an empty history no longer replaces the one on file

Found while reading how the engine asks for splits and dividends: both fetches return `[]` for "no events" and for "the
provider did not answer", and the per-ticker pass then wrote the artifact - factor 1.0 everywhere - over the one on
file. The day Massive closes the account that is 200 tickers a day. Now a pass with an unanswered list writes nothing
and counts the ticker as failed (`tests/deployment/test_corporate_actions_unanswered.py`).

## 4. Twenty-four more engines carry the shim

b0742b35 added the standard block to 25 engines; its deploy failed in preflight on
`justhodl-liquidity-inflection/tests/test_research.py` (KeyError: the test looks for two functions in
justhodl-signal-board's entry file that are not there - it fails on a clean tree). None of the 25 deployed.
7cc63302 took liquidity-inflection back out. The other 24 are importers of the shim and deploy with the fleet deploy of
1.1.0: crypto-ma200, dealer-gex, edge-engine, impact-graph, intraday-pulse, ma200-reclaim, market-internals,
miss-detector, money-flow-state, opex-calendar, playbook-engine, polygon-fx-regime, polygon-options-flow, readthrough,
risk-regime, sector-capital-fusion, sector-flow-state, sector-tilt, spx-beaters, spx-ma, supply-chain-graph,
thesis-engine, upside-radar, wl-engines. Each passes the deploy gate's own engine test step locally.

Left out, pinned by a ledger or a byte test of their own: accumulation-radar, ai-chat, daily-report-v3,
financial-secretary, katlin, options-flow-scanner, portfolio-snapshot, signal-logger, tape-reader. Also without the
shim: liquidity-inflection (its own test), symdir, symbol-dictionary, polygon-daily-snapshot.

## 5. Still on Massive after this

| piece | state |
|---|---|
| option chains | no permitted source; set aside by Khalid 2026-12-01 |
| dividends and splits by ticker | the rung is in; the shelf is empty until an index bank is built from the Polygon bank's months + FMP's `dividends-calendar` / `splits-calendar` |
| unadjusted daily bars (`adjusted=false`, corporate-actions) | not answered |
| lists and details after the cancellation | the Polygon bank's copies stop refreshing; answers stop after 45 days unless a top-up bank writes the shelf (FMP `stock-list` / `etf-list` / `shares-float-all`, Nasdaq Trader's directory) |
| the coin day file after the cancellation | needs a top-up bank (the FMP price bank keeps 476 coins against the dollar) |
| news | not stood in; deal-scanner keeps its FMP legs |
| ETF Global | waiting for the entitlement |
| the engines without the shim | above |
| the banks themselves | polygon-full, polygon-bank, tv-bars' Massive rung, polygon-today |

## 6. The first night, and the dividends and splits index (2026-12-02, afternoon UTC)

**The fleet's first night on 1.1.0** (ops 7139 at 13:23 UTC, read-only): 119 of 119 importers carry the code, 38 had
run by themselves, no failure names the shim or the stand-in, no engine fails that did not fail the day before. Two
engines were answered by the warehouse after Massive refused (cftc-futures-positioning-agent, justhodl-price-redundancy:
index tickers, which Massive refuses on this plan). The coin and cross bank's own-runs check is ops 7153 (its first own
run is 2026-12-03 00:20 UTC).

**justhodl-actions-index 1.0.0** - the shelf's first top-up bank. Three engines ask Massive for a ticker's dividends
(asset-compass, corporate-actions, gap-metrics) and one for its splits (corporate-actions). The warehouse holds the
rows by month; the stand-in answers only from a ticker's whole history.

Measured first (ops 7154, read-only):

| source | what it holds | how fresh |
|---|---|---|
| Polygon bank `dividends/<month>` | 296 files 2000-08 .. 2026-12, 2,104,802 rows, 78,941 tickers (7,518 on today's list); every row inside its month's file, ids unique | the current and the previous month rewritten daily, older months written once |
| Polygon bank `splits/<month>` | 321 files 1993-06 .. 2026-12, 29,034 rows | the same |
| FMP bank `dividends-calendar`, `splits-calendar` | months 2000-01 .. 2017-12 and 2026-10 .. 2026-12 (the years between were never backfilled) | the current and the previous month rewritten daily |
| the bank beside Massive live | KO, AAPL, MUB, O, NVDA, JEPI: the same rows; AAPL's 1987 split is before the bank's first month | |
| FMP beside Massive, US listings, 2026-11 | 98.7% of Massive's ticker-days are in FMP, the amount within 0.5% on 98.4% of those; splits 120 of 121 with the same ratio | FMP is late on funds' month-start distributions |

The engine (`ai_build.py` pure + `lambda_function.py`; 1,536 MB, 600 s; Scheduler `justhodl-actions-index-daily`
cron(40 3 * * ? *) UTC) reads every month file once a day and keeps one document for every ticker on the list of US
listings - a ticker with no row gets a document with no results, because "none" is an answer and an engine that is
refused takes the ticker for failed:

    data/warm/massive-standin/dividends/<T>.json.gz    {"ticker", "complete": true, "results": [Massive's rows, newest first], "sources"}
    data/warm/massive-standin/splits/<T>.json.gz
    data/warm/massive-standin/_index/actions-state.json.gz     one fingerprint a document: only a changed one is written
    data/warm/massive-standin/_index/actions-manifest.json

While Massive feeds the Polygon bank, a document is Massive's own rows. When the bank's newest month has gone unwritten
for three days, FMP's banked calendar months add the rows dated after that day that the bank does not hold (within
three days of a row it holds = the same event), in Massive's field names with `stand_in_source`; nothing FMP does not
say is filled in (no dividend type, no currency). A run that reads a short list, too few month files or far fewer rows
than the last good run writes nothing. It asks no provider, starts nothing, deletes nothing.

Dry run ops 7155 (the engine's own code on the runner, the live bucket, the writer replaced by one that fails): 13,271
documents a set (7,518 with dividends = 341,497 rows; 3,056 with splits = 5,555 rows), 12 s, peak 617 MB; ten dividend
documents and four split documents equal Massive's live answer row for row; the stand-in answers corporate-actions',
asset-compass' and gap-metrics' questions from them with the same rows in the same order; frozen ten days ahead, FMP
would add 26 dividend rows (class shares such as AGM.A, AKO.A, BF.B, GEF.B), all dated after the bank's last day.

Not covered by it: a ticker that is not on today's list (delisted names, OTC) has no document, so the refusal stands;
splits before June 1993; `adjusted=false` bars.

First light ops 7156 (APPLY, one run by hand 2026-12-02 13:59:35 UTC): 146 s, 13,271 dividend and 13,271 split
documents written, the state and the manifest; the stand-in on the runner, reading the real shelf, answered
corporate-actions' (dividends and splits), asset-compass' and gap-metrics' questions and "a company that pays nothing"
with the rows Massive gave at the same moment. Its REPORT line showed a peak of 1,381 MB of the 1,536 given - the dry
run on the runner had peaked at 617 MB (it does not write, and the function held both sets while it wrote 26,542
objects). Redeployed with 2,048 MB and one set in memory at a time; no second run by hand. Own-runs check: ops 7158
(first own run 2026-12-03 03:40 UTC).

**The shelf is for the engines only (ops 7157).** The first light's last check asked the bucket for a document as a
stranger and was answered: `data/` is a published folder, whatever a key ends with. The rule for new work since ops
7016 is a closed folder for engine-only documents. `data/warm/massive-standin/*` and `data/warm/exchange-bars/*` were
added to the statement ops 7016 made (JustHodlEnginesOnly20261128; dry run 14:06 UTC, applied 14:10 UTC): refused
from outside at the bucket, the data proxy and the site, read from inside as before, seven published documents served
as before; the policy is 18,979 of 20,480 bytes and still twelve statements; the policy as it was is kept at
`backups/bucket-policy/20261202T141048Z-before-standin-folders.policy`. The other provider banks under `data/warm/`
are readable by name as they were at the 2026-11-28 survey; that was not changed.

ETF Global, the last scheduled look (ops 7122, 14:08 UTC, one look-only invocation): 0 entitled data sets.

