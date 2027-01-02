# Failing engines: retire the duplicates, repair the unique ones (2026-12-03)

Owner's instruction, 2026-12-03 09:05 CT, after the freshness notice was repaired (see
`freshness-notice-648.md`):

> Only repair the ones we need with data and use that arent duplicate to other engines in my system.
> The ones that are duplicate retire, the ones that have unique data and use that arent available
> anywhere in my system fix and improve and give me direct link to access them

## How each engine was judged

ops 7207 (read only) took the sixteen engines the repaired notice lists first and, for each: its live
schedule, its runs and failures over three days, its documents, and the shape of what it publishes.
`/tmp`-side audits then listed, from the repository, who READS each document (engines and pages) and
which other engines publish the same thing. An engine is a duplicate when another engine that works
publishes the same information from the same or a better source. Retiring means switching the
schedule off. Nothing is deleted: code, documents and history stay.

## Result

| Engine | Verdict | Why |
|---|---|---|
| justhodl-dark-pool | retired | daily FINRA short-volume read; `justhodl-dark-pool-weekly` (FINRA ATS, the real off-exchange data) and `justhodl-finra-short` cover it |
| justhodl-research-backtest | retired | `justhodl-signal-backtest` and the track record engines grade the same signals |
| justhodl-causality-scanner | retired | nothing read its document; `justhodl-leadlag-graph` and `justhodl-edge-discovery` do lead / lag |
| justhodl-positioning-analog | retired | `justhodl-historical-analogs` |
| justhodl-feed-catalog | retired | `justhodl-feed-registry`, the engine directory and the freshness report |
| justhodl-crypto-funding | retired | `justhodl-hyperliquid-perps` + `justhodl-crypto-basis`; also its source's terms (OKX API Agreement s. 9.4, read 2026-12-03) do not allow showing its data to third parties, and it asked under a browser's name |
| justhodl-catalyst-clusters | retired (borderline, told to the owner) | `justhodl-catalyst-calendar` + `justhodl-catalyst-chain` |
| justhodl-signal-fabric | **repaired** (2.3) | the only per-ticker roll-up of what the signal engines say; five engines read it |
| justhodl-china-liquidity | **repaired** | the only China money / credit read; fourteen engines read it |
| justhodl-share-flows | to repair | buybacks and issuance per company; 14 engines + 14 pages read it |
| justhodl-estimate-revisions | to repair | analyst estimate changes; 17 engines + 5 pages |
| justhodl-sec-10kq | to repair | new 10-K / 10-Q filings feed |
| justhodl-cryptoquant | to repair, owner's call on the plan | on-chain measures; the provider answers 403 on 47 of 54 since 11-25 |
| justhodl-signal-genealogy | to repair | which signals descend from which |
| justhodl-outcome-checker | to repair | grades calls after the fact |
| justhodl-position-sizer | not broken | answers `reviewed_model_unchanged` by design |
| justhodl-ticket-ai-rationale | not broken | no new trade tickets to explain |

## The retirement (ops 7208 dry run, ops 7209 applied 15:18 UTC)

Same procedure as 2026-10-20 (ops 6563 / 6566 / 6675):

* triggers switched off, nothing deleted - rules `justhodl-dark-pool-daily`,
  `justhodl-research-backtest-daily`, `causality-scanner-daily-resurrected`,
  `justhodl-positioning-analog-daily`, `feed-catalog-daily`, `justhodl-crypto-funding-hourly`, and the
  Scheduler entry `justhodl-catalyst-clusters-daily`;
* `config/retired-engines.json` (`switched_off`, with reasons under `switched_off_2026_12_03`) and
  `config/retire-plan-2026-10-20.json` (`added_2026_12_03`) agree; `config/schedule-manifest.json`
  (repository and bucket copy) carries the seven DISABLED, so the reconciler does not switch them back;
* backups of every trigger and of the bucket's schedule manifest:
  `s3://justhodl-ops-private-857687956942/backups/retire-2026-12-03/20261203T151828Z/`;
* way back for any one of them: set its trigger ENABLED in the three files above and re-enable the
  trigger; its code and documents are untouched.

`scripts/pipeline_order.py` now reads the retired ledger: a trigger whose time an applied plan had set
is expected at that time, DISABLED, once its engine is retired on the record (two of the seven).

## Repairs

### justhodl-signal-fabric 2.3 - sources by reference, not by copy

*Cause (ops 7210).* The engine embedded every source document whole in BOTH documents it publishes
(and in the day's archive). Their size followed the sources': 16.15 MB and 16.56 MB on 12-01, and on
12-02 one passed the 16 MiB bound its readers enforce, so the engine - correctly, by its own rule
"no partial population published" - published nothing. Fifteen megabytes of each document were copies.

*Repair.* Each source is now named by what was read - key, bytes, SHA-256 of the bytes, stored
version - with its short top-level scalar fields. Every row occurrence, ticker row, engine, conflict,
weight and boundary flag is unchanged. A refusal now logs each document's size; a warning is logged at
60 % of the bound.

*Dry run (ops 7211).* 2.2 and 2.3 run on the same bytes: 16.9 MB -> 4.2 MB (25 % of the bound) and
16.5 MB -> 3.8 MB; tickers, engines, occurrences (1,633 across 8 sources), conflicts, counts, weights,
the bus rows and the flags identical; ten references, each matching the bytes read; the readers' own
code accepts the new documents. `data/best-setups.json` embeds the bus it reads (17.8 MB today) and
shrinks with it at its next run.

*Live.* Deployed in e844b947; first run by hand at 16:07 UTC (ops 7217, disclosed): 4.2 MB and
3.8 MB, 269 tickers, no whole copy of a source left.

### justhodl-signal-fabric 2.4 - three adapters read what their source publishes today

*Found (ops 7214, 7215).* Only trend-reversal, AI re-rating and Congress were putting anything on a
ticker. The other sources had changed shape and the adapters had not followed:

| Source | Adapter expected | Document carries today |
|---|---|---|
| insider-clusters | a count in `insiders` | `insiders` is the list of people; the count is `n_insiders` |
| magic-formula | a list named rows / top / ranked / top_50 / stocks, with a position | `top_30`, best first; `magic_rank` is the SUM of two ranks (16 ... 2204) |
| opportunities | rows / opportunities / ranked / results with `score` | `all` (1,240 companies) with `opportunity_score` |
| squeeze-fuel | `rows` with `squeeze_score` | rebuilt as SEC fails-to-deliver research; no score any more - nothing to read |

*Repair.* The rules are unchanged (two or more insiders, top thirty, a score of sixty); only where each
finds its number is. A position is read from `top_30` only when the list's order checks against the
sums; otherwise no rank is read and the sum is never taken for a position. What a row states stays
authoritative. A stance now names the row it was read from (its place in `source_context` and the
row's SHA-256) instead of carrying second, third and fourth copies of it: every row is still published
whole, once.

*Also seen:* `data/squeeze-fuel.json` lists 18,542 CUSIPs under the published folder. They come from
the SEC's public fails-to-deliver files, but nothing else under `data/` carries security identifiers;
raised with the owner, not changed here.

### justhodl-china-liquidity - one stray link no longer costs the whole publication

*Cause (ops 7212, confirmed by ops 7217).* Under its research store every request goes through a
recording transport that declares one government host and at most 64 requests a run, and answers
anything else by refusing the WHOLE run ("Undeclared provider request"). The engine's page walk
follows whatever a PBoC release page links to. From 2026-11-13 the release page carried the PBoC's
new assistant link, `/AiWza/index.html#/...`: an address with a part after "#", which that transport
refuses. The walk asked for it as its sixth reference, every day, and nothing was published for three
weeks. The run was also at its limits: 46 s of its 80 s went to FRED, and two listing pages that no
longer exist cost four refused requests.

*Repair, in the transport's own two functions only* (`_edge`, `_html` - the original calculation and
walk are pinned to their pre-research form by the engine's tests and are untouched):

* an address that is not a plain one on the PBoC's own site is not asked (and its fragment, which the
  recording transport refuses too, is dropped);
* nothing is asked once the run is close to 64 recorded requests, or past 78 s;
* a page the edge reports gone (404 / 410) is not asked a second time directly.

Tests reproduce the three-week refusal without the guard and hold the repair (30 pass).

*Live.* Dry run on the day's real pages (ops 7213): completes. Deployed in e844b947; first run by
hand at 16:07 UTC (ops 7217, disclosed): published in 88 s after 38 requests - the first document
since 2026-11-12. 88 s is close to the 95 s by which the last write must begin, most of the final ten
spent on navigation pages, so the transport now stops asking at 70 s.

*Known, left as they are (inside the pinned walk):* the same month on two listings makes its
newest-first sort fail for that run (the CN flow is then absent, the publication is not affected); the
"body is here" test looks for the monthly wording only, so a cumulative release costs extra requests.

## Also found

* `justhodl-schedule-liveness` (daily 13:30 UTC) re-fires every engine whose document is stale beyond
  2.5x its cadence. A failing engine therefore ran twice a day, three times each with Lambda's own
  retries. Switched-off triggers are not checked, so the retired seven are out of it.
* The engine list in the bucket (`data/engine-manifest.json`) was 47 days old; refreshed once
  (ops 7204). It still needs an upload that does not depend on `run-ops.yml`.
* Pages still reading a retired engine's document, to be pointed at the surviving engine:
  institutional-footprint (positioning-analog), track-record (backtest results), crypto-risk and
  plumbing (crypto-funding), pre-pump-radar (catalyst-clusters), workspace and system (feed-catalog),
  capitulation-desk / chart-pro / why and two chart scripts (dark-pool).

## Khalid's three answers (2026-12-03 10:38 CT)

> 1 - rebuild share flows. 2- we arent using cryptoquant anymore 3- absolutely not the fails to deliver
> should have its own engine and its own tab easily accessible on chart.html

1. **Share flows: rebuild** on the free SEC filings bank. The capital-structure refresh latch is not
   released; the six-hour FMP sweep (`capital-structure-source-refresh.yml`) has its schedule switched
   off once the rebuild is live.
2. **CryptoQuant is no longer used.** The two engines that asked it are retired (below).
3. **The fails-to-deliver data stays**, CUSIPs included, in `data/squeeze-fuel.json`; it gets its own
   engine and its own button on the chart (below).

## CryptoQuant retired (ops 7221 dry run, ops 7222 applied 16:42 UTC)

`justhodl-cryptoquant` (rule `justhodl-cryptoquant-daily`) and `justhodl-cq-feed` (Scheduler
`cq-feed-daily`) are switched off; nothing is deleted. The account had answered 402 / 403 since
2026-11-25. Ledgers: `config/retired-engines.json` (`switched_off_2026_12_03_cryptoquant`), the retire
plan (`added_2026_12_03_cryptoquant`), `config/schedule-manifest.json`. Backups:
`s3://justhodl-ops-private-857687956942/backups/retire-cryptoquant-2026-12-03/`. About thirteen engines,
onchain.html and the chart's on-chain series still read the CryptoQuant documents; those are frozen.

## Fails to deliver: its own engine, desk and chart button

* **Engine** `justhodl-fails-to-deliver` (1.1.0), once a day 14:10 UTC. It asks no provider: it reads
  the SEC records `justhodl-squeeze-fuel` keeps (18,542 records, 720,793 dated balances, 125 settlement
  dates) and publishes, keyed by symbol and with no CUSIP copied, `data/fails-to-deliver.json` (desk),
  `data/fails-to-deliver/table.json` (about 14,000 rows) and 256 history files under
  `data/fails-to-deliver/h/`. Ten seconds a run.
* **Desk** https://justhodl.ai/fails-to-deliver.html: one symbol, the market at a glance, every
  settlement date by class, ten boards that each open whole, the whole table, what a balance is and is
  not.
* **Chart**: button `FTD / Fails to deliver` right before Institutional money (60 desk buttons); it
  opens the desk in the workspace on the chart's own symbol.

Three things the kept records taught, each now a rule of the engine and a test:

| Seen | Cause (op) | Rule |
|---|---|---|
| LICN at 2,011% of shares outstanding, PARA 284% | A reverse split executed AFTER the settlement date: the shelf brings a count to today, the balance is in the shares of its date (ops 7227) | The count is taken back before every split executed after a date; the larger of two held readings is used; a balance above half the count is set aside |
| One date at $435bn against a usual $4bn | 2026-06-29: one-day balances of 249M GOOG, 320M XOM, 178M PG ... as the SEC published them (ops 7228) | Kept as published; `totals.off_scale` names the date and who made it; the page draws the bar broken with its value written, Full scale one click away |
| IBDR and IBDS priced 24,235 and 24,220 on 2026-06-30 | A misprint in the SEC's price column, a thousand times its neighbours (ops 7228) | A price over ten times, or under a tenth of, both neighbouring reported prices is set aside; the balance carries no dollar figure; the desk lists each one |

Hand runs of the engine on 2026-12-03, both disclosed: 17:44 UTC (ops 7225, first light) and 18:21 UTC
(ops 7229, first run of 1.1.0). Proofs: ops 7224 (dry run on the real records), ops 7226 (the live
site in a real browser, with screenshots).

## Share Flows rebuilt on SEC filings

What was found (ops 7230): `data/share-flows.json` is the recorded research document of 2026-09-25
(1,615 issuers); the daily FMP sweep behind it (`capital-structure-source-refresh.yml`, 11,305 requests)
has been latched failed since 2026-10-08, so `justhodl-share-flows` failed every run. The desk Khalid
had - buybacks, dilution and insider money, with its boards - survives only as
`tests/fixtures/legacy-capital-structure-research-page.html.txt`.

What was built, beside the recorded research and without touching it:

* **Engine** `justhodl-share-flows-desk` (1.0.0), once a day 08:20 UTC. It asks no provider: it reads
  each filer's SEC company facts the warehouse keeps (`data/xbrl-raw/`, 5,893 copies), the newest close,
  the reference shelf's share counts and the ownership feed's insider trades, and publishes
  `data/share-flows-desk.json` and `data/share-flows-desk/table.json`. 212 seconds a run; 3,989
  companies; buybacks of $1,188bn, dividends $728bn, stock pay $391bn, stock sold $151bn in twelve
  months.
* **Desk** https://justhodl.ai/share-flows-desk.html: one company, every company at a glance, eight
  boards that each open whole, every company with filters, the rules in words. The research page
  `share-flows.html` is as it was, with a link to the desk.

Rules the three dry runs (ops 7231) taught:

| Seen | Rule |
|---|---|
| A commodity fund trust files a 10-K: its redemptions read as a 1,050% buyback yield on each fund; a bank's notes carried the bank's buyback | Rows are a company's own listed shares only |
| Diluted counts swing when a company moves between loss and profit (GameStop +8.4% diluted, +0.3% basic) | The basic count leads; the diluted change stands beside it |
| A year-ago count from another filing may stand on another share basis | Both counts come from ONE filing; otherwise the row is marked and not ranked |
| Apple's insiders' planned sales ($52.7M) flagged it as selling into its buyback | Net sales must also be 0.02% of the market value |
| A stock merger (OMC +41%, DVN +82%) read as a buyback bluff | Bluff and wash apply only while the count is up less than 10% |
| A company formed this year read as a death spiral | Death spiral needs three years of filings and cash from operations negative |
| The desk would have been the first reader of the SEC ratios bank, which is still being scored beside FMP | Market value is the close times shares outstanding; the bank is not read (`test_sec_ratios.py` holds) |

Switched off, nothing deleted: the schedule of `justhodl-share-flows` (ops 7234 dry run, ops 7235
applied 20:16 UTC; ledgers `switched_off_2026_12_03_share_flows`) and the sweep's workflow (disabled
through GitHub; its file is untouched because a test pins its cron). The refresh latch was not released.

Not done, and Khalid's to decide: twelve engines read `data/share-flows.json` through
`capital_structure_context.decision_view`, which hands them nothing by that lane's rule. They do not
read the new desk.

One hand run of the new engine on 2026-12-03, disclosed: 19:48 UTC (ops 7232). Proofs: ops 7231 (dry
run), ops 7233 (the live site in a real browser, with screenshots).
