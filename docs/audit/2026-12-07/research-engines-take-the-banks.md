# The four research engines take the two banks; the Taiwan export-orders feed is repaired

2026-12-07. The owner, 02:14 CT, of the two things the earlier report had left undone: "First work on this: Not done -
Four engines left alone: Asia leads, boom stage, squeeze pre-trigger and microcap float squeeze ... - Broken feed
found: the Taiwan export-orders engine returns errors on both its feeds, so that block in APAC flows is empty."

Companion record: `banks-into-engines.md` (the first five engines, the two chart buttons, the two shared readers).

## What each engine took, and how its own evidence rules were kept

| Engine | Version | What it took | What stayed as it was |
|---|---|---|---|
| justhodl-microcap-float-squeeze | 1.2.0 | `borrow_context` beside each request record and on the packet: one broker's indicative fee and shares on offer, through `aws/shared/borrow_read.py` (`excerpt`, at most 800 tickers; the engine asks for at most 600) | `dossier()` and `float_observations.py` untouched; `borrow_rate`, float, short interest, score, call stay `None`; every eligibility flag `False`; the broker's table is **not** kept under the engine's public `sources/` folder; the engine names no key of the closed bank |
| justhodl-squeeze-pretrigger | 2.1.0 | a fourth declared input, `data/borrow-desk.json` - the **published** borrow page's document, never the closed table - as `borrow_context` (market counts; first 120 rows of each board, in the publisher's order) | the three other inputs, the model's measures, flags `False`, no vote; every input kept whole beside each run as before |
| justhodl-asia-leads | 1.5.0 | `taiwan_company_sales`: Taiwan's filed monthly company sales (`aws/shared/taiwan_read.py`) as retained context beside the native packet; the reading is kept and replayed like every other read | every native function (AST-pinned) untouched; flags `False`; status `descriptive_company_filings_context` |
| justhodl-boom-stage | 1.8.0 | the TW-semis pair's value leg stands on the chip companies' filed sales (foundry, chip design, memory, packaging and test) when Asia leads has no export-orders print; the pair carries the filed-sales context | every pinned function untouched (the change is in `lambda_handler` and one new function); orders, when they print, still come first |
| justhodl-taiwan-moea | 1.1.0 | a second door for both files (below); says which door answered and how old the newest month is; keeps the last good block when both doors fail; a dry mode | the arithmetic (`series_yoy`) and the document's fields |
| justhodl-apac-flows | 1.2.1 | `taiwan_fundamentals` carries `months_behind`, `stale`, `door` | everything else |

Page: `microcap-float-squeeze.html` -> Research population "Company request coverage" has two more columns, "Borrow fee,
% a year (one broker, indicative)" and "Shares on offer to borrow"; a footer line says what they are. No reading is
written as "No reading" / "Not in the broker's file", never as a cheap borrow.

## The Taiwan export-orders feed

* Cause: the ministry's statistics host answers HTTP 403 with its site shield's page to the runner and to Lambda,
  under any honest client string, on every run since at least 2026-11-25 (ops 7298).
* Second door: the government open-data platform keeps its own copy of both files (datasets 101580 and 146531) and
  answers an honest client (ops 7299, dry run ops 7300). **Its copy ends 2026-07** - five months behind today.
* No third door: the national statistics database answers, but its export-orders and industrial-production tables end
  2021-07 (ops 7301-7303).
* So the document is filled again, marked `stale: true`, `months_behind: 5`, with the door named and a STALE note in
  the headline. The canary grid leaves any reading older than 95 days out of its composite by its own rule, so the two
  Taiwan canaries stay out until a fresher file answers; APAC flows and bottleneck-boom show the month beside the figures.
* Not done, the owner's call: the Worker's `/gov` route lists the ministry's host and presents itself as a browser. Using
  it to get past a shield that refuses an honest client is a choice I do not make for him.

## Found on the way

* **squeeze-pretrigger could not be deployed since 2026-11-20.** Its own gate was red: the preservation record
  (`tests/fixtures/squeeze-research/preservation.json`) pins ten files byte for byte and six of them had been changed
  later by other work (the schedule's minute 30 -> 32; the site's data address on two pages; one more layer in three
  test helpers). Each later change is now recorded exactly as `later_edits` (and `schedule_changes` for the cron
  minute); `edits` is as it was, because the site's own preservation chain reads `edits` after taking its layers off.
* The microcap engine's `tests/run_tests.py` is itself held byte for byte by two older records, and so is the squeeze
  engine's: neither can take a comment line to select it for a deploy. Both were deployed **by name**
  (`gh workflow run deploy-lambdas.yml --ref main -f function="a b c"`), and the microcap borrow tests live in
  `tests/deployment/test_research_engines_take_the_banks.py`.
* `borrow_read.level(nan)` answers "under 1%" (a NaN compares false to every floor). The bank writes strict JSON so it
  cannot happen from the bank; the microcap engine cleans each field through its own `number()` before it bands it.

## Dry run on the real documents (ops 7304, 08:55 UTC)

* microcap: 600 tickers asked, 598 with a reading; 4 at 10% a year or more (highest 33.74%), none at 50% or more; the
  middle fee across its rows is 0.34% against the market's 1.22% - the names it follows are cheap to borrow. One read
  of the table, nothing written, +141 KB on a 9.4 MB document.
* squeeze pre-trigger: 4 boards (dearest 300 rows, scarce 150; rising and falling are empty until the bank holds a
  second session), 120 rows of each carried, 11.8 KB.
* Asia leads: Taiwan's hardware chain billed NT$4,420bn in 2026-10, +66.0% on the year (53 of 54 companies growing).
* boom stage: chip companies' sales +61.83% on the year in 2026-10 (17 companies, NT$909bn). Asia leads has no orders
  print today, so the TW-semis pair moves from goods exports (+32.6%) to the filed sales (+61.8%) on its next run.
* Taiwan export orders: 2026-07, +61.85% on the year (three-month +56.16%); production +50.98% (three-month +43.99%).

## Tests

Engine gates: asia-leads 34, boom-stage 21, squeeze-pretrigger 42, microcap-float-squeeze 16, taiwan-moea 7, apac-flows
(its own). Deployment suite 1,491 (seven new). Site suite 5,583 (three new).

## Ops

7298-7303 probes (read only) · 7304 dry run (read only) · 7305 own runs and browser proof (read only, re-runnable) ·
**7306 APPLY ONCE** (deployed-code check, engine list, one hand run of justhodl-taiwan-moea) - never re-run as a check.
