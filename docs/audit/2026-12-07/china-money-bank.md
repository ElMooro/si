# China money and credit: a bank on the People's Bank's own tables

2026-12-07. The owner, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - item 3, China money and
credit (a repair). Companion records: `borrow-and-taiwan-banks.md` (items 1 and 2), `banks-into-engines.md`,
`research-engines-take-the-banks.md`.

## What was wrong

`justhodl-china-liquidity` has published an empty money block and the regime WAIT since its repair of 2026-12-03:
FRED's China M1 and M2 series ended in 2018-2019, and the engine's walk of the People's Bank's release pages lands on
a regional quarterly table. Thirteen engines and three pages read that document.

## Audit of sources (ops 7307-7309, read only)

| Door | Answer | Verdict |
|---|---|---|
| DBnomics' copy of the National Bureau of Statistics' monthly money table (NBS/M_A0D01) | indexed 2026-03-22, ends 2026-02 | nine months stale |
| DBnomics' copy of the IMF's monthly money for China | indexed 2025-08-26, ends 2025-06 | stale |
| The People's Bank's English Data pages | newest year listed is 2025; no 2026 section | lags |
| **The People's Bank's own bilingual tables, on its Chinese statistics pages** | HTTP 200 to an honest client, from the runner and from Lambda; 2026 through October, uploaded 13 November | **the source** |

How the bank's pages are laid out: the statistics root lists a page a year (`YYYY年统计数据`; 2026 is
`.../116319/2026ntjsj/index.html`, older years are numeric ids); a year's page names its sections (`货币统计概览`
money and banking, `社会融资规模` aggregate financing); a section lists each table as a label followed by three links
(htm, xls, pdf). The htm address changes at every monthly update, so it is looked up each run.

Terms: the bank's information-disclosure rules have it publish monthly money and financial statistics proactively and
free of charge on its website. No licence text was found. So: figures are published with the bank named as the source
and its own pages linked; the tables as published are kept **outside** the published folder.

## The bank: justhodl-china-money 1.0.0

* `pboc_tables.py` - the reader (no network): year pages, sections, table links; Money Supply (M2, M1, M0; the bank's
  own comparable figures when it changes a definition), Aggregate Financing flow (first block only: later blocks in
  older tables are shares and restated months) and stock (balance and the bank's own growth). A cell that is not a
  number is no figure. Only `https://www.pbc.gov.cn` is followed.
* `china_money.py` - the panel and the reading (no network, no storage). Money growth from the balances, with the
  bank's comparable base for narrow money (new definition from January 2025; 2024 as the bank restated it); financing
  growth is the bank's own; the credit impulse is twelve months of new financing as a percent of the stock a year
  earlier, less the same a year before (no GDP figure); quickening / steady / slowing describe three months against
  the three before.
* `lambda_function.py` - asks as itself (`JustHodl-research/1.0`), one request a second, stops after four refusals in
  a row; this year every day, last year too until April, earlier years once. A table of another year, or shorter than
  the one held, is refused and the panel keeps what it had. Dry mode.
* Kept: `china-money-bank/original/<year>/<table>/<sha>.htm.gz` (closed: a stranger gets 403);
  `data/warm/china-money/panel.json.gz`, `_state.json.gz`; the reading `data/china-money.json` (schema
  `china-money.v1`, 15.5 KB).
* Schedule `justhodl-china-money-daily`, 11:10 UTC (19:10 in Beijing; the bank publishes late afternoon, about the
  10th to the 15th of the month). 512 MB, 600 s; a daily run is 7 requests.
* Tests: 22, on the bank's own tables of 2016, 2019, 2025 and 2026 reduced to rows and cells
  (`tests/fixtures/*.tsv`), and the bank end to end on an in-memory bucket.

## Runs

* Dry run ops 7310 (09:39 UTC, from the runner): 67 requests, none refused; 130 months of money, of the financing
  stock and of its flow, from 2016-01. One of the op's own checks was wrong in its premise (it expected the ten
  itemised components to add up to the total; the bank's total also holds items it does not itemise, about 4% of a
  year's flow): corrected in the op, not re-run.
* Deploy by name 09:55 UTC. **ops 7311, applied once** (09:56-09:59 UTC): code byte for byte, schedule enabled, engine
  list refreshed; ONE hand run of the bank = its first fill from Lambda (67 requests, none refused, 142 s, 36 objects).

## First reading: October 2026

* Broad money (M2) ¥359.06 trn, +7.14% on the year (8.21% a year ago); narrow money (M1) +4.37%; cash (M0) +10.7%;
  narrow less broad -2.76 points.
* Financing outstanding ¥469.16 trn, +7.2% (the bank's own; 8.5% a year ago; slowing). New financing: ¥1.14 trn in
  the month, ¥33.31 trn over twelve months, 7.7% less than the twelve months before.
* RMB loans to the real economy fell ¥0.585 trn in the month and are up 4.6% on the year; government bonds are 40.2%
  of twelve months' new financing and grow 14.4%; financing other than government bonds grows 5.2%, the lowest of the
  series (from 2020).
* Credit impulse -1.33 points (-1.59 three months ago, +0.54 a year ago).

Cross-checks against published reports: M2 +9.0% in January 2026, ¥356.81 trn and +7.5% in August 2026; financing
outstanding ¥468.17 trn and +7.1% at end-September 2026 - all as the bank's releases said.

## The page

`china-money.html` + `jh-china-money.js`: eight tiles; money growth; financing growth; the credit impulse; twelve
months of new financing; the components; the figures month by month (the whole history opens); the engine's own notes
with links to the bank's pages. Charts are drawn as wide as their boxes (a figure is the same size on a desk and on a
phone); the two series colours were checked for colour-blind separation and contrast on this surface and are kept from
the site's recolouring (`jh-reskin-skip`). 10 page tests on a document made by the engine's own code.

## The repair proper (second pass, same day)

**What the readers held before (ops 7313, read only).** Thirteen engines read `data/china-liquidity.json`. Its money
block has been empty and its verdict WAIT since its two FRED money series stopped answering their reviewed definitions.
Three faults were live:

- **global tide** showed a year-old figure as today's. Its China leg searched the liquidity document for the first
  number under a matching name and landed inside the document's kept older calculation: M2 "8.21%" (that is October
  2025), M1 "1.5%", and the yuan's three-month change (-0.84) shown as the USDCNY rate.
- **boom stage**'s China pair (CN-broad) had no value leg ("NA, missing leg"): the liquidity engine's reading of the
  bank's release lands on a regional quarterly table and holds no flow figure.
- every reader of the verdict (allocator, risk regime, liquidity inflection, cycle clock) read WAIT, and risk gate's
  China input was empty.

**One reader.** `aws/shared/china_money_read.py` (parse / load / brief / headline / growth / acceleration / source). It
asks no provider and never raises; a reading older than five days is not used; it tells both ages (when the bank last
checked, and how many months behind the newest published month is). Only the bank writes the reading; every other
engine reads it through this file (a deployment test holds both).

**Three engines took it.**

- `justhodl-china-liquidity` 2.1.0: the reading is ONE declared context read in `china_store.py` - read once before the
  providers are asked, kept whole beside the other originals, named in the plan (`context_reads`), and loaded from its
  retained copy on replay. The document gains `official_money` (money growth, financing, impulse, the month, the
  source), every flag False. Nothing else moves: the verdict stays WAIT, `money.m1_yoy_pct` / `m2_yoy_pct` /
  `credit_impulse` are filled from the engine's own review exactly as before, the native functions and the review never
  see the reading (a test walks the store's syntax tree for that). The two tests that compare the store with its
  pinned predecessors byte for byte now take off exactly this layer - after checking it is exactly this layer - and
  compare everything else whole, the plan included.
- `justhodl-boom-stage` 1.9.0: when the liquidity document holds no flow figure, CN-broad's value leg is China's new
  financing over twelve months against the twelve before (the bank's flow table). A flow figure from the release still
  takes the leg when there is one; a reading whose newest month is more than three months back is shown beside the pair
  and not used for it. Pinned functions untouched (only the handler and one new function).
- `justhodl-global-tide` 1.2: the China leg is a function now (`_china_leg`): money growth from the bank, the exchange
  rate from the liquidity document's reviewed field, the month and the source named; without the reading it shows no
  money growth rather than the older calculation's. No new figure enters the tide's score. `global-tide.html`'s China
  card shows the month, financing growth, the impulse and a link to the China money page.

**Left as they are, on purpose.** The verdict (regime) of the China liquidity engine is still WAIT and risk gate's China
input still empty: switching either on is a call, and that is the owner's to say. For information (ops 7313): on the
bank's figures the engine's older rule would read NEUTRAL (money growth 1.44 points lower than a year ago, M2 +7.14%,
interbank rate flat, copper +35% on the year: score +1), and risk gate's input would read M1 +4.37%, adjustment 0 -
so nothing downstream would move today either way. The research engines (global recession, the invest graph, cycle
clock, liquidity agent) are not edited; those that carry the whole document now carry the block with it.

## Ops

7307-7309 probes (read only) · 7310 dry run (read only; asks the bank's site 67 times - not a routine check) ·
**7311 APPLY ONCE** · 7312 own runs and the page in a browser (read only, re-runnable) ·
7313 what the readers held (read only) · 7314 the new code on the real documents before deploy (read only) ·
7315 each engine's own run and the two pages in a browser (read only, re-runnable).
