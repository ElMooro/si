# The borrow bank and the Taiwan bank in the engines, and a chart button for each (2026-12-07)

Owner, 2026-12-07 00:32 CT: "Now add them to the corresponding engines also add a tab for each on chart.html i love
the taiwan monthly sales does the usa, south korea and hong kong have similar thing?"

## What was built

### Chart
Two buttons on chart.html's bar (62 desk buttons): **Borrow cost** (`btn-brw`, rail key `borrow`, opens
`/borrow-cost.html`) right after Fails to deliver, and **Taiwan sales** (`btn-twn`, rail key `taiwansales`, opens
`/taiwan-revenue.html`) right after Global macro, before Auction. Cache-bust `&bnk=20261207` on both script tags.
Byte ledger: `peelBankTabsEngine / Rail / Html` in `tests/helpers/chart-macro-line-preservation.cjs`, the newest
layer, taken off first inside `peelFtd*`. Test: `tests/chart-bank-tabs-button.test.js`.

### Two shared readers (aws/shared, bundled into every engine's zip)
- `borrow_read.py` 1.0.0 - the ONE reader of the closed borrow table (`borrow-bank/us/latest.json.gz`, outside
  `data/`). Rule it enforces: an engine may use any ticker's reading in its arithmetic and may publish the reading for
  the rows on its own boards only; `excerpt()` refuses more than 800 tickers. A table over six days old is not used.
  Never raises: without the table an engine goes on and says why.
- `taiwan_read.py` 1.0.0 - the one reader of `data/taiwan-revenue.json`: `brief` (the block an engine carries),
  `pulse`, `groups`, `roles` (several groups together, from the whole month's group figures), `company`,
  `us_listed`, `filing`, `headline`. A reading over five days old is not used.

Only justhodl-borrow-bank and justhodl-borrow-desk name the bank's keys; every other engine goes through the reader
(`tests/deployment/test_borrow_and_taiwan_readers.py` holds that, and that the factor book does not take the table).

### Engines
| Engine | Version | What it gained | What did not change |
|---|---|---|---|
| justhodl-fails-to-deliver | 1.4.0 | Beside each row on a board: borrow fee, shares on offer, five-session change. New board: failing balances of 10,000 shares or more costing 10% a year or more (whole list, up to 400). Desk block `borrow`, a glance tile, one more note. | The table of every symbol, the histories, the fails figures, the ten boards' membership and order. |
| justhodl-short-book | 1.2.0 | Each row's `borrow`: fee, band, shares on offer, what the fee takes over one and three months, dear / scarce. Document block `borrow_context`. | Membership, scores, confidence and grades. |
| justhodl-ai-infra-stack | 1.1.0 | `taiwan_sales` on seven layers (silicon, equipment, memory, foundry, networking, cooling, datacenter build-out), `taiwan_monthly_sales` on TSM / UMC / ASX, document block `taiwan_chain`. | Composites, layer heat, picks. |
| justhodl-apac-flows | 1.2.0 | `taiwan_company_sales` (chain, twelve groups, largest companies, the month being filed) and each bridge's `tw_monthly_sales`. | The flow signal, the bridges' verdicts, the export-orders block. |
| justhodl-catalyst-calendar | 2.1.0 | Event type `TAIWAN_SALES`: the month last filed whole, and each filing deadline in the window (the 10th; the Monday after when it falls on a weekend). | Every other source. |

Pages: `jh-fails-to-deliver.js` (two columns on the boards, the new board, the tile, two more columns in a saved
file), `short-book.html` (one line under a row's lenses), `catalyst-calendar.html` (the new type's name and chip).

## Not edited, and why
- justhodl-asia-leads, justhodl-boom-stage, justhodl-squeeze-pretrigger, justhodl-microcap-float-squeeze: another
  lane's evidence-hardened research engines (pinned compiler hashes, withheld calls). Built beside, not inside.
- justhodl-supply-chain-graph (an importer of the Massive stand-in), justhodl-bottleneck-boom (guarded source),
  the canary war room (a canary there must first be tested against history): not in this change.

## Found on the way
- `data/taiwan-moea.json` is broken: both of its feeds (export orders, semiconductor production) return an error, so
  the `taiwan_fundamentals` block of APAC flows has been empty. Not repaired here.
- The short book holds no name today (nothing clears two lenses), so its borrow line has nothing to show yet.
- The broker's file lists four-figure fees for a few tiny names (4,438% a year at the top of the dear board); the
  pages write them whole.

## Ops
- 7294 audit (read only, re-runnable): who can take the banks and is it alive.
- 7295 dry run (read only, re-runnable): the five engines' new code on the real documents.
- 7296 **APPLY ONCE - never re-run**: deployed code byte for byte, the bucket's engine list, ONE hand run of
  justhodl-fails-to-deliver.
- 7297 browser proof (read only, re-runnable): the two buttons, the desk's borrow columns, and what the other four
  engines published on their own runs.

## Numbers of the dry run (ops 7295, 07:17 UTC)
- Fails to deliver, as of 2026-11-13: 1,491 balances of 10,000 shares or more; 1,380 have a borrow reading; 406 cost
  10% a year or more, 120 of them 50% or more, 73 over 100%; the middle one costs 3.6% against 1.22% for the whole
  market. A reading beside 659 symbols of the 19,212 in the bank.
- Taiwan, October 2026: chain NT$4,420bn, +66.0% on the year, 53 of 54 growing; foundry and packaging +55.4%,
  memory +348.5%, server makers and mechanics +64.6%, chip design +30.1%.
