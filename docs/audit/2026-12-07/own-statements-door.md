# Engines read statements from our own bank of SEC filings (2026-12-07)

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
should rely on our bank and data.html to feed all engines. Make sure you add the bank to data.html"

## What was built

| Piece | Where | What it does |
|---|---|---|
| The bank, 1.2.0 | `aws/lambdas/justhodl-fundamentals-history` | Reads 94 lines (201 tags) per company from the SEC company-facts documents the warehouse keeps; writes each company's history and, inside the same document, its three statements under the field names engines ask the paid source for (`statements`). Writes `_heartbeat.json` (when it ran, the companies held). |
| The mapping | `aws/shared/sec_statement_rows.py` | Filed lines to the paid source's columns, order, types and signs. Imported by the bank ALONE. |
| The reader | `aws/shared/sec_statements.py` | Reads and slices what the bank kept. Holds no mapping. Carried by every engine through `fmp_bank`. |
| The door | `aws/shared/fmp_bank.py` (`own_statements`, first rung of `statements()`), `aws/shared/fmp_bankfirst.py` | An engine's request for `income-statement`, `balance-sheet-statement` or `cash-flow-statement` is answered from the own bank first, at any depth. Counted as `own`; response header `X-JH-Source: sec-fundamentals`. |
| The switch | `data/warm/fundamentals-history/_door.json` | `{"statements": "first" or "off", "only": [...], "except": [...]}`. No file = off. Read every 15 minutes. |
| data.html | `data/providers/extra-providers.json` (ops 7335) | Six own banks added to the catalog: fundamentals history, Taiwan revenue, China money, Korea trade, rents and housing, borrow cost. |

Why the mapping lives in the bank: a better mapping is then one engine redeployed and one rebuild. Had every engine
carried the mapping, each improvement would have meant redeploying 230 engines.

## When the own bank answers, and when it does not

It answers only when ALL of these hold; otherwise the request goes on to the paid bank exactly as before:

- the switch says `first` for the engine (and the engine is not itself a bank: `fmp_bank.OWN_NEVER_IN`)
- the bank's heartbeat is under two days old
- the company is among the companies the bank holds (so a foreign filer or a fund costs no read)
- the company's document carries the statement (its leading lines are filed for the newest period and for at least
  four periods)
- the newest period is not older than a company filing on time could be (465 days for a year, 200 for a quarter)
- the request names a period the paid source names (annual, FY, quarter, Q1..Q4)

A request with no row limit is still the provider's to size (unchanged rule of the door).

## How close the statements are to the paid source's (ops 7337, 726 companies, fiscal 2022-2026)

The own bank can make the income statement for 86% of the sampled companies, the balance sheet for 97%, the cash flow
statement for 99%. Where both sides have a figure, the share within one percent:

| Close (90% or more) | Middling | Far, and why |
|---|---|---|
| revenue 91, profit before tax 94, income tax 96, net income 94, R&D 93 | operating income 76, EPS 86, shares 90, interest expense 84 | EBITDA 42, EBIT 57: the paid source's depreciation line differs from the filed one a third of the time |
| cash 91, inventory 96, current assets 96, goodwill 98, total assets 97, payables 94, current liabilities 98, total liabilities 94, equity 94, retained earnings 98 | intangibles 85, long-term debt 79, deferred revenue 81, lease obligations 85 | total debt 53: the paid source adds leases for about half the companies and not for the rest; property and equipment 20: it adds leased assets |
| cash from operations 96, from investing 97, from financing 97, stock compensation 94, dividends 90-97, taxes paid 92, interest paid 97 | capital spending 82, buybacks 88, free cash flow 76 | the split of cash from operations into working capital and other items: 2 - the paid source makes that split by its own method |

Known differences that are not errors:

- **Gross profit** is written only where a company reports a cost of revenue. The paid source fills one in for the
  rest (39% of company-years) by a method no combination of filed lines reproduces. Ours writes 0 there.
- **A lender's revenue** is its net revenue as it reports it (JPMorgan 182 bn); the paid source adds interest expense
  back (280 bn).
- **Timing**: a quarter appears when the company files its 10-Q or 10-K with the SEC. The paid source reads the press
  release, days to weeks earlier. About one company in seventy was a fiscal year behind on the day of the test.
  The earnings tracker is therefore left on the paid source (`except` in the switch).
- **Operating income** where a company files none (lenders, insurers): profit before tax, which is what the paid
  source writes there too.

## What still reads the paid source after the switch

- ratios, key metrics and growth endpoints; profiles, estimates, grades, price targets, insiders, ETF holdings, prices
- foreign filers and funds (no SEC company-facts in US dollars)
- engines that read the paid bank's whole-market year files directly: `justhodl-bank-factors`,
  `justhodl-buyback-yield-ranking`, `justhodl-eva-spread` (in part); `justhodl-comeback-screener`,
  `justhodl-fmp-ratios` do not go through the door
- statement requests with no row limit

## Ops

| Op | Kind | What |
|---|---|---|
| 7335 | apply, safe to re-run | six own banks into the catalog's provider list |
| 7336 | APPLY ONCE - never re-run | bank rebuilt at 1.1.0 (one hand run of 705 s, 20:01 UTC 12-07) |
| 7337 | read only | every paid column beside ours; each way a weak column could be worked out; the door tried in-process |
| 7338 | read only | the six cards on data.html in a browser (after the catalog's 22:13 UTC run) |
| 7339 | apply, safe to re-run | the switch, stage 1: backlog, gap-metrics, coffee-can, cds-monitor, investor-lenses |
| 7340 | apply, safe to re-run | the switch, off (the way back) |
| 7341 | read only | the switched engines' own runs: failures, time, answers from the own bank, what their documents did |
| 7342 | apply, run once after 7341 is clean | the switch, everyone (earnings tracker excepted) |

## Tests

`tests/deployment/test_sec_statements.py` (the mapping on seven real companies; Apple's fiscal 2025 line by line; the
reader; the switch; the door end to end; inside a bank the own statements never answer; the mapping imported by the
bank alone), `aws/lambdas/justhodl-fundamentals-history/tests/run_tests.py` (36), page tests (13).
