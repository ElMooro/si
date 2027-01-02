# Fundamentals history: every year and quarter a company has filed, as first filed and as it stands

The owner, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as
filed. 2026-12-07 11:04 CT: "Continue with the fundamentals build".

## What was already held (ops 7320, read only)

- `data/xbrl-raw/`: 5,908 SEC company-facts documents, 10.6 GB, kept fresh every night by the ratios bank for the
  companies that filed. Old filers go back to fiscal 2007-2009, the first years companies filed with tags.
- `data/xbrl-fundamentals/`: per-ticker lists of raw observations for 27 concepts. Nothing read them, 3,125 of
  6,052 were over a month old, and they are observation lists, not statements.
- The paid statements bank holds 2022-2026: five years.

So the depth was already in the warehouse, free and point-in-time; what was missing was the work of turning a
filer's facts into statements. No provider is asked for any of this.

## justhodl-fundamentals-history 1.0.0

`fh_build.py` (pure) turns one filer's facts into its history; `lambda_function.py` reads and keeps.

- **The calendar is the company's own.** A fiscal year is a period of about a year that a 10-K reports. The year a
  10-K was filed for comes first; a year known only as a comparative fills in behind it and is marked (its day is
  the later filing's, not its own). The year is named as the company names it (Nvidia's year ending January 2026 is
  fiscal 2026, Target's is fiscal 2025): the name is read from the filings' own fiscal-year field. Quarters are found
  from the periods that start with the year (three, six, nine months) and from single quarters, so a 16-week quarter
  or a 53-week year needs no rule of its own. A company that moved its year end simply has no year in between.
- **Tags are stitched.** Each of forty lines has its tags in order; a year takes the first that reports it (revenue:
  the largest of those reporting, since a total is larger than its parts; a bank: interest income plus non-interest
  income where both are filed). Apple's revenue runs under three tags over twenty years; the document says which
  tag served which years.
- **Quarters that are not filed are worked out and marked.** A fourth quarter is the year less nine months; cash
  flow is filed only for the year so far. Each such figure is worked out from what had been filed by that day, and a
  weighted share count by the days each period covers.
- **Both figures are kept.** A cell is `[first filed, the day]` or, when a later filing changed it,
  `[first filed, the day, newest, the day]`. Apple's fiscal 2009 revenue reads 36,537 as filed in October 2009 and
  42,905 as restated in January 2010. A value changed and changed back is not restated.
- **Splits are read from the filings.** A share count filed again at a multiple dates a split between two filings.
  It counts when the count was restated in two periods or more and earnings per share moved the other way by the
  same ratio, or in four periods at a usual ratio where earnings cannot back it. Share counts and per-share figures
  are then also given on today's shares. Apple: 7 for 1 between 24 April and 23 July 2014, 4 for 1 between 31 July
  and 30 October 2020 - both right. A count restated alone (Tesla's 2011 correction to a seventeenth) is not a split.
- **Three lines are worked out when not filed** and marked: gross profit (revenue less its cost), total liabilities
  (assets less all equity), total debt (long-term, due within a year, short-term borrowings).
- **No registration number, no filing number.** A company is its ticker everywhere; the engine's state remembers a
  document by a ticker. Tests and ops 7333 search every output for them.

It keeps `data/warm/fundamentals-history/t/<TICKER>.json.gz` (one company: years, quarters, forty lines, metrics,
splits), `panel.json.gz` (every company's fiscal years x fourteen lines as they stand, with the first-filed value
wherever it differs and the day each year was filed - for screens), `_state.json.gz`, and the index
`data/fundamentals-history.json`. Only a document written since it was last read is read again, the largest first,
until 740 seconds; the rest wait for the next run. Schedule: 08:10 UTC daily, an hour after the ratios bank refreshes
the filings. 36 tests: every rule alone on a filer made up filing by filing, then seven real companies.

## Held against real filings before it ran (ops 7331, 7332 - read only)

- Ops 7331 cut seven real companies' documents down to the tags the engine reads (no registration or filing numbers)
  for the tests, and checked that the cut-down document gives the same history as the whole one.
- Ops 7332 ran the engine's own code over 351 of the 5,908 documents: a history from 255 (the rest are foreign
  filers and funds, which file no 10-K in dollars under US tags), middle depth 16 fiscal years, 6.7% of figures
  changed by a later filing, 59 companies with a split. It also listed, for each line, the company's own tags that
  held a figure where the builder found none: ten revenue tags (real estate, utilities, restaurants, health care,
  mining, leases) and a few others were added from that list.
- Beside the paid statements for 2022-2026 (945 company-years): assets within 1% in 97%, cash from operations 95%,
  equity 93%, cash 89%, revenue 88%, earnings per share 83%, capital spending 82%, net income 80%. Where they part
  it is mostly definition (a lender's revenue, continuing against total profit) or the paid source holding the
  figure as first filed where this bank shows it as restated - so the score now takes the nearer of the two.
  Total debt is not scored: the paid source counts lease obligations as debt.

## First fill (ops 7333, apply once)

Deployed by name (run 47884570932) and run once by hand at 18:03 UTC; the one run read the whole store in 600
seconds, so no second run was needed.

| | |
|---|---|
| documents read | 5,900 (none unreadable) |
| companies with a history | 4,214 |
| filers without one (foreign filers, funds) | 1,838 |
| fiscal years / quarters held | 51,999 / 203,056 |
| middle depth | 15 fiscal years; 2,131 companies with 15 or more, 580 with 10 to 14 |
| figures changed by a later filing | 455,225 |
| companies with a share split | 1,143 |
| kept | 61.2 MB (4,214 histories 58.2 MB, the table of years 2.9 MB packed, the index 346 KB) |

Ten figures held against the companies' own reports (Apple, Microsoft, Nvidia, Costco, JPMorgan, Target, Amazon,
Coca-Cola, Walmart) are each the figure first filed. No registration number and no filing number is in the index,
the state, the table of years or the companies read. A visitor can read the index, a company and the table of years.

Beside the paid statements, whole market (4,072 companies, 16,033 company-years, 2022-2026), within 1%:

| Line | Company-years | Within 1% | Within 5% |
|---|---|---|---|
| Total assets | 15,857 | 96.9% | 98.3% |
| Cash from operations | 15,939 | 96.3% | 97.1% |
| Shareholders' equity | 15,928 | 94.2% | 95.3% |
| Revenue | 14,147 | 92.0% | 95.9% |
| Cash | 15,870 | 91.1% | 93.1% |
| Earnings per share, diluted | 14,900 | 84.1% | 88.2% |
| Net income | 15,983 | 82.6% | 88.6% |
| Capital spending | 13,354 | 82.3% | 84.6% |
| Operating income | 12,890 | 81.3% | 85.4% |
| Gross profit | 8,917 | 80.0% | 85.1% |

The balance sheet and cash from operations are the same figures. The income lines part more often, by definition
rather than by error (which profit: attributable to the company or all of it, continuing or total; what a lender
calls revenue; what sits above the operating line). Each such company's own tag is named in its document.

## The reader and the page

- `aws/shared/fundamentals_read.py` is the one reader: `load`, `column` (as it stands or as first filed), `as_of`
  (what was known on a day - a period not yet filed is hidden, a later restatement is not seen), `growth`, `brief`,
  and for the table of years `panel`, `panel_first`, `year_known`, `panel_growth`. No engine imports it yet; a test
  holds that, and that nobody else names the bank's folder.
- `fundamentals-history.html?ticker=AAPL`: tiles, eight charts by fiscal year or quarter and on either basis, the three
  statements and what they give together (a changed figure underlined, a worked-out one marked), what was changed
  after filing with a split-only change counted apart, splits with their evidence and the tags by year, every
  company held with a filter, the SEC credited. 12 page tests on the engine's own documents.

**In a browser on the live site (ops 7334, read only, re-runnable).** The first run failed, and rightly: the op
opened the page with `?t=<milliseconds>`, the cache-buster every proof op uses, and the page took the number for a
ticker ("No history is held for 1796667506379"). The page now names the company as the research desk does
(`?ticker=`), still reads `?t=` and `?s=`, and does not take a long number for a company. The second run, 18:31 UTC,
is green at a desk's and a phone's width: Apple opens by default and the tiles are its document's figures; eight
charts draw with every end figure inside its drawing; the income statement shows fifteen lines by twenty years with
45 figures marked as changed later; the hover line of fiscal 2012 says "first filed $44.15 on 31 Oct 2012, changed
to $6.31 by a filing of 27 Oct 2014 · $1.58 on today's shares"; quarters as first filed draw 74 bars, the worked-out
ones lighter; a company opens from the list (JPMorgan: no free cash flow chart, since a bank files no capital
spending); an unknown ticker is answered plainly; nothing is wider than the screen; no script error. Nine
screenshots were decoded and looked at.

## What it does not do

- Foreign filers (20-F, 40-F) and funds have no history here; they stay with the paid source.
- A company that changed its SEC registration has only the years under the one it has now (Exxon: none yet).
- Years before a company's first tagged filing carry that filing's day, not their own: a test on the past cannot
  use them earlier than that, which is the safe side.
- Nothing reads the bank yet. The engines on the paid source's five years (research desk, the earnings-quality and
  manipulation scores, the long-growth screens) can now be given fifteen to twenty; each switch is its own change.

## Ops

7320 audit · 7331 fixtures and first look · 7332 dry run and score (all read only, re-runnable) · 7333 first fill
(APPLY ONCE - never re-run) · 7334 own runs and the page in a browser (read only, re-runnable).
