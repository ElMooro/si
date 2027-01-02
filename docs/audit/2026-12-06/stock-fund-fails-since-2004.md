# Stocks and funds: fails to deliver since 2004, as a gauge of stress

Khalid, 2026-12-06 10:51 ET: "good now extend the stock and fund to go all the way back to 1996 im more interest in the
visual chart on number of them failing more than anything im more in gaging stress".

## How far back

The SEC's Fails-to-Deliver file starts on **22 March 2004**. Nothing earlier was published for stocks: the clearing
house's balances were not public before the SEC began releasing them. The record here starts on the SEC's first date.

| Period | Archives | What a file lists |
|---|---|---|
| 2004-03-22 to 2009-06-30 | 22 quarterly archives of monthly files | to 15 September 2008: balances of 10,000 shares or more; from 16 September 2008: every balance |
| 2009-07-01 to 2026-11-13 | 417 half-month archives (two re-issued as `_0`) | every balance |

5,659 settlement dates, 28,326,753 rows read. The files' own control lines (row count, share total) match the rows
read in 435 archives; three archives carry none and one has it in two of its three members (ops 7249, 7251).

Because of the break on 16 September 2008, the count that means the same thing over the whole record is
**securities failing 10,000 shares or more**. "All securities" starts on that date.

## What was built

- **justhodl-sec-ftd-history** (new bank, 13:40 UTC daily): reads the SEC's index page, banks every archive not yet
  held - the original as published under `sec-ftd/original/` (not readable from outside), and the counts of each
  settlement date - and keeps one table, `data/warm/sec-ftd-history/joined.json.gz` (figures only). No identifier of
  a security is published. First fill from the runner by ops 7251: 439 archives, 440 requests to the SEC, 13 minutes.
- **justhodl-fails-to-deliver 1.3.0**: reads that table and publishes `data/fails-to-deliver/market-history.json`
  (`ftd_history.py`): nine series, the month's level of each, times normal, the five-year rank, the alarm level,
  every alarm since 2004, sixteen named stretches of stress, four rule changes.
- **fails-to-deliver.html** (`jh-ftd-history.js`): under At a glance - the stress gauge (six tiles), the chart since
  2004, each crisis, every alarm; before the notes - every settlement date, with a file to save.

## What is counted, for each settlement date

| Series | Meaning |
|---|---|
| Failing 10,000 shares or more | the headline count, comparable since 2004 |
| All securities failing | every balance, from 2008-09-16 |
| Failing 5 / 13 dates in a row | at 10,000 shares or more on each of the last 5 / 13 settlement dates: fails that are not clearing |
| New on the list that day | at 10,000 shares or more today and not on the date before |
| 100,000 / a million shares or more | the larger balances |
| Shares, Dollars | shares in balances of 10,000 or more; dollars at the SEC's price (from April 2007) |

## The gauge

- The month's level: the mean of the last twenty settlement dates **without the two highest and the two lowest**.
  A single date can stand far off for a reason of the calendar - 12 November 2026, the day after Veterans Day
  (exchanges open, banks shut, two days' trades settle together): 3,108 securities against a usual 1,150 - and is
  not stress.
- Normal: the middle date of the 250 dates before that month. Times normal = level / normal.
- Elevated 1.25x, high 1.5x, extreme 2x (dollars 1.5x, 2x, 3x); or by the five-year rank (above 95% with at least
  1.1x; a five-year high with at least 1.25x). An alarm needs the level at least 25 securities above normal.
- The gauge's own level is the highest of three: 10,000 shares or more, 5 in a row, 13 in a row.

## What the record shows

- The most securities ever failing 10,000 shares or more: **4,198 on 22 September 2008**, the Monday after Lehman week.
- The count fell by two thirds within months of the SEC's close-out rule (Rule 204T, 18 September 2008): about 3,200
  before, about 950 after. Securities failing 13 dates in a row: 1,427 in July 2008, about 100 a year later, about
  35 now.
- The gauge's alarms on the count at 10,000 shares or more: May 2006, summer 2007, August 2007 (high), November 2007,
  March 2008, late 2014 to spring 2015, March to July 2020 (high; 1.73x, the furthest above normal on record),
  November 2020 to April 2021 (high), and ten dates in July 2026.
- Newest date, 13 November 2026: 1,491 failing; the month's level 1,121, 0.98x normal. Normal.

## Findings along the way

- Some 2004 names hold the column separator itself ("BAM| ENTMT INC"): seven fields a row, counted by the file's own
  control line. The price is read as the last field.
- The March 2004 file ends on 1 April, the date the April file starts on. A date belongs to the archive that lists it
  first; the repeat is compared and put on record (it was the same).
- `tests/deployment/test_previous_close_door.py` compared the first object the door asked for; after a weekend the door
  first looks for Sunday's and Saturday's file. It failed on Sundays and Mondays only, and would have blocked any
  deploy on those days. Mended.
- The section numbers a reader sees come from `config/section-registry.json`, not from the page's own pins. The page's
  unregistered sections showed 6, 7 and 8 to 15; those are on record now and the five new sections take 16 to 20, so
  no address moved.

## Ops

7249 archive study, 7250 the bank's dry run (re-runnable), 7251 first fill (apply; safe to run again), 7252 first light
of both engines (apply once, never re-run), 7253 browser proof with screenshots (re-runnable).
