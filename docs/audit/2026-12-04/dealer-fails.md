# Treasuries and primary dealers on the Fails to deliver desk (2026-12-04)

Khalid, 2026-12-03 18:50 ET: "i like the fails to deliver engine you should add also treasuries and primary dealers
fails to receive and fails to deliver from https://www.financialresearch.gov/short-term-funding-monitor/market-digests/volume/chart-29/
( we should have this to it too) and go back with all the data to 1996 so we can clearly see what happen during
crisis also implement great visuals for easy data analysis and early detection of anomalies and crisis".

Live: https://justhodl.ai/fails-to-deliver.html#dealers (the second view of the Fails to deliver desk; the SEC view is
as it was and opens first).

## What the data is and where it comes from

The New York Fed's FR 2004 report: each week the primary dealers report the fails outstanding on every day of the week
(to Wednesday), added up, to deliver and to receive, by class. Millions of dollars. Published the Thursday of the week
after. The OFR's chart 29 is the total of that report (its two series start in 2015).

| stretch | read from | how |
|---|---|---|
| July 1990 - January 1998 | the New York Fed's fails file "July 4, 1990 to the previous week" | withdrawn from its site (the old address answers "page not found"); read from the Internet Archive's copy of 2012-10-19, banked once |
| January 1998 - March 2013 | the New York Fed's dealer statistics service, the report's older series (PDFAS...) | asked once, banked once |
| April 2013 on | the present report (PDFTD- / PDFTR-) | already kept daily by justhodl-settlement-fails in data/settlement-fails.json |
| daily, since August 2025 | the FICC's Treasury fails (DTCC's file) | already kept by the repo board in data/repo-history/ |

The archived file was proven before it was trusted: over the 768 weeks both it and the service carry (1998-01-28 to
2012-10-10) 5,764 of 5,786 figures are equal; the 22 that differ are five weeks the New York Fed revised later (the
service's figure is the one used from 1998 on). ops 7242 banked the frozen stretch at
`data/warm/nyfed-research/dealer-fails-history.json` (1,187 weeks) with both originals beside it, byte for byte. So the
history goes back to July 1990, six years further than asked.

Four classes run through all of it: Treasuries (TIPS included throughout), agency debt, agency MBS, corporate (other
MBS included throughout; collected since July 2001). "All four classes" starts in July 2001. Since April 2013 the
parts reported apart (TIPS, other MBS) are also kept as their own columns.

The engine asks no provider. It reads the bank, the research engine's document and the repo board's daily file.

## The engine

`justhodl-fails-to-deliver` 1.2.0. New module `source/dealer_fails.py` (pure arithmetic) and `dealer_layer()` in the
handler. It writes `data/fails-to-deliver/dealers.json` before the desk, and the desk gains one block, `dealers`. If the
layer cannot be built the desk still publishes and says why, and the last dealers document stays.

How unusual a week is - two measures of the last four weeks' average:

| measure | what it is | what it catches |
|---|---|---|
| times normal | against the middle week of the year before those four weeks | a spike |
| five-year rank | where it stands among the four-week averages of the five years before | a slow climb |

| level | rule |
|---|---|
| elevated | 2 times normal, or above 95% of five years and at least 1.25 times normal |
| high | 4 times normal, or a five-year high and at least 1.5 times normal |
| extreme | 8 times normal |
| (none) | a class averaging under $5bn a week raises no alarm |

Each choice was measured on the whole history, not assumed:
- A single week swings with the settlement calendar, so one-week alarms fired 69 times for Treasuries; the four-week
  average isolates the stretches that mattered (1992, 1996, October 1998, September 2001, summer 2003, early and
  autumn 2008, September 2011).
- Times normal alone read the record agency MBS fails of late 2010 ($1,225bn in a week) as 1.6 times normal, because
  fails had been high for a year by then, and read corporate fails as normal through 2022 when they were the highest
  since 2007. The five-year rank catches both.
- The rank alone called corporate fails a "five-year high" forty times at 1.1 to 1.3 times normal (a slow drift up),
  so a rank counts only with a rise behind it.
- Agency debt has run near $1bn a week since 2015: a doubling there is a handful of trades. No other class has
  averaged under $5bn, so the floor silences only that.

## The view

`fails-to-deliver.html` has two views one click apart; `jh-dealer-fails.js` draws the second. Its buttons carry
`data-dl*` attributes only (the desk's own script listens for `data-cls`, `data-scale`, `data-sort` on the same page).

1. This week: a tile a class, both sides, a meter of times normal, the level written out.
2. Since 1990: the long chart (class, side, range, log or even scale, weekly or four-week average), every named crisis
   shaded and named, the four rule changes marked, the alarm strip under it.
3. Alarm map: one row a class, every week; the taller the mark the higher the level.
4. What happened in each crisis: 21 cards (half a year either side), and a table of which class moved.
5. Every alarm since 1990, by level and class, sortable, each opening on the chart.
6. Day by day: the FICC's daily Treasury fails.
7. Every week, with a filter and a file to save.
8. What the figures are and are not.

## Proof

| op | what |
|---|---|
| 7237 - 7240 | the ground: what was kept (OFR bank from 2015), the older series' names, the withdrawn page, the archived file |
| 7241 | the whole history joined, dry run (the file against the service) |
| 7242 | the bank (apply; safe to run again) and the engine of the checkout on the real bucket |
| 7243 | first run of 1.2.0 (apply once) |
| 7244 | the live view in a real browser, with screenshots; the total against the OFR's series |

Tests: engine 39 (18 for this layer, on the real history), page 18 on the engine's own document.
