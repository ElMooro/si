# The COT desk — 2026-11-28

Khalid, 14:58 ET: "improve this engine: https://justhodl.ai/cot-extremes.html add whatever data and readings that
would improve it exponentially and also add a lot of visuals to help read and process data much easier".

## What the audit found (ops 7018, 7019)

| | Before |
|---|---|
| When it ran | Fridays 19:00 UTC — before the CFTC publishes (3:30 pm New York: 19:30 or 20:30 UTC). Every run read the report of the week before. |
| What the page showed | The publication withholds a rank once its report is more than 10 days old. A report read a week late is 10 days old on the Friday and 11 on the Saturday: ranks were on the page about five hours a week. On 2026-11-28 it showed 0 valid ranks, 36 withheld. |
| Where the data came from | The CFTC itself, 36 requests a run. The warehouse's CFTC bank held the newest 5,000 rows of two reports (13 to 17 weeks), no history. |
| Markets | 36 configured contracts (29 named, 7 added). |
| Readings | One: asset managers plus leveraged funds (financial), managed money (commodities) or non-commercials, net, as a share of open interest, ranked over about five years; a four-week change. |
| Visuals | A table. |

## What is live

**The bank** — `justhodl-cftc-full-datasets` 2.0.0, daily 21:40 UTC. Every futures-only report whole, by year:
legacy since 1986 (292,665 rows), traders in financial futures since 2006 (47,517), disaggregated since 2006
(187,587); 83 files, 103 MB gzipped, under `data/warm/cftc/history/` with a manifest. Each year is kept only when its
rows equal the CFTC's own count for it. A quiet day writes the manifest and nothing else. The first bank's two files
are written as before.

**The engine** — `justhodl-cot-extremes-scanner` 3.0.0, daily 22:10 UTC, 2,048 MB (a run is 31 s and peaks at
931 MB). No request leaves the warehouse. Two publications from one read:

- `cot/extremes/current.json`, `cot/history/<contract>.json` — the v2 publication, unchanged in schema and
  arithmetic. Rebuilt from the warehouse it equals the live one week for week and figure for figure (36 of 36).
- `data/cot-desk.json` and one `data/cot-desk/<id>.json` per market — the desk:

| | Now |
|---|---|
| Markets | Every market in the newest report (378): 62 leaders by ticker, and all of gas hubs, power, emissions. |
| Trader groups | Seven roles: large speculators, commercials, small traders (legacy, since 1986); hedge funds, asset managers, producers, dealers (detailed reports, since 2006). |
| Windows | Rank over 1, 3, 5, 10 years and the whole record. A window is ranked only when the record reaches back nine tenths of it. |
| Per group | Longs, shorts, spreading, net, share of open interest; change over 1, 4, 13 weeks; z-score; the three-year range and where it stood 4 and 13 weeks ago; this week's move against three years of weekly moves; weeks running; last change of side; number of traders; longs and shorts ranked apart; dollars. |
| Per market | Open interest and its rank, the four and eight largest traders' share, the price beside it (53 leaders), price against open interest in the report week, dollars a contract (each size checked against the CFTC's own words). |
| What followed | For 51 leaders: the price change 4, 13 and 26 weeks after each past extreme, counted from the first close after publication, one case per run of extreme weeks, beside every week. |
| The bet on the dollar | Net position in eight currencies' futures in dollars, turned over, plus the dollar index; weekly since 2009. |

**The page** — `cot-extremes.html` + `jh-cot-desk.js`: the positioning map (a tile per market, by class, coloured by
rank or by the week's move), extremes with each position inside its three-year range, who moved, class by class,
positioning against price, the bet on the dollar through time and by currency, positions in dollars, a sheet per
market (price, every group through time, rank through time, longs and shorts, open interest, traders,
concentration, every group this week, what followed, every week), and every market in a table that sorts both ways
on 33 columns, finds a market and saves a file. The first COT page is one click away (Previous view,
`?view=classic`) and stands in if the desk's document cannot be read.

## First figures (report of Tuesday 2026-11-17, read 2026-11-28 22:36 UTC)

Large speculators, three years, 62 leaders (60 ranked): high — Swiss franc (100, least short), MSCI EAFE (96);
low — natural gas, euro, silver, coffee, live cattle, lean hogs, MSCI Emerging Markets, platinum, class III milk.
Most unusual week: Nasdaq 100, −24,826 contracts, 2.7 times its usual weekly swing. The bet on the dollar:
$34.0 billion long, 89th percentile of three years. All 378 markets: 21 high, 27 low of 299 ranked.

The report for 2026-11-24 was held back by the Thanksgiving week; the page says so.

## Proof

- ops 7020 — dry run on the runner, the engines' own code against the real CFTC and the live warehouse, every write
  caught in a folder: 0 failed of 18.
- ops 7021 — go-live 22:33–22:37 UTC: both functions run the committed code; the two rules retimed in place (backups
  under `backups/cot-rebuild-2026-11-28/` in the private bucket); the bank whole after one run (201 s); the desk
  built (31 s); 0 failed of 14. Two disclosed one-off runs: the bank 22:33 UTC, the scanner 22:36 UTC with
  `{"mode": "audit_refresh"}` (it cannot notify).
- ops 7022 — the live site in a real browser: 41 checks, 0 failed (22:47 UTC). Re-runnable, read-only.
  Looking at its screenshot of all 378 markets showed two loose section badges on the map and long names clipped
  at their tiles: the map now carries `data-jh-chrome`, and names are fitted by measuring them in the page's own
  type. A 42nd check holds both; run again at 23:22 UTC: 42 passed, 0 failed.
- ops 7023 — read-only check of the engines' own runs.
- Tests: bank 11, engine 26, page 17, deploy gate 11 in `test_cot_publication.py`; deployment suite 1,286; node 5,375.

## Found, not changed

- The v2 publication's 10-day rule withholds its ranks whenever a holiday delays a report (now: 11 days). Its readers
  (the alert router, desk.html, desk-v2.html, classic-dashboard.html) are built on that rule. The desk shows the
  report with its age instead.
- Three loose section badges in the "Historical Context" block under the page (the site's own kit), there before.
- Five other engines read the CFTC themselves: `cftc-futures-positioning-agent`, `justhodl-cftc-deep-view` (through
  that agent's cache), `justhodl-cot-tracker`, `justhodl-cot-feed`, `justhodl-crypto-cot`. Four of them run before
  the CFTC's hour on a Friday. They can read the bank now.
- Chicago wheat, the Ultra Treasury contracts, SOFR, the MSCI and Nikkei futures have no banked price, so no price
  panel and no "what followed".
- Futures prices are the nearest contract as banked, not adjusted for the roll: crude oil's "what followed" carries
  April 2020.
- The chart reaches the desk through its workspace list (`cot`), not through a button on the bar.

## Second pass, 2026-11-28 / 29: five things found and left to judgement

Khalid, 2026-11-28 18:28 ET, of the list of things found and not changed: "do you best judgement for these".

### 1. The engines that asked the CFTC themselves (ops 7024 audit, 7025 dry run, 7026 go-live)

What the audit found, engine by engine:

- `cftc-futures-positioning-agent` asked the CFTC up to three times a contract on every call to its public address
  (42 to 69 s a call, 7 to 30 calls a day), and its daily rule (06:48 UTC) sent no path, so the agent answered with
  its list of endpoints and the cache `data/cftc-all-cache.json` was only ever rebuilt when a caller happened by.
- `justhodl-cot-tracker` read a vendor's copy of the CFTC's legacy report, Fridays only. The copy was the CFTC's own,
  figure for figure, in 60 of 61 contracts; the 61st (RBOB gasoline, week of 2026-06-23) carried a wrong row in the
  vendor's copy - the CFTC's own row today is the bank's.
- `justhodl-cot-feed` asked the CFTC once per market and data set (75 to 160 s a run), futures-only and
  futures-and-options combined; 57 of its 259 series belong to a market that stopped reporting in June 2023.
- `justhodl-crypto-cot` asked the CFTC for 160 weeks of two contracts every day at 21:00 UTC.
- `justhodl-cftc-deep-view` reads the agent's cache. It has never had the twelve weeks its z-scores need (the cache
  holds eight), so it publishes levels only. LEFT AS IT IS: arming it would start feeding extremes to
  `justhodl-signal-portfolio`; that is his decision.

What was built:

- The bank 2.1.0 also holds the three combined reports (157 year files, 204.5 MB gzipped, 1,051,003 rows, every
  year equal to the CFTC's own count) and `data/warm/cftc/history/markets.json`: every market each report has
  carried, with its first and last report date.
- `aws/shared/cftc_bank_read.py`: `Bank.recent(report, codes, since / after / limit)` and `Bank.latest(report,
  codes)` give the CFTC's rows as its API did (the CFTC's column names, text values, a blank left out, newest first).
- The agent, the tracker, the feed and the crypto engine read the bank. None asks the CFTC or a vendor for
  positions. Documents keep their shape; each says where it was read from. A bank that cannot be read leaves the
  last document standing.
- Dry run (ops 7025, 0 failed of 22): the agent's 29 contracts equal its live cache; the deep view on that cache
  equals its live document; the tracker 60 of 61 (the 61st settled by the CFTC's own row); the feed 259 of 259
  series in 1.4 s; Bitcoin and Ether equal.
- Schedules, daily, after the bank's 21:40 UTC: agent 21:57, crypto 21:59, feed 22:04, tracker 22:06, desk 22:10
  (as before), deep view 22:12.

### 2. A rank that stands until the next report is due

`cot_calendar.py`: a report is due the Friday of its week; a federal holiday from the positions day to that Friday
moves it one business day each; a Tuesday holiday makes the positions Monday's. A report is the current one until
the next is due - ten days in an ordinary week (the limit the first publication always used), up to fourteen in a
holiday week. Each row of the first publication carries `next_report_due`; `cot-extremes.js` (Previous view) reads
it; desk.html and desk-v2.html follow the status. The alert router's own ten-day rule is untouched: a new report is
three to six days old when first read. The engine's cluster alert is only ever sent for a report within ten days of
its positions date, so a rank that stands through a holiday week never sends a late alert.

### 3. A price for every leader

The S&P MidCap 400 and the Nikkei 225 are priced by their own index (the MidCap has dollar figures for the first
time). Seven markets the warehouse has no price of are drawn by a named stand-in - MSCI EAFE and Emerging Markets
by the funds that track them, the Ultra 10-year and Ultra bond by the 10-year and 30-year futures, three-month SOFR
by the 2-year note future, one-month SOFR by 30-day fed funds, Chicago wheat by Kansas City wheat. A stand-in is
named on the sheet, drawn and counted under its own name, and never used for a dollar figure (a test holds this).

### 4. The roll

Not fixed, because it cannot be from what is banked: the warehouse holds the nearest contract only, and adjusting
for the roll needs each contract month's price. What changed: every futures price says it is the nearest contract,
unadjusted, and what that means; a "what followed" window that holds a one-day move of more than 25% in a futures
price is counted and marked (11 leader studies, crude oil's among them). A cash index, a currency or a coin has no
roll and carries no marks.

### 5. A button on the chart

`COT extremes`, right after Risk Map. The workspace entry `cot` is as it was; 13F and Leaders stay neighbours.

The same evening he asked for the name ("do you have an icon in chart.html for cot? if not add it and name it COT"):
the button's name on the bar is `COT` and its tooltip starts with it; id, glyph, place, click and the workspace entry
are unchanged. Cache tag `&cot=20261128b`; ledger layer `peelCotName*` under the button's; live proof ops 7029
(10 checks, 0 failed, 2026-11-29 02:20 UTC). The edge served the new `chart.html` 510 s after the push even with a
`?t=` query: a page proof waits for its cache tag before it opens a browser.
Ledger layer `peelCotButton*` (taken off first inside each `peelEvaButtons*`); `tests/chart-cot-button.test.js`.

### Proof

- ops 7026 (go-live, 0 failed): one-off runs of the bank (01:22 UTC, 252 s, 596 MB) and the desk engine (01:26 UTC,
  37 s, quiet). The agent's cache had already been rebuilt from the bank by a caller at 01:11 UTC. The tracker, the
  feed, the crypto engine and the deep view were not run by hand.
- ops 7027 (live site, real browser, 24 checks, 0 failed, 01:33 UTC); ops 7022 run again (42 checks, 0 failed).
- ops 7028 reads the readers' own runs (read-only, re-runnable).
