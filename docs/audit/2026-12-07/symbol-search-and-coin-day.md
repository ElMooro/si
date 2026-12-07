# The symbol search without Massive, and when a coin's day is finished (2026-12-07)

Khalid, 2026-12-06 19:45 CT: "Continue: Still open: the symbol search (which of Massive's index, coin, currency and OTC
names the chart can still draw), and the coin bank's hour."

## 1. Which of Massive's names the chart draws

The symbol directory (justhodl-symdir) lists 56,305 instruments. Five groups come from Massive's lists, read at every
build: stocks 13,331, OTC 18,030, indices 13,492, coins 625, currencies 1,207. (The other 9,620 are the TradingView
dictionary.)

Measured in a real browser on the live chart, each name opened the way a search pick opens it (ops 7279 as the site
is; ops 7280 the same look with the chart's proxy answering as if Massive were switched off):

| Group | Listed | Drawn, Massive on | Drawn, Massive off | Who draws them |
|---|---|---|---|---|
| Stocks and funds | 13,331 | 3 of 3 | 3 of 3 | the warehouse |
| OTC | 18,030 | 17 of 22 | 17 of 22 | Massive or FMP, plus Yahoo |
| Coins | 625 | 9 of 22 | 9 of 22 | the chart's own coin tape (88 of the 596 dollar coins) |
| Indices | 13,492 | 6 of 22 | 6 of 22 | Yahoo, for the six with an alias (SPX, NDX, DJI, VIX, RUT, COMP) |
| Currencies | 1,207 | 0 of 22 | 0 of 22 | nobody |

- **Cancelling Massive changes nothing in what opens.** Every name that drew with Massive drew without it.
- For OTC the chart's proxy alone answers more names from FMP than from Massive: of 110 names spread over the list,
  29% had fresh daily bars from Massive and 57% from FMP.
- **About 15,000 names in the search open nothing today, Massive or not**: all but six index names, every currency
  name under Massive's id (C:EURUSD is the first row the search gives for "eurusd"), and the coins not on the chart's
  tape. The warehouse does keep FMP's rows for the main currency pairs and for about 300 coins; the chart's routes do
  not use them for these ids. Not changed here: the chart's routes are a reviewed table with recorded evidence.

## 2. What was built: the directory keeps its lists the day Massive ends

The directory did not carry the stand-in (its own file is held by other lanes' ledgers). Without Massive its five
lists would fail at the next build and the search would keep only finviz's stocks and the TradingView dictionary.

- `aws/lambdas/justhodl-symdir/source/lists_door.py` is now the function's entry point (handler
  `lists_door.lambda_handler`). It puts the stand-in in place and hands the event to the engine's own handler, with
  two settings of this engine alone: the OTC list (the fleet's stand-in does not answer it) and no age limit on a list
  of names (the Polygon bank's coin list is of 2026-10-26; after Massive ends every list is its last copy).
- The switch names the directory in `except` (ops 7282): it stays in auto - Massive first, the warehouse on a refusal.
  One of its lanes compares an identifier in Massive's stock rows with its own spine; the warehouse's stock list
  carries no identifier, so that lane will read "issuer identity unverified" from the day Massive refuses, not before.
- Rehearsed on the real warehouse with Massive off, with the engine's own HTTP helper and paging loop (ops 7283):
  stocks 13,277, OTC 18,050, indices 13,492, coins 625, currencies 1,207 - the counts of the directory's last own
  build - and nothing reached Massive.
- Live (ops 7284): the function is active with the entry module, its package byte for byte; the search answers; in a
  real browser the Symbol Search dialog lists rows and a clicked row (NSRGY) is drawn.
- Cancel day: the switch must go off for the directory too. A free tier's "too many requests" is not a refusal, and
  the lists would be lost to it.

## 3. When a coin's day is finished at FMP

The stand-in hands a coin's row out only when its file was written a number of hours after the day ended. To move the
coin bank "behind FMP's hour", that hour had to be found.

- Probed live (ops 7271): the row of 2026-12-06 read $17.46bn for BTC at 00:30, 01:48 and 02:06 UTC - unchanged.
- Read from the bucket's own record (ops 7281): 519 readings of a day's row beside its final row, from the versions
  kept of 30 large coins' files.

| Hours after the day ended | Readings | Already the final row |
|---|---|---|
| 0 to 1 (the coin bank's 00:20 run) | 95 | 0 - the median carries 0.44 of the final dollars |
| 22 to 23 (the price bank's 22:45 run) | 77 | 50 - final on four days, still provisional on three |
| 24 to 25 | 95 | 94 |

- **There is no earlier hour.** FMP finishes a coin's day about a day after it ends, at no fixed time. The coin bank's
  hour (00:20 UTC) already reads the day before yesterday as final; moving it gains nothing.
- The stand-in's own figure, 20 hours, was too short for the coins the FMP price bank keeps (written 22:45 UTC): on a
  day FMP is late, yesterday's unfinished row passed. The switch now carries `coin_day_final_after_hours: 24`
  (ops 7285; no deploy). Rehearsed after it: 25 coins, 117 bars beside Massive's own, none an unfinished day.
- So from FMP's daily rows, coins are one day behind what Massive gave. To have yesterday's coin day on time it has to
  be built from FMP's hourly bars (complete within the hour; their last close IS the final daily close on the three
  days compared) with the volume brought to level by a factor - a change to the coin bank and to the stand-in.
