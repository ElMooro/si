# Massive: stand-in 1.8.0, a coin's finished day, and running with Massive off (2026-12-06)

Khalid, 2026-12-06 15:03 CT: "Ok now keep finishing the massive stuff so we can cancel it".

## Where the fleet stood (ops 7139 at 21:05 UTC, ops 7269)

- 120 of 120 engines that carry the stand-in ran code 1.7.0; 113 had run since the last fleet deploy; no failure
  named the stand-in. The switch: warehouse first for everyone, the daily report in auto (ops 7205).
- Only four kinds of request were still sent on to Massive:

| Kind | Who asked | Why the warehouse had no answer |
|---|---|---|
| the stocks' whole-market day file | breadth-thrust, ma200-reclaim, supply-chain-graph | the year's eight market holidays, asked again at every run (Massive answers "no results") |
| the coins' whole-market day file | crypto-ma200 (00:45 UTC) | yesterday's file reaches the bank about 11:20 UTC |
| one name's daily bars | corporate-actions, deal-scanner, factor-risk, liquidity-profile | names the FMP price bank does not keep |
| option chains | risk-regime | set aside by Khalid |

- The names not kept, measured on the session of 2026-12-04: of 12,640 tickers traded 12,116 are kept fresh, which is
  99.86% of the dollars traded. Not kept: 377 preferred shares (0.07%) and 142 others (0.07%).

## What 1.8.0 changes (aws/shared/massive_standin.py)

1. **A day without a session** is answered as Massive answers it (HTTP 200, both counts 0, no results) - for a
   weekend, and for a weekday a bank has WRITTEN DOWN as no session (polygon-full manifest `holidays`, us-eod
   manifest `no_session`). Nothing is inferred from a missing file. Today and a day to come are not answered.
2. **A coin's finished day.** FMP fills a coin's daily row in after the day has ended. Measured (ops 7270, 7271):

   | Read | BTC, day 2026-12-05 | Dollars traded |
   |---|---|---|
   | 00:20 UTC on 12-06 (the coin bank's run) | close 42,853.52 | $35.3bn |
   | 21:57 UTC on 12-06 | close 43,031.58 | $84.4bn |

   Across ten large coins the row read at 00:20 carried 29-56% of the day's dollars. The stand-in had been handing
   that row out since the fleet went warehouse-first (2026-12-04). Now a coin's row is handed out only when its file
   was written 20 hours after the day ended (`COIN_SETTLE_HOURS`); the answer names the day it withheld
   (`stand_in.withheld`); a window of withheld days only, and a coin's previous close, are not answered; a coin day
   file built before its day was finished is not an answer. The switch object may carry
   `coin_day_final_after_hours` once FMP's hour is measured and the coin bank runs after it - no deploy needed.
   Rehearsed on the real warehouse: 25 coins, 123 bars beside Massive's own, none an unfinished day.
3. **Mode off says what it withheld.** With Massive off the warehouse answers alone. Each kind it does not hold is
   refused inside the engine and logged once: `[massive-standin] Massive is off: nothing held for <kind> - refused here`.
4. **One unkept name is "not found", not "not authorised".** Off refused everything as a closed account does (403).
   The corporate actions engine reads a 403 on a session over a year old as the floor of the whole account's history
   and stops asking for every other ticker's older dividends (ops 6806). The bars of one name nobody keeps are now
   refused with HTTP 404; kinds nobody keeps (option chains) stay 403.
5. **A mode of its own for a function**: `{"massive": "first", "modes": {"an-engine": "off"}}`, read last.

Taken back out before the deploy: answering yesterday's coins from the coin bank's own midnight copy. That copy is
the unfinished day of point 2; the coin 200-day engine prunes its list by the newest day's dollars traded.

## The deploy

- First push (ccc464c4, 22:47 UTC) stopped at the deploy gate before any function was touched. One test of the daily
  report's collector did not pin the fleet's switch: on the runner there are credentials, the live switch says
  "first", and the real warehouse answered a real ticker ahead of the test's fixture provider. In the sandbox the
  same test passes (no credentials, so the switch cannot be read). The test now pins the switch.
- ops 7276 runs every importer's own tests ON THE RUNNER, all at once: 66 of 66 with tests pass (63 have none).
- Second push (7ace42e8, 23:00 UTC): the ninth fleet deploy, 129 importers.

## Running with Massive off - the proof, in two stages

- **Stage 1 (ops 7272, apply once):** off for the eight engines that still sent requests on to Massive - the only
  ones for which off differs from warehouse-first. Read with ops 7139 (section 3b) and ops 7274 (their runs, the
  kinds refused, their documents before and after). The way back is ops 7273.
- **Stage 2:** off for the whole fleet, the daily report in auto, risk-regime kept on warehouse-first for its option
  chains while Massive is still paid for.

## What cancelling takes away, as measured so far

- Option chains (set aside by Khalid).
- About 520 small tickers' bars in four engines (0.14% of dollars traded): preferred shares and names such as ET,
  DDS, SUN that the FMP price bank does not keep.
- The coins' newest day arrives a day later, until the coin bank's hour is moved behind FMP's.
- Two research-evidence lanes accept only Massive's original bytes by design (another lane's rule): the prospective
  evaluator's forward measurements and 168 of 11,097 rows of the price engine stop being added to.
- Not affected: justhodl-liquidity-inflection (its handler no longer asks Massive; the Polygon code in it is dead).

## Still open

- The coin bank's hour: learn when FMP's coin day is final (ops 7271 at several hours), then move
  justhodl-exchange-bars and crypto-ma200 behind it and set the switch's figure.
- The symbol directory (ops 7275): the bank keeps Massive's crypto / fx / indices / otc lists (crypto's is 41 days
  old against the stand-in's 45-day rule; otc is not a list the stand-in knows). Which of those instruments the
  chart can still draw without Massive decides what the directory should keep listing.
- The cancel-day steps: the switch off for everyone, the schedules of polygon-bank / polygon-full /
  polygon-daily-snapshot off, fleet-monitor's Polygon probe.
