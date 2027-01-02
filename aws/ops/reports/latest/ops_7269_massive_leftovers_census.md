# ops 7269 - what the fleet still sends on to Massive, measured (read only)

**Status:** success  
**Duration:** 170.6s  
**Finished:** 2026-12-06T21:36:31+00:00  

## Log
- `21:33:41` stand-in module of the checkout: 1.7.0; the switch says {"massive": "first", "except": ["justhodl-daily-report-v3"], "set_at": "2026-12-04T01:00:46+00:00", "set_by": "ops_7205_warehouse_first_whole_fleet", "meaning": "every engine answers its Massive reque
## 1. the stocks' whole-market day file

- `21:33:41` whole-market day files: 484 kept for 2025-2026, newest 2026-12-04 (written 12-05 02:29 UTC, 414,842 bytes)
- `21:33:41` weekdays of the last 330 days without a file: 8 - 2026-01-19 Mon, 2026-02-16 Mon, 2026-04-03 Fri, 2026-05-25 Mon, 2026-06-19 Fri, 2026-07-03 Fri, 2026-09-07 Mon, 2026-11-26 Thu
- `21:33:41` of them, 8 are followed by a later file (so the day was no session); 0 are newer than the newest file: []
- `21:33:41`     the stand-in for 2026-06-19: nothing
- `21:33:41`     the stand-in for 2026-07-03: nothing
- `21:33:41`     the stand-in for 2026-09-07: nothing
- `21:33:42`     the stand-in for 2026-11-26: nothing
- `21:33:42` the newest file's envelope: keys ['adjusted', 'count', 'queryCount', 'request_id', 'resultsCount', 'status']; resultsCount 12640; a stand-in block: False
- `21:33:42` the forming-bar file: keys ['as_of', 'delay_minutes', 'engine', 'fields', 'generated_at', 'n', 'rows', 'session', 'source', 't', 'version']; 0 rows; first row keys None; says {"session": "2026-12-04", "as_of": "2026-12-04T21:40:28+00:00", "generated_at": "2026-12-04T21:55:28+00:00", "source": "polygon snapshot v2 (all US tickers, 15-minute delayed): day o/h/l/c/v/vw per ticker, updated stamp"}
## 1b. what Massive itself answers for a day without a session

- `21:33:43` Massive, a holiday (2026-11-26): HTTP 200, 111 bytes, keys ['adjusted', 'queryCount', 'request_id', 'resultsCount', 'status'], resultsCount 0, queryCount 0, status OK, results absent
- `21:33:43` Massive, a Saturday (2026-12-05): HTTP 200, 111 bytes, keys ['adjusted', 'queryCount', 'request_id', 'resultsCount', 'status'], resultsCount 0, queryCount 0, status OK, results absent
- `21:33:43` Massive, the coins' day of a Saturday (2026-12-05): HTTP 200, 49,202 bytes, keys ['adjusted', 'count', 'queryCount', 'request_id', 'results', 'resultsCount', 'status'], resultsCount 383, queryCount 383, status OK, results 383 rows
## 2. the coins' day file

- `21:33:43` coin day files: the shelf keeps 0 (- .. -), the Polygon bank 43 (2026-10-23 .. 2026-12-05)
- `21:33:43` days of the last 262 kept by neither: 219 - 2026-09-24, 2026-09-25, 2026-09-26, 2026-09-27, 2026-09-28, 2026-09-29, 2026-09-30, 2026-10-01, 2026-10-02, 2026-10-03, 2026-10-04, 2026-10-05, 2026-10-06, 2026-10-07, 2026-10-08, 2026-10-09, 2026-10-10, 2026-10-11, 2026-10-12, 2026-10-13, 2026-10-14, 2026-10-15, 2026-10-16, 2026-10-17, 2026-10-18, 2026-10-19, 2026-10-20, 2026-10-21, 2026-10-22, 2026-10-31
- `21:33:44`     2026-12-05: shelf - | bank 12-06 11:20 | the stand-in: an answer of 48,272 bytes
- `21:33:44`     2026-12-04: shelf - | bank 12-06 11:44 | the stand-in: an answer of 48,346 bytes
- `21:33:44`     2026-12-03: shelf - | bank 12-05 13:44 | the stand-in: an answer of 48,444 bytes
- `21:33:44`     the oldest and middle days not kept: ['2026-03-19', '2026-03-20', '2026-03-21', '2026-07-06', '2026-07-07']
## 3. one ticker's bars: what the warehouse holds of the names that trade

- `21:33:53` the price bank keeps 18583 files; the warehouse's own per-ticker folder 21260 (for example ['data/warm/polygon-full/eod/A.json.gz', 'data/warm/polygon-full/eod/AA.json.gz', 'data/warm/polygon-full/eod/AAA.json.gz'])
- `21:33:53` in the price bank, fresh                                    12116 tickers,  99.86% of the dollars traded; 12116 of them in the warehouse's own per-ticker folder
- `21:33:53` not a name the stand-in reads                                 377 tickers,   0.07% of the dollars traded; 377 of them in the warehouse's own per-ticker folder
- `21:33:53`       largest: ORCLpD $185m, BApA $31m, NEEpT $15m, NEEpS $14m, BNYpK $13m, PCGpX $13m, GSpD $11m, JPMpL $11m, WFCpL $11m, BACpL $9m, HPEpC $9m, WFCpZ $8m, ALLpH $8m, JPMpC $8m, ARESpB $8m, JPMpD $7m, MSpP $7m, BACpM $6m, JPMpM $6m, BACpB $6m, BACpK $6m, MSpI $5m, DUKpA $5m, COFpI $5m, TpC $4m, NEEpU $4m, COFpJ $4m, GSpA $4m
- `21:33:53` not in the price bank                                         142 tickers,   0.07% of the dollars traded; 142 of them in the warehouse's own per-ticker folder
- `21:33:53`       largest: ET $125m, ANUU $118m, DDS $86m, CECO $66m, ANTT $63m, ANTZ $48m, TXCP $39m, ANSS $29m, SUN $20m, IBOC $17m, USAC $8m, CLAU $6m, OBK $5m, ILS $5m, SKYD.WS $4m, RVI $4m, NTH $3m, ATHX $2m, BURU $1m, MRVQ $1m, FDVS $1m, IBLY $0m, AOMD $0m, OXY.WS $0m, QUAT $0m, ACSM $0m, PWRX $0m, VVPL $0m
- `21:33:53` in the price bank, file not written for 7 days or more          5 tickers,   0.01% of the dollars traded; 5 of them in the warehouse's own per-ticker folder
- `21:33:53`       largest: CFR $59m, CTAG $0m, MBSX $0m, SUMAU $0m, NICO $0m
- `21:33:57`     of the 40 largest 'not in the price bank', the stand-in answers a 35-day range for 0
- `21:33:58`     of the 40 largest 'in the price bank, file not written for 7 days or more', the stand-in answers a 35-day range for 5
- `21:33:58`     of the 40 largest 'not a name the stand-in reads', the stand-in answers a 35-day range for 0
## 3b. the engines that still send bars on

- `21:34:34` liquidity profile: 230 names asked, the stand-in has nothing for 8: BK (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); CMA (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); EA (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); FI (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); MMC (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); ROKU (in the price bank, file of 2026-10-25); SQ (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); WBD (not in the price bank (the warehouse's own folder has it); did not trade on the newest session)
- `21:34:36` factor risk, its seven funds: nothing for none of them
- `21:35:09` factor risk, the firm book: 224 symbols (not printed), the stand-in has nothing for 9 - by reason: {'not in the price bank': 9}
- `21:35:09`     shapes of those symbols: {'plain': 9}
- `21:35:10` deal scanner: 6 names in its document (keys ['base_rates', 'by_cap', 'by_event', 'by_sector', 'capital_structure_context', 'coverage', 'deals', 'disclaimer', 'elapsed_s', 'engine', 'generated_at', 'history']), nothing for 3: GMGT (not in the price bank; did not trade on the newest session); HSC (not in the price bank (the warehouse's own folder has it); did not trade on the newest session); TMPTF (not in the price bank; did not trade on the newest session)
- `21:36:09` corporate actions: 5636 names in its index (keys ['covered', 'generated_at', 'schema_version', 'tickers', 'universe']); bars as traded for 2026-12-04 asked for a spread of 240: nothing for 2 - {'in the price bank': 2}; for example GCTK (in the price bank, file of 2026-11-02); GFGF (in the price bank, file of 2026-10-25)
- `21:36:09`     of those, 2 are in the price bank (so it is the split history the shelf lacks): ['GCTK', 'GFGF']
## 4. did each of these run in the last three days

- `21:36:10`     justhodl-breadth-thrust              LEFTOVER   3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:10`     justhodl-ma200-reclaim               LEFTOVER   1 runs in three days, 0 errors; hours (UTC) ['20']; last 12-04 20:00
- `21:36:11`     justhodl-supply-chain-graph          LEFTOVER   3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:11`     justhodl-crypto-ma200                LEFTOVER   3 runs in three days, 0 errors; hours (UTC) ['00']; last 12-06 00:00
- `21:36:12`     justhodl-corporate-actions           LEFTOVER   3 runs in three days, 0 errors; hours (UTC) ['05']; last 12-06 05:00
- `21:36:13`     justhodl-deal-scanner                LEFTOVER   3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:13`     justhodl-factor-risk                 LEFTOVER   3 runs in three days, 0 errors; hours (UTC) ['01']; last 12-06 01:00
- `21:36:14`     justhodl-liquidity-profile           LEFTOVER   1 runs in three days, 0 errors; hours (UTC) ['21']; last 12-04 21:00
- `21:36:14`     justhodl-risk-regime                 LEFTOVER 104 runs in three days, 0 errors; hours (UTC) ['13', '14', '15', '16', '17', '18', '19', '20', '21']; last 12-05 21:00
- `21:36:15`     justhodl-benzinga-earnings             3 runs in three days, 0 errors; hours (UTC) ['10']; last 12-06 10:00
- `21:36:16`     justhodl-brief-compiler               21 runs in three days, 0 errors; hours (UTC) ['01', '15', '16', '17', '18', '21']; last 12-06 18:00
- `21:36:16`     justhodl-equity-research             155 runs in three days, 0 errors; hours (UTC) ['00', '01', '03', '04', '05', '06', '07', '08', '09', '10', '11', '14']; last 12-06 16:00
- `21:36:17`     justhodl-estimate-revisions           18 runs in three days, 18 errors; hours (UTC) ['11', '12', '13']; last 12-06 13:00
- `21:36:17`     justhodl-etf-constituents              3 runs in three days, 0 errors; hours (UTC) ['22']; last 12-05 22:00
- `21:36:18`     justhodl-etf-fund-flows                3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:19`     justhodl-etf-global-desk               3 runs in three days, 0 errors; hours (UTC) ['22']; last 12-05 22:00
- `21:36:19`     justhodl-fleet-monitor                 3 runs in three days, 0 errors; hours (UTC) ['01']; last 12-06 01:00
- `21:36:20`     justhodl-flow-lookthrough              3 runs in three days, 0 errors; hours (UTC) ['22']; last 12-05 22:00
- `21:36:21`     justhodl-liquidity-inflection          3 runs in three days, 0 errors; hours (UTC) ['11']; last 12-06 11:00
- `21:36:21`     justhodl-options-flow-scanner          3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:22`     justhodl-polygon-bank                 39 runs in three days, 0 errors; hours (UTC) ['03', '04', '05', '06', '07', '10', '11', '12', '13', '14', '15', '22']; last 12-06 14:00
- `21:36:23`     justhodl-polygon-daily-snapshot        3 runs in three days, 0 errors; hours (UTC) ['20']; last 12-06 20:00
- `21:36:23`     justhodl-polygon-full                  3 runs in three days, 0 errors; hours (UTC) ['01']; last 12-06 01:00
- `21:36:24`     justhodl-polygon-today               101 runs in three days, 0 errors; hours (UTC) ['13', '14', '15', '16', '17', '18', '19', '20', '21']; last 12-04 21:00
- `21:36:25`     justhodl-provider-catalog              3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:25`     justhodl-signal-logger                 3 runs in three days, 0 errors; hours (UTC) ['21']; last 12-05 21:00
- `21:36:26`     justhodl-symdir                      2218 runs in three days, 0 errors; hours (UTC) ['04', '05', '06', '12', '13', '14', '15', '16', '17', '18', '19', '20']; last 12-06 20:00
- `21:36:26`     justhodl-tv-bars                     104 runs in three days, 0 errors; hours (UTC) ['01', '18', '19', '22', '23']; last 12-06 19:00
- `21:36:27`     justhodl-polygon-eod                   3 runs in three days, 0 errors; hours (UTC) ['02']; last 12-06 02:00
- `21:36:28`     justhodl-us-eod                        3 runs in three days, 0 errors; hours (UTC) ['02']; last 12-06 02:00
- `21:36:29`     justhodl-exchange-bars                 3 runs in three days, 0 errors; hours (UTC) ['23']; last 12-05 23:00
- `21:36:29`     justhodl-prospective-evaluator         3 runs in three days, 0 errors; hours (UTC) ['06']; last 12-06 06:00
- `21:36:30`     justhodl-tradingview                   9 runs in three days, 0 errors; hours (UTC) ['11', '20', '21']; last 12-06 20:00
- `21:36:30`     justhodl-daily-report-v3               6 runs in three days, 0 errors; hours (UTC) ['14', '16']; last 12-06 16:00
- `21:36:31`     justhodl-portfolio-snapshot           12 runs in three days, 12 errors; hours (UTC) ['15', '21']; last 12-06 15:00
