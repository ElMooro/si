# ops 13207 - why 10 outputs crossed the 7-day line since the Dec 20 health run (owners' metrics, schedules, log tails, early-warning's own state; read-only)

**Status:** success  
**Duration:** 12.4s  
**Finished:** 2026-12-21T11:22:15+00:00  

## Data

| 13f-book | china-money | early-warning | early_warning_overview_age_h | early_warning_sections | early_warning_state_at | etf-issuer-holdings | fast-filings | korea-trade |
|---|---|---|---|---|---|---|---|---|
| RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | 6.8 | 13 | 2026-12-21T04:30:46Z | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING |

## Log
## A. early-warning: every declared key's age and the engine's own _state marks

- `11:22:03` data/early-warning.json: 6.8 h (0.3 d)
- `11:22:03` data/early-warning/bank-funding.json: 178.9 h (7.5 d)
- `11:22:03` data/early-warning/bankruptcies.json: 6.8 h (0.3 d)
- `11:22:03` data/early-warning/business-formation.json: 174.8 h (7.3 d)
- `11:22:03` data/early-warning/china-fx.json: 126.8 h (5.3 d)
- `11:22:03` data/early-warning/cyber.json: 30.8 h (1.3 d)
- `11:22:03` data/early-warning/disasters.json: 6.8 h (0.3 d)
- `11:22:03` data/early-warning/earthquakes.json: 6.8 h (0.3 d)
- `11:22:03` data/early-warning/global-liquidity.json: 174.9 h (7.3 d)
- `11:22:03` data/early-warning/internet-outages.json: 6.8 h (0.3 d)
- `11:22:03` data/early-warning/machinery-orders.json: 126.8 h (5.3 d)
- `11:22:03` data/early-warning/oil-flows.json: 174.8 h (7.3 d)
- `11:22:04` data/early-warning/private-raises.json: 174.8 h (7.3 d)
- `11:22:04` data/early-warning/reserves.json: 126.8 h (5.3 d)
- `11:22:04` data/warm/early-warning/_state.json: 6.8 h (0.3 d)
- `11:22:04` _state: at 2026-12-21T04:30:46Z | version 1.2.0 | requests 14
- `11:22:04`   mark _overview: "***"
- `11:22:04`   mark bank-funding: "***"
- `11:22:04`   mark bankruptcies: "***"
- `11:22:04`   mark business-formation: "***"
- `11:22:04`   mark china-fx: "***"
- `11:22:04`   mark cyber: "***"
- `11:22:04`   mark disasters: "***"
- `11:22:04`   mark earthquakes: "***"
- `11:22:04`   mark global-liquidity: "***"
- `11:22:04`   mark internet-outages: "***"
- `11:22:04`   mark machinery-orders: "***"
- `11:22:04`   mark oil-flows: "***"
- `11:22:04`   mark private-raises: "***"
- `11:22:04`   mark reserves: "***"
- `11:22:04` overview generated_at 2026-12-21T04:30:46Z | 13 sections
- `11:22:04`   bank-funding: status True | as_of 2026-Q3 | US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)
- `11:22:04`   bankruptcies: status True | as_of 2026-Q3 | US bankruptcy filings, quarter to 2026-Q3: 161445.0 total, 8.48% on the year
- `11:22:04`   business-formation: status True | as_of 2026-11 | US likely-employer business applications, 2026-11: 2.48% on the year (3 months); fastest: Finance and insurance 22.41%, Retail trade 14.47%, Management of compa
- `11:22:04`   china-fx: status True | as_of 2026-11 | China's banks, 2026-11: bought $288.1bn of FX from clients and sold $234.9bn (net 53.2)
- `11:22:04`   cyber: status True | as_of 2026-12-18 | 71 vulnerabilities newly seen exploited in 30 days (36 the 30 before; 1 used in ransomware)
- `11:22:04`   disasters: status True | as_of 2026-12-21 | 6 orange or red disaster alerts in 30 days (0 red)
- `11:22:04`   earthquakes: status True | as_of 2026-12-21 | 109 earthquakes of M4.5+ this week; 1 of M6+; 0 near an exposure zone
- `11:22:04`   global-liquidity: status True | as_of 2026-Q2 | Dollar credit to non-banks outside the US: $15143.76bn, 8.05% on the year (2026-Q2); to emerging economies 8.71%
- `11:22:04`   internet-outages: status True | as_of 2026-12-21 | 1 internet outages recorded in the past week (0 still going); 0 in watched countries; causes: unknown 1
- `11:22:04`   machinery-orders: status True | as_of 2026-10 | Japan machinery orders, 2026-10: core private 13.71% on the year (3 months), overseas 44.29%
- `11:22:04`   oil-flows: status True | as_of 2026-09 | JODI crude, 2026-09: reporting producers -5.33% on the year, exports -8.57%, Asian buyers' imports -6.37%
- `11:22:04`   private-raises: status True | as_of 2026-Q3 | Form D, 2026-Q3: 10291 new private-offering notices (14.71% on the year); fastest-growing: Manufacturing 75.86%, Computers 71.43%, Other Energy 48.28%
- `11:22:04`   reserves: status True | as_of 2026-Q2 | Dollar share of allocated world FX reserves: 56.7% (2026-Q2), -0.24 points on the year
## B. the other newly-dead documents

- `11:22:04` data/fast-filings.json: 191.3 h (8.0 d)
- `11:22:04` data/13f-security-master.json: 187.6 h (7.8 d)
- `11:22:04` data/13f-book.json: 18.7 h (0.8 d)
- `11:22:04` data/warm/korea-trade/releases.json.gz: 176.0 h (7.3 d)
- `11:22:04` data/korea-trade.json: 8.0 h (0.3 d)
- `11:22:04` data/_state/ishares-product-map.json: 175.4 h (7.3 d)
- `11:22:04` data/warm/china-money/panel.json.gz: 168.2 h (7.0 d)
- `11:22:04` data/china-money.json: 0.2 h (0.0 d)
## C. owners: 14-day metrics, configuration, schedule, newest log stream

- `11:22:04` ---- justhodl-fast-filings
- `11:22:05` daily inv/err/thr (max duration s): 12-07 1/0/0 (73s), 12-08 1/0/0 (73s), 12-09 1/0/0 (76s), 12-10 1/0/0 (69s), 12-11 1/0/0 (81s), 12-12 1/0/0 (69s), 12-13 1/0/0 (64s)
- `11:22:06` config: last modified 2026-12-14T05:39:13.000+0000 | runtime python3.12 | timeout 240s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names []
- `11:22:06` eventbridge schedules (0): none by this name prefix
- `11:22:06` newest log stream: last event 2026-12-13T12:01+00:00 (191.3 h ago)
- `11:22:07`   | REPORT RequestId: ***	Duration: 64057.13 ms	Billed Duration: 64575 ms	Memory Size: 512 MB	Max Memory Used: 99 MB	Init Duration: 517.50 ms	
XRAY TraceId: ***	SegmentId: fdd8aa6eba15242e	Sampled: true
- `11:22:07` verdict: RUNNING, NOT REWRITING (7 invocations, 0 errors; last ran 12-13) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:22:07` ---- justhodl-13f-book
- `11:22:08` daily inv/err/thr (max duration s): 12-07 3/0/0 (21s), 12-08 3/0/0 (21s), 12-09 3/0/0 (21s), 12-10 3/0/0 (21s), 12-11 3/0/0 (21s), 12-12 3/0/0 (20s), 12-13 3/0/0 (21s), 12-14 3/0/0 (21s), 12-15 3/0/0 (27s), 12-16 3/0/0 (23s), 12-17 3/0/0 (29s), 12-18 3/0/0 (28s), 12-19 3/0/0 (27s), 12-20 3/0/0 (21s)
- `11:22:08` config: last modified 2026-12-07T20:53:23.000+0000 | runtime python3.12 | timeout 300s | memory 2048 MB | reserved concurrency None | state Active | layers [] | env var names ['CONCENTRATED_MAX', 'HEDGE_OPTION_ROWS', 'OUT_KEY', 'S3_BUCKET']
- `11:22:08` eventbridge schedules (1): justhodl-13f-book-daily ENABLED cron(37 16 * * ? *)
- `11:22:08` newest log stream: last event 2026-12-20T16:37+00:00 (18.7 h ago)
- `11:22:08`   | etf classes learned: 0 fund-like tickers unknown to the table, looked up 0, banked 0, classed 0, unknown label 0, errors 0, 0.0s
- `11:22:08`   | AQR: 2026-09-30 13F-HR | eq 4057 opt 0 debt 0 | $337.41B | status CURRENT []
- `11:22:08`   | 13f-book: 18 managers, cohort 15, concentrated 6, cohort equity $1551.1B, master 9111/9259 resolved (99.9% of value), 2438873 bytes, 20.6s, errors 0
- `11:22:08`   | REPORT RequestId: ***	Duration: 20930.59 ms	Billed Duration: 21558 ms	Memory Size: 2048 MB	Max Memory Used: 1008 MB	Init Duration: 626.81 ms	
XRAY TraceId: ***	SegmentId: 284d3bada0bb79c0	Sampled: true
- `11:22:08` verdict: RUNNING, NOT REWRITING (42 invocations, 0 errors; last ran 12-20) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:22:08` ---- justhodl-early-warning
- `11:22:09` daily inv/err/thr (max duration s): 12-10 3/0/0 (141s), 12-11 1/0/0 (104s), 12-12 1/0/0 (71s), 12-13 1/0/0 (74s), 12-14 2/0/0 (100s), 12-15 1/0/0 (68s), 12-16 1/0/0 (85s), 12-17 1/0/0 (62s), 12-18 1/0/0 (37s), 12-19 1/0/0 (79s), 12-20 1/0/0 (88s), 12-21 1/0/0 (56s)
- `11:22:10` config: last modified 2026-12-14T00:25:13.000+0000 | runtime python3.12 | timeout 900s | memory 1024 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:22:10` eventbridge schedules (1): justhodl-early-warning-daily ENABLED cron(30 4 * * ? *)
- `11:22:10` newest log stream: last event 2026-12-21T04:31+00:00 (6.8 h ago)
- `11:22:10`   | [early-warning] {"waiting": [], "ok": true, "engine": "justhodl-early-warning", "version": "1.2.0", "dry_run": false, "at": "2026-12-21T04:30:46Z", "sections_ok": 13, "sections": 13, "flags": {"alert": 0, "warn": 3, "boom": 5}, "problems": 
- `11:22:10` verdict: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:22:10` ---- justhodl-korea-trade
- `11:22:11` daily inv/err/thr (max duration s): 12-07 1/0/0 (154s), 12-08 1/0/0 (452s), 12-09 1/0/0 (393s), 12-10 1/0/0 (411s), 12-11 1/0/0 (162s), 12-12 1/0/0 (159s), 12-13 1/0/0 (52s), 12-14 1/0/0 (38s), 12-15 1/0/0 (6s), 12-16 1/0/0 (6s), 12-17 1/0/0 (6s), 12-18 1/0/0 (6s), 12-19 1/0/0 (6s), 12-20 1/0/0 (7s), 12-21 1/0/0 (6s)
- `11:22:11` config: last modified 2026-12-13T04:11:44.000+0000 | runtime python3.12 | timeout 900s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:22:11` eventbridge schedules (1): justhodl-korea-trade-daily ENABLED cron(20 3 * * ? *)
- `11:22:11` newest log stream: last event 2026-12-21T03:20+00:00 (8.0 h ago)
- `11:22:12`   | [korea-trade] {"ok": true, "engine": "justhodl-korea-trade", "version": "1.2.0", "dry_run": false, "at": "2026-12-21T03:20:02Z", "month": "2026-11", "months": 39, "read_this_run": [], "requests": 1, "problems": 0, "written": 2, "headline": 
- `11:22:12`   | REPORT RequestId: ***	Duration: 6469.04 ms	Billed Duration: 6685 ms	Memory Size: 512 MB	Max Memory Used: 95 MB	Init Duration: 215.90 ms	
XRAY TraceId: ***	SegmentId: b1220902832bdf99	Sampled: true
- `11:22:12` verdict: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:22:12` ---- justhodl-etf-issuer-holdings
- `11:22:13` daily inv/err/thr (max duration s): 12-07 1/0/0 (162s), 12-08 1/0/0 (161s), 12-09 1/0/0 (163s), 12-10 1/0/0 (162s), 12-11 1/0/0 (162s), 12-12 1/0/0 (160s), 12-13 1/0/0 (162s), 12-14 1/0/0 (163s), 12-15 1/0/0 (161s), 12-16 1/0/0 (162s), 12-17 1/0/0 (163s), 12-18 1/0/0 (164s), 12-19 1/0/0 (172s), 12-20 1/0/0 (160s), 12-21 1/0/0 (161s)
- `11:22:13` config: last modified 2026-10-01T12:36:13.000+0000 | runtime python3.12 | timeout 600s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names []
- `11:22:13` eventbridge schedules (1): justhodl-etf-issuer-holdings-daily DISABLED cron(0 4 * * ? *)
- `11:22:13` newest log stream: last event 2026-12-21T04:03+00:00 (7.3 h ago)
- `11:22:13`   | REPORT RequestId: ***	Duration: 161462.38 ms	Billed Duration: 161732 ms	Memory Size: 512 MB	Max Memory Used: 476 MB	Init Duration: 268.86 ms	
XRAY TraceId: ***	SegmentId: 3957084beaf2e135	Sampled: true
- `11:22:13` verdict: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:22:13` ---- justhodl-china-money
- `11:22:14` daily inv/err/thr (max duration s): 12-07 2/0/0 (142s), 12-08 1/0/0 (17s), 12-09 1/0/0 (16s), 12-10 1/0/0 (14s), 12-11 1/0/0 (16s), 12-12 1/0/0 (15s), 12-13 1/0/0 (15s), 12-14 1/0/0 (16s), 12-15 1/0/0 (17s), 12-16 1/0/0 (17s), 12-17 1/0/0 (19s), 12-18 1/0/0 (16s), 12-19 1/0/0 (15s), 12-20 1/0/0 (15s), 12-21 1/0/0 (15s)
- `11:22:15` config: last modified 2026-12-07T09:55:35.000+0000 | runtime python3.12 | timeout 600s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:22:15` eventbridge schedules (1): justhodl-china-money-daily ENABLED cron(10 11 * * ? *)
- `11:22:15` newest log stream: last event 2026-12-21T11:10+00:00 (0.2 h ago)
- `11:22:15`   | [china-money] {"ok":true,"engine":"justhodl-china-money","version":"1.0.0","dry_run":false,"at":"2026-12-21T11:10:50Z","beijing_day":"2026-12-21","requests":7,"refused":0,"stopped":null,"problems":[],"figures_changed":{},"month":"2026-11","
- `11:22:15`   | REPORT RequestId: ***	Duration: 14906.75 ms	Billed Duration: 15064 ms	Memory Size: 512 MB	Max Memory Used: 95 MB	Init Duration: 156.59 ms	
XRAY TraceId: ***	SegmentId: aa940c716f29756b	Sampled: true
- `11:22:15` verdict: RUNNING, NOT REWRITING (16 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
## D. summary

- `11:22:15` 13f-book: RUNNING, NOT REWRITING
- `11:22:15` china-money: RUNNING, NOT REWRITING
- `11:22:15` early-warning: RUNNING, NOT REWRITING
- `11:22:15` early_warning_overview_age_h: 6.8
- `11:22:15` early_warning_sections: 13
- `11:22:15` early_warning_state_at: 2026-12-21T04:30:46Z
- `11:22:15` etf-issuer-holdings: RUNNING, NOT REWRITING
- `11:22:15` fast-filings: RUNNING, NOT REWRITING
- `11:22:15` korea-trade: RUNNING, NOT REWRITING
- `11:22:15` ✅ owners of the 10 newly-dead outputs read; nothing changed: fast-filings RUNNING, NOT REWRITING; 13f-book RUNNING, NOT REWRITING; early-warning RUNNING, NOT REWRITING; korea-trade RUNNING, NOT REWRITING; etf-issuer-holdings RUNNING, NOT REWRITING; china-money RUNNING, NOT REWRITING
