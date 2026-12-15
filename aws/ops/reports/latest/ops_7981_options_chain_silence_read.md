# ops 7981 - option-chain research chain silence (polygon-options-flow / dealer-gex) + congress-party-map; read-only

**Status:** success  
**Duration:** 11.4s  
**Finished:** 2026-12-15T11:21:14+00:00  

## Data

| dealer-gex_errorish_8d | dealer-gex_last_report | dealer-gex_reports_8d | dealer-gex_rule | massive | modes | political-stocks_errorish_8d | political-stocks_last_report | political-stocks_reports_8d | political-stocks_rule | polygon-options-flow_errorish_8d | polygon-options-flow_last_report | polygon-options-flow_reports_8d | polygon-options-flow_rule |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 12-14 21:07:07 Duration: 4352.32 ms | Max Memory Used: 101 MB | 9 | ENABLED cron(35 20 ? * MON-FRI *) | off | {"justhodl-risk-regime": "first", "justhodl-daily-report-v3": "first"} | 1 | 12-14 14:00:24 Duration: 570.32 ms | Max Memory Used: 97 MB | 8 | ENABLED cron(0 14 * * ? *) | 0 | 12-14 19:15:19 Duration: 15946.60 ms | Max Memory Used: 149 MB | 6 | ENABLED cron(15 19 ? * MON-FRI *) |

## Log
## A. the stand-in switch

- `11:21:03` data/warm/polygon-full/_switch.json (2026-12-11 16:58 UTC): {"coin_day_final_after_hours": 24, "coin_day_note": {"at": "2026-12-07T02:53:17+00:00", "by": "***", "why": "FMP finishes a coin's day about a day after it ends, at no fixed hour (ops 7281): a row is handed out only from a file written 24 h after its day"}, "except": ["justhodl-daily-report-v3", "justhodl-symdir"], "except_added": [{"at": "2026-12-07T02:29:55+00:00", "by": "***", "engine": "justhodl-symdir", "why": "its stock list is compared with an identifier the warehouse's list does not carry: auto until Massive ends"}], "first_group_off_since": "2026-12-07T00:20:24+00:00", "massive": "off
## B. justhodl-polygon-options-flow

- `11:21:03` output data/polygon-options-flow.json: 2026-12-10 19:15 UTC (4.7 d old, 1492 B)
- `11:21:03` output data/option-flow-research.json: 2026-12-10 19:15 UTC (4.7 d old, 53455 B)
- `11:21:03` rule justhodl-polygon-options-flow-hourly: ENABLED | cron(15 19 ? * MON-FRI *)
- `11:21:07` log group /aws/lambda/justhodl-polygon-options-flow since 12-07: 6 REPORT lines, 0 error-ish lines
- `11:21:07`   12-07 19:21:52 Duration: 409040.79 ms | Max Memory Used: 743 MB
- `11:21:07`   12-08 19:15:12 Duration: 8216.33 ms | Max Memory Used: 157 MB
- `11:21:07`   12-09 19:15:12 Duration: 8552.96 ms | Max Memory Used: 156 MB
- `11:21:07`   12-10 19:15:12 Duration: 8292.48 ms | Max Memory Used: 154 MB
- `11:21:07`   12-11 19:15:09 Duration: 5563.16 ms | Max Memory Used: 143 MB
- `11:21:07`   12-14 19:15:19 Duration: 15946.60 ms | Max Memory Used: 149 MB
## B. justhodl-dealer-gex

- `11:21:07` output data/dealer-gex.json: 2026-12-07 20:38 UTC (7.6 d old, 2111 B)
- `11:21:07` output data/option-population-research.json: 2026-12-07 20:38 UTC (7.6 d old, 48699 B)
- `11:21:07` rule justhodl-dealer-gex-sched: ENABLED | cron(35 20 ? * MON-FRI *)
- `11:21:10` log group /aws/lambda/justhodl-dealer-gex since 12-07: 9 REPORT lines, 0 error-ish lines
- `11:21:10`   12-07 20:38:00 Duration: 153565.09 ms | Max Memory Used: 500 MB
- `11:21:10`   12-08 20:35:31 Duration: 4153.51 ms | Max Memory Used: 98 MB
- `11:21:10`   12-09 20:35:31 Duration: 4489.85 ms | Max Memory Used: 98 MB
- `11:21:10`   12-10 20:35:30 Duration: 4122.22 ms | Max Memory Used: 97 MB
- `11:21:10`   12-10 21:07:07 Duration: 4872.81 ms | Max Memory Used: 101 MB
- `11:21:10`   12-11 20:35:31 Duration: 4807.79 ms | Max Memory Used: 101 MB
- `11:21:10`   12-11 21:07:07 Duration: 4605.94 ms | Max Memory Used: 101 MB
- `11:21:10`   12-14 20:35:31 Duration: 4548.45 ms | Max Memory Used: 101 MB
- `11:21:10`   12-14 21:07:07 Duration: 4352.32 ms | Max Memory Used: 101 MB
## B. justhodl-political-stocks

- `11:21:10` output data/congress-party-map.json: 2026-12-07 14:00 UTC (7.9 d old, 69784 B)
- `11:21:10` output data/political-stocks.json: 2026-12-14 14:00 UTC (0.9 d old, 23403 B)
- `11:21:11` rule political-stocks-daily: ENABLED | cron(0 14 * * ? *)
- `11:21:14` log group /aws/lambda/justhodl-political-stocks since 12-07: 8 REPORT lines, 1 error-ish lines
- `11:21:14`   12-07 14:00:24 Duration: 786.95 ms | Max Memory Used: 101 MB
- `11:21:14`   12-08 14:00:24 Duration: 520.64 ms | Max Memory Used: 97 MB
- `11:21:14`   12-09 14:00:24 Duration: 506.57 ms | Max Memory Used: 97 MB
- `11:21:14`   12-10 14:00:24 Duration: 474.48 ms | Max Memory Used: 97 MB
- `11:21:14`   12-11 14:00:24 Duration: 532.34 ms | Max Memory Used: 97 MB
- `11:21:14`   12-12 14:00:24 Duration: 522.46 ms | Max Memory Used: 97 MB
- `11:21:14`   12-13 14:00:24 Duration: 588.10 ms | Max Memory Used: 97 MB
- `11:21:14` ⚠   12-14 14:00:24 [political] wrote 23,403B  duration=0.3s  tickers=23  clusters=2
- `11:21:14`   12-14 14:00:24 Duration: 570.32 ms | Max Memory Used: 97 MB
## C. summary

- `11:21:14` dealer-gex_errorish_8d: 0
- `11:21:14` dealer-gex_last_report: 12-14 21:07:07 Duration: 4352.32 ms | Max Memory Used: 101 MB
- `11:21:14` dealer-gex_reports_8d: 9
- `11:21:14` dealer-gex_rule: ENABLED cron(35 20 ? * MON-FRI *)
- `11:21:14` massive: off
- `11:21:14` modes: {"justhodl-risk-regime": "first", "justhodl-daily-report-v3": "first"}
- `11:21:14` political-stocks_errorish_8d: 1
- `11:21:14` political-stocks_last_report: 12-14 14:00:24 Duration: 570.32 ms | Max Memory Used: 97 MB
- `11:21:14` political-stocks_reports_8d: 8
- `11:21:14` political-stocks_rule: ENABLED cron(0 14 * * ? *)
- `11:21:14` polygon-options-flow_errorish_8d: 0
- `11:21:14` polygon-options-flow_last_report: 12-14 19:15:19 Duration: 15946.60 ms | Max Memory Used: 149 MB
- `11:21:14` polygon-options-flow_reports_8d: 6
- `11:21:14` polygon-options-flow_rule: ENABLED cron(15 19 ? * MON-FRI *)
- `11:21:14` ✅ read-only; nothing invoked or changed
