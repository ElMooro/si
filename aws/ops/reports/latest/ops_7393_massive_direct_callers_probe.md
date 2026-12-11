# Massive cancelled: what it still answers, and who still asks it directly

**Status:** success  
**Duration:** 207.5s  
**Finished:** 2026-12-11T03:57:43+00:00  

## Data

| benzinga_earnings | daily_range | etf_constituents | etf_fund_flows | etf_profiles | grouped_day | market_status | options_contracts | prev_bar | reference_tickers | stocks_snapshot |
|---|---|---|---|---|---|---|---|---|---|---|
| 403 | 200 | 403 | 403 | 403 | 200 | 200 | 200 | 200 | 200 | 403 |

## Log
- `03:54:16` /justhodl/massive-api-key: stored (32 characters)
- `03:54:16` /justhodl/polygon/api-key: stored (32 characters)
- `03:54:16` the two parameters hold different keys; both are asked below
## 1. Massive asked straight

- `03:54:16` key 1 of 2
- `03:54:16` prev bar           HTTP 200  status=OK  results=1  
- `03:54:30` daily range        HTTP 200  status=DELAYED  results=9  
- `03:54:43` grouped day        HTTP 200  status=DELAYED  results=12682  
- `03:54:56` stocks snapshot    HTTP 403  status=NOT_AUTHORIZED  results=0  You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `03:55:09` reference tickers  HTTP 200  status=OK  results=1  
- `03:55:23` options contracts  HTTP 200  status=OK  results=1  
- `03:55:36` benzinga earnings  HTTP 403  status=ERROR  results=0  You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `03:55:49` etf constituents   HTTP 403  status=ERROR  results=0  You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `03:56:02` etf fund flows     HTTP 403  status=ERROR  results=0  You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `03:56:15` etf profiles       HTTP 403  status=ERROR  results=0  You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing
- `03:56:28` market status      HTTP 200  status=None  results=0  
- `03:56:41` key 2 of 2
- `03:56:41` prev bar           HTTP 200  status=OK  results=1  
## 2. The direct callers: runs and errors over 7 days

- `03:56:56` justhodl-benzinga-earnings            7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:56:57` justhodl-brief-compiler              49 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:56:58` justhodl-capital-flow-radar           7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:56:59` justhodl-chart-vision                 5 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:56:59` justhodl-equity-research            495 runs    0 errors  log lines naming a refusal in 2 days: 2
- `03:57:00` justhodl-estimate-revisions          42 runs   42 errors  log lines naming a refusal in 2 days: 0
- `03:57:01` justhodl-etf-constituents             7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:02` justhodl-etf-fund-flows               7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:03` justhodl-etf-global-desk              7 runs    0 errors  log lines naming a refusal in 2 days: 1
- `03:57:04` justhodl-fleet-monitor                7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:05` justhodl-flow-lookthrough             7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:07` justhodl-journal-grader               7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:08` justhodl-liquidity-inflection         7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:28` justhodl-options-flow-scanner         7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:30` justhodl-polygon-bank                90 runs    0 errors  log lines naming a refusal in 2 days: 1
- `03:57:31` justhodl-polygon-daily-snapshot       7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:32` justhodl-polygon-full                 7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:34` justhodl-polygon-today              480 runs    0 errors  log lines naming a refusal in 2 days: 1
- `03:57:35` justhodl-provider-catalog             7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:36` justhodl-self-improvement             5 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:37` justhodl-signal-logger                7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:38` justhodl-tv-bars                   3036 runs    0 errors  log lines naming a refusal in 2 days: 9
- `03:57:39` justhodl-polygon-eod                  7 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:41` justhodl-symdir                    22132 runs    0 errors  log lines naming a refusal in 2 days: 3
- `03:57:42` justhodl-daily-report-v3             14 runs    0 errors  log lines naming a refusal in 2 days: 0
- `03:57:43` justhodl-risk-regime                487 runs    0 errors  log lines naming a refusal in 2 days: 5
## 3. The stand-in switch

- `03:57:43` {"massive": "off", "except": ["justhodl-daily-report-v3", "justhodl-symdir"], "only": null, "modes": {"justhodl-risk-regime": "first"}, "set_at": "2026-12-07T22:40:24+00:00", "set_by": "ops_7278_massive_off_whole_fleet"}
