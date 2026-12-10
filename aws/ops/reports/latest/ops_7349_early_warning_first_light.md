# ops 7349 - the early-warning engine: deployed, and its first reading (apply once)

**Status:** success  
**Duration:** 147.3s  
**Finished:** 2026-12-10T21:21:23+00:00  

## Data

| hand_runs | status |
|---|---|
| 1 | GREEN |

## Log
## A. what is deployed

- `21:18:56` justhodl-early-warning: code of 2026-12-10T21:17:56; state Active; 1024 MB, 900 s; handler lambda_function.lambda_handler; runtime python3.12
- `21:18:56` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, ew_common.py, ew_money.py, ew_industry.py, ew_hazards.py), and the function is Active
- `21:18:56` ✅ its schedule justhodl-early-warning-daily: cron(30 4 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list and schedule list

- `21:18:58` ✅ the bucket's engine list is the repository's: 958 engines (previous copy backed up privately under 20261210T211856Z)
- `21:18:58` ✅ the bucket's schedule list now declares justhodl-early-warning-daily (486 schedules; previous copy backed up privately under 20261210T211856Z)
- `21:18:59` ✅ a failed scheduled run of justhodl-early-warning is not retried (it would ask every source again)
## C. the first reading, once

- `21:18:59` before: a stranger gets 403 for the overview
- `21:21:20` justhodl-early-warning ran 142 s; status 200; function error None
- `21:21:20` its answer: {"ok": true, "engine": "justhodl-early-warning", "version": "1.0.0", "dry_run": false, "at": "2026-12-10T21:19:00Z", "sections_ok": 11, "sections": 12, "flags": {"alert": 0, "warn": 2, "boom": 4}, "problems": ["disasters: outside GDACS's visiting hours (04:00-06:45 UTC); read on the scheduled run"], "requests": 49, "written": 17, "seconds": 140.7}
- `21:21:20` ✅ the engine read 11 of 12 sources in one run (49 requests)
- `21:21:21` ✅ the overview: 12 readings, flags {"alert": 0, "warn": 2, "boom": 4}
- `21:21:21`    ok  bank-funding: US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)
- `21:21:21`    ok  bankruptcies: US bankruptcy filings, quarter to 2026-Q3: 161445.0 total, 8.48% on the year
- `21:21:21`    ok  business-formation: US likely-employer business applications, 2026-10: 3.65% on the year (3 months); fastest: Finance and insurance 20.43%, Retail trade 15.84%, Management of companies 14.42%
- `21:21:21`    ok  china-fx: China's banks, 2026-10: bought $270.2bn of FX from clients and sold $215.2bn (net 55.0)
- `21:21:21`    ok  cyber: 46 vulnerabilities newly seen exploited in 30 days (40 the 30 before; 2 used in ransomware)
- `21:21:21`    NOT disasters: outside GDACS's visiting hours (04:00-06:45 UTC); read on the scheduled run
- `21:21:21`    ok  earthquakes: 93 earthquakes of M4.5+ this week; 2 of M6+; 0 near an exposure zone
- `21:21:21`    ok  global-liquidity: Dollar credit to non-banks outside the US: $15143.76bn, 8.05% on the year (2026-Q2); to emerging economies 8.71%
- `21:21:21`    ok  machinery-orders: Japan machinery orders, 2026-09: core private 15.01% on the year (3 months), overseas 47.51%
- `21:21:21`    ok  oil-flows: JODI crude, 2026-09: reporting producers -5.33% on the year, exports -8.57%, Asian buyers' imports -6.37%
- `21:21:21`    ok  private-raises: Form D, 2026-Q3: 10291 new private-offering notices (14.71% on the year); fastest-growing: Manufacturing 75.86%, Computers 71.43%, Other Energy 48.28%
- `21:21:21`    ok  reserves: Dollar share of allocated world FX reserves: 57.13% (2026-Q1), -1.25 points on the year
- `21:21:21`    flag warn [bank-funding] 7 US bank failures in the last 12 months against 2 the year before
- `21:21:21`    flag warn [oil-flows] Crude exports from reporting countries are down 8.57% on the year (2026-09): supply is tightening
- `21:21:21`    flag boom [machinery-orders] Japan's core machinery orders are up 15.01% on the year: a capital-spending upswing about six months out
- `21:21:21`    flag boom [machinery-orders] Overseas orders for Japanese machinery are up 47.51% on the year: the world's capex cycle is turning up
- `21:21:21`    flag boom [machinery-orders] Japanese orders for electronic and communication equipment are up 58.03% on the year (unusually fast)
- `21:21:21`    flag boom [private-raises] Private raises in Manufacturing: 102 new Form D notices in 2026-Q3, up 75.86% on the year
- `21:21:21`    note: disasters: outside GDACS's visiting hours (04:00-06:45 UTC); read on the scheduled run
- `21:21:21` ✅ a stranger can read the overview: 200
- `21:21:21` ✅ a stranger can read data/early-warning/bank-funding.json: 200
- `21:21:21` ✅ a stranger can read data/early-warning/bankruptcies.json: 200
- `21:21:21` ✅ a stranger can read data/early-warning/business-formation.json: 200
- `21:21:21` ✅ a stranger can read data/early-warning/china-fx.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/cyber.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/earthquakes.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/global-liquidity.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/machinery-orders.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/oil-flows.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/private-raises.json: 200
- `21:21:22` ✅ a stranger can read data/early-warning/reserves.json: 200
- `21:21:23`    the warm folder (kept between runs): a stranger gets 200 for the run state
- `21:21:23`    state: {"at": "2026-12-10T21:19:00Z", "version": "1.0.0", "requests": 49, "seconds": 140.7}
## Verdict

- `21:21:23` ✅ the early-warning engine is live with its first reading
