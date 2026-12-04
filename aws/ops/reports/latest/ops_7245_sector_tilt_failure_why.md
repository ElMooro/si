# ops 7245 - why the sector tilt engine fails (read only)

**Status:** success  
**Duration:** 18.0s  
**Finished:** 2026-12-04T01:30:52+00:00  

## Log
## 1. what starts them, and their runs of the last 40 hours

- `01:30:34` justhodl-sector-tilt: code of 2026-12-03T04:01:45 | rules: none | schedules: ['justhodl-sector-tilt-research-hourly DISABLED']
- `01:30:35`     12-02 18:06:39 run 18.4 s
- `01:30:35`     12-03 18:06:23 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence Traceback (most recent call last):   File "/var/task/lambda_function.py", line 30, in lambda_handler     result=run(client,bucket,event.get('request_id',execution_id),execution_id)   File "/var/task/sector_tilt
- `01:30:35`     12-03 18:06:23 run 2.2 s
- `01:30:35`     12-03 18:07:25 run 0.2 s
- `01:30:35` justhodl-sector-rotation: code of 2026-12-03T04:01:14 | rules: ['justhodl-sector-rotation-6h DISABLED cron(12 18 * * ? *)', 'justhodl-sector-rotation-hourly ENABLED cron(38 18 * * ? *)', 'justhodl-sector-rotation-sched DISABLED cron(5 21 ? * MON-FRI *)'] | schedules: none
- `01:30:35`     12-02 18:38:33 run 16.0 s
- `01:30:36`     12-03 18:38:33 run 16.6 s
- `01:30:36` justhodl-sector-flow-state: code of 2026-12-03T04:00:42 | rules: ['justhodl-sector-flow-state-sched ENABLED cron(15 21 ? * MON-FRI *)', 'sector-flow-state-hourly DISABLED cron(20 14 * * ? *)'] | schedules: none
- `01:30:36`     12-02 21:16:40 run 60.5 s
- `01:30:37`     12-03 21:16:38 run 58.9 s
- `01:30:38` justhodl-sector-capital-fusion: code of 2026-12-03T03:59:42 | rules: ['justhodl-sector-capital-fusion-sched ENABLED cron(37 23 ? * MON-FRI *)', 'sector-capital-fusion-hourly DISABLED cron(45 20 * * ? *)'] | schedules: none
- `01:30:38`     12-02 23:38:20 run 54.6 s
- `01:30:38`     12-03 23:38:19 run 53.3 s
- `01:30:39` justhodl-daily-report-v3: code of 2026-12-03T03:30:07 | rules: ['justhodl-daily-8am DISABLED cron(0 13 ? * MON-FRI *)', 'justhodl-daily-v3 ENABLED rate(1 day)'] | schedules: none
- `01:30:40`     12-02 15:37:49 run 367.0 s
- `01:30:40`     12-02 16:35:25 run 86.6 s
- `01:30:40`     12-03 15:42:46 run 663.7 s
- `01:30:40`     12-03 16:35:54 run 115.6 s
## 2. the tilt engine's own run, phase by phase (writes kept in memory)

- `01:30:41` data/sector-rotation.json: 3,454,160 B; generated 2026-12-03T18:38:20; contract sector-native-research.v1; keys ['benchmark_dates', 'call', 'calls_eligible', 'contract', 'dependency_graph', 'execution_eligible', 'forecast_qualified', 'generated_at', 'macro_context', 'methodology', 'observations', 'portfolio_action', 'quality', 'ratios']
- `01:30:47` compiled: generated 2026-12-04T01:30:42, quality {"status": "source_within_age_ceiling", "independent_investment_votes": 0, "portfolio_positions_supplied": false, "forecast_validation_established": false}
- `01:30:51` ✅ the run goes through from this checkout (8 writes kept in memory, none in the bucket)
## 3. the originals the sector packet stands on

- `01:30:51` the packet's replay block: 200 B; keys ['manifest_key', 'output_sha256']
- `01:30:51` addresses named inside the whole packet, by folder: {"data/evidence/polygon/": 28, "data/sector-research/runs/": 1}
- `01:30:52` its run manifest: contract sector-native-replay.v1, generated 2026-12-03T18:38:20, keys ['compilers', 'contract', 'generated_at', 'input', 'output', 'output_sha256', 'scope']
- `01:30:52`     manifest names data/sector-research/compilers/ x8
- `01:30:52`     manifest names data/sector-research/inputs/ x1
- `01:30:52`     manifest names data/sector-research/outputs/ x1
- `01:30:52`     its inputs name: {}
- `01:30:52`     providers named in its inputs: []; origin kinds: []
- `01:30:52` the switch now: {"massive": "first", "except": ["justhodl-daily-report-v3"], "set_at": "2026-12-04T01:00:46+00:00", "set_by": "ops_7205_warehouse_first_whole_fleet", "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what 
