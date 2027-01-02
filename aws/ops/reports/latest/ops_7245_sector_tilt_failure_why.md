# ops 7245 - why the sector tilt engine fails (read only)

**Status:** success  
**Duration:** 31.1s  
**Finished:** 2026-12-04T01:49:06+00:00  

## Log
## 1. what starts them, and their runs of the last 40 hours

- `01:48:36` justhodl-sector-tilt: code of 2026-12-03T04:01:45 | rules: none | schedules: ['justhodl-sector-tilt-research-hourly DISABLED']
- `01:48:37`     12-02 18:06:39 run 18.4 s
- `01:48:37`     12-03 18:06:23 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence Traceback (most recent call last):   File "/var/task/lambda_function.py", line 30, in lambda_handler     result=run(client,bucket,event.get('request_id',execution_id),execution_id)   File "/var/task/sector_tilt
- `01:48:37`     12-03 18:06:23 run 2.2 s
- `01:48:37`     12-03 18:07:25 run 0.2 s
- `01:48:38` justhodl-sector-rotation: code of 2026-12-03T04:01:14 | rules: ['justhodl-sector-rotation-6h DISABLED cron(12 18 * * ? *)', 'justhodl-sector-rotation-hourly ENABLED cron(38 18 * * ? *)', 'justhodl-sector-rotation-sched DISABLED cron(5 21 ? * MON-FRI *)'] | schedules: none
- `01:48:38`     12-02 18:38:33 run 16.0 s
- `01:48:39`     12-03 18:38:33 run 16.6 s
- `01:48:40` justhodl-sector-flow-state: code of 2026-12-03T04:00:42 | rules: ['justhodl-sector-flow-state-sched ENABLED cron(15 21 ? * MON-FRI *)', 'sector-flow-state-hourly DISABLED cron(20 14 * * ? *)'] | schedules: none
- `01:48:40`     12-02 21:16:40 run 60.5 s
- `01:48:40`     12-03 21:16:38 run 58.9 s
- `01:48:41` justhodl-sector-capital-fusion: code of 2026-12-03T03:59:42 | rules: ['justhodl-sector-capital-fusion-sched ENABLED cron(37 23 ? * MON-FRI *)', 'sector-capital-fusion-hourly DISABLED cron(45 20 * * ? *)'] | schedules: none
- `01:48:41`     12-02 23:38:20 run 54.6 s
- `01:48:42`     12-03 23:38:19 run 53.3 s
- `01:48:43` justhodl-daily-report-v3: code of 2026-12-03T03:30:07 | rules: ['justhodl-daily-8am DISABLED cron(0 13 ? * MON-FRI *)', 'justhodl-daily-v3 ENABLED rate(1 day)'] | schedules: none
- `01:48:43`     12-02 15:37:49 run 367.0 s
- `01:48:43`     12-02 16:35:25 run 86.6 s
- `01:48:44`     12-03 15:42:46 run 663.7 s
- `01:48:44`     12-03 16:35:54 run 115.6 s
## 2. the tilt engine's own run, phase by phase (writes kept in memory)

- `01:48:45` data/sector-rotation.json: 3,454,160 B; generated 2026-12-03T18:38:20; contract sector-native-research.v1; keys ['benchmark_dates', 'call', 'calls_eligible', 'contract', 'dependency_graph', 'execution_eligible', 'forecast_qualified', 'generated_at', 'macro_context', 'methodology', 'observations', 'portfolio_action', 'quality', 'ratios']
- `01:48:54` compiled: generated 2026-12-04T01:48:46, quality {"status": "source_within_age_ceiling", "independent_investment_votes": 0, "portfolio_positions_supplied": false, "forecast_validation_established": false}
- `01:49:04` ✅ the run goes through from this checkout (8 writes kept in memory, none in the bucket)
## 3. the originals the sector packet stands on

- `01:49:04` the packet's replay block: 200 B; keys ['manifest_key', 'output_sha256']
- `01:49:04` addresses named inside the whole packet, by folder: {"data/evidence/polygon/": 28, "data/sector-research/runs/": 1}
- `01:49:04` its run manifest: contract sector-native-replay.v1, generated 2026-12-03T18:38:20, keys ['compilers', 'contract', 'generated_at', 'input', 'output', 'output_sha256', 'scope']
- `01:49:04`     manifest names data/sector-research/compilers/ x8
- `01:49:04`     manifest names data/sector-research/inputs/ x1
- `01:49:04`     manifest names data/sector-research/outputs/ x1
- `01:49:04`     its inputs name: {}
- `01:49:04`     providers named in its inputs: []; origin kinds: []
## 4. the engine's own record of each request, and what may invoke it

- `01:49:04` request records under data/sector-tilt-research/requests/ in the last four days: 4
- `01:49:05`     written 11-30 18:06:38: status complete, phase complete, error None, started 2026-11-30T18:06:21, completed 2026-11-30T18:06:37, generated 2026-11-30T18:06:22
- `01:49:05`     written 12-01 18:06:40: status complete, phase complete, error None, started 2026-12-01T18:06:21, completed 2026-12-01T18:06:39, generated 2026-12-01T18:06:22
- `01:49:05`     written 12-02 18:06:40: status complete, phase complete, error None, started 2026-12-02T18:06:21, completed 2026-12-02T18:06:39, generated 2026-12-02T18:06:23
- `01:49:05`     written 12-03 18:06:24: status failed, phase compile, error native_replay_or_publication_failed, started 2026-12-03T18:06:21, completed 2026-12-03T18:06:23, generated None
- `01:49:05`     may invoke: {"Service": "events.amazonaws.com"} from rule/sector-tilt-4hourly
- `01:49:06`     schedules of any name aimed at it: ['justhodl-sector-tilt-research-hourly DISABLED (group default)']
- `01:49:06`         justhodl-sector-tilt-research-hourly: cron(46 18 * * ? *) DISABLED
- `01:49:06` the published tilt document now: generated 2026-12-02T18:06:23, contract sector-tilt-native.v1
- `01:49:06` the sector packet's last copies: ['12-03 18:38:34 3,454,160 B', '12-02 18:38:33 3,454,041 B', '12-01 18:38:33 3,442,872 B', '11-30 18:38:33 3,431,618 B', '11-29 18:38:31 3,442,704 B']
- `01:49:06` the switch now: {"massive": "first", "except": ["justhodl-daily-report-v3"], "set_at": "2026-12-04T01:00:46+00:00", "set_by": "ops_7205_warehouse_first_whole_fleet", "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what 
