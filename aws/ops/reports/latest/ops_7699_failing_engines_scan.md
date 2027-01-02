# ops 7699 - engines failing every run or most runs (fleet-wide CloudWatch, 7 days; read-only)

**Status:** success  
**Duration:** 49.4s  
**Finished:** 2026-12-13T18:15:31+00:00  

## Data

| failing_40pct_3d | functions | with_errors_7d |
|---|---|---|
| 10 | 979 | 24 |

## Log
- `18:14:52` functions listed: 979
## B. engines with errors in 7 days (24), most failed share in the last 3 days first

- `18:15:15` justhodl-signal-genealogy | 3d 18 of 18 failed (100%) | 7d 48 of 48 | daily inv/err 12-06 6/6 12-07 6/6 12-08 6/6 12-09 6/6 12-10 6/6 12-11 6/6 12-12 6/6 12-13 6/6
- `18:15:15` justhodl-portfolio-snapshot | 3d 9 of 9 failed (100%) | 7d 29 of 29 | daily inv/err 12-06 4/4 12-07 4/4 12-08 4/4 12-09 4/4 12-10 4/4 12-11 4/4 12-12 4/4 12-13 1/1
- `18:15:15` justhodl-morning-intelligence | 3d 9 of 9 failed (100%) | 7d 9 of 14 | daily inv/err 12-06 1/0 12-07 1/0 12-08 1/0 12-09 1/0 12-10 1/0 12-11 3/3 12-12 3/3 12-13 3/3
- `18:15:15` justhodl-proven-alpha | 3d 6 of 6 failed (100%) | 7d 6 of 11 | daily inv/err 12-06 1/0 12-07 1/0 12-08 1/0 12-09 1/0 12-10 1/0 12-11 3/3 12-12 3/3
- `18:15:15` justhodl-estimate-revisions | 3d 7 of 11 failed (64%) | 7d 37 of 41 | daily inv/err 12-06 6/6 12-07 6/6 12-08 6/6 12-09 6/6 12-10 6/6 12-11 8/6 12-12 1/0 12-13 2/1
- `18:15:15` justhodl-stock-volatility | 3d 3 of 6 failed (50%) | 7d 12 of 17 | daily inv/err 12-06 1/0 12-07 1/0 12-08 3/3 12-09 3/3 12-10 3/3 12-11 4/3 12-12 1/0 12-13 1/0
- `18:15:15` justhodl-cycle-clock | 3d 3 of 6 failed (50%) | 7d 5 of 14 | daily inv/err 12-06 2/1 12-07 3/1 12-08 1/0 12-09 1/0 12-10 1/0 12-11 2/1 12-12 2/1 12-13 2/1
- `18:15:15` justhodl-macro-nowcast | 3d 3 of 6 failed (50%) | 7d 5 of 14 | daily inv/err 12-06 2/1 12-07 3/1 12-08 1/0 12-09 1/0 12-10 1/0 12-11 2/1 12-12 2/1 12-13 2/1
- `18:15:15` justhodl-campaign-scan | 3d 3 of 7 failed (43%) | 7d 12 of 18 | daily inv/err 12-06 1/0 12-07 1/0 12-08 3/3 12-09 3/3 12-10 3/3 12-11 5/3 12-12 1/0 12-13 1/0
- `18:15:15` justhodl-sector-rotation | 3d 3 of 7 failed (43%) | 7d 7 of 17 | daily inv/err 12-06 1/0 12-07 1/0 12-08 2/1 12-09 2/1 12-10 4/2 12-11 6/3 12-12 1/0
- `18:15:15` justhodl-eia-series | 3d 2 of 6 failed (33%) | 7d 2 of 6 | daily inv/err 12-12 4/1 12-13 2/1
- `18:15:15` justhodl-snb | 3d 3 of 12 failed (25%) | 7d 3 of 12 | daily inv/err 12-13 12/3
- `18:15:15` justhodl-return-outlook | 3d 1 of 5 failed (20%) | 7d 1 of 5 | daily inv/err 12-13 5/1
- `18:15:15` justhodl-sector-tilt | 3d 1 of 5 failed (20%) | 7d 1 of 10 | daily inv/err 12-06 1/0 12-07 1/0 12-08 1/0 12-09 1/0 12-10 1/0 12-11 3/1 12-12 1/0 12-13 1/0
- `18:15:15` openbb-websocket-broadcast | 3d 1 of 19 failed (5%) | 7d 1 of 60 | daily inv/err 12-06 5/0 12-07 9/0 12-08 9/0 12-09 9/0 12-10 9/0 12-11 9/0 12-12 6/1 12-13 4/0
- `18:15:15` justhodl-scheduler | 3d 1 of 146 failed (1%) | 7d 1 of 616 | daily inv/err 12-06 18/0 12-07 113/0 12-08 113/0 12-09 113/0 12-10 113/0 12-11 113/0 12-12 18/1 12-13 15/0
- `18:15:15` justhodl-outcome-checker | 3d 0 of 4 failed (0%) | 7d 15 of 19 | daily inv/err 12-06 3/3 12-07 3/3 12-08 3/3 12-09 3/3 12-10 3/3 12-11 3/0 12-12 1/0
- `18:15:15` justhodl-data-census | 3d 0 of 4 failed (0%) | 7d 12 of 17 | daily inv/err 12-06 3/3 12-07 3/3 12-08 3/3 12-09 1/0 12-10 3/3 12-11 2/0 12-12 1/0 12-13 1/0
- `18:15:15` justhodl-forensic-screen | 3d 0 of 3 failed (0%) | 7d 9 of 16 | daily inv/err 12-06 3/3 12-07 6/6 12-08 2/0 12-09 1/0 12-10 1/0 12-11 1/0 12-12 1/0 12-13 1/0
- `18:15:15` justhodl-systemic-stress | 3d 0 of 4 failed (0%) | 7d 6 of 13 | daily inv/err 12-06 1/0 12-07 3/3 12-08 1/0 12-09 1/0 12-10 3/3 12-11 2/0 12-12 1/0 12-13 1/0
- `18:15:15` justhodl-esma-ratings | 3d 0 of 3 failed (0%) | 7d 3 of 10 | daily inv/err 12-06 1/0 12-07 1/0 12-08 1/0 12-09 3/3 12-10 1/0 12-11 1/0 12-12 1/0 12-13 1/0
- `18:15:15` justhodl-credit-before-equity | 3d 0 of 2 failed (0%) | 7d 3 of 9 | daily inv/err 12-06 1/0 12-07 1/0 12-08 3/3 12-09 1/0 12-10 1/0 12-11 1/0 12-12 1/0
- `18:15:15` justhodl-port-cargo | 3d 0 of 3 failed (0%) | 7d 2 of 10 | daily inv/err 12-06 1/0 12-07 1/0 12-08 3/2 12-09 1/0 12-10 1/0 12-11 1/0 12-12 1/0 12-13 1/0
- `18:15:15` bls-labor-agent | 3d 0 of 18 failed (0%) | 7d 1 of 73 | daily inv/err 12-06 6/0 12-07 24/0 12-08 6/0 12-09 6/0 12-10 13/1 12-11 7/0 12-12 6/0 12-13 5/0
## C. last error lines for the 10 engines failing >= 40% of runs in 3 days

- `18:15:15` --- justhodl-signal-genealogy (18 of 18)
- `18:15:16`     config: timeout 600s memory 2048 MB modified 2026-10-26T15:59:37.000+0000 runtime python3.12
- `18:15:17`     | 12-13 13:35 [ERROR] ValueError: complete_artifact_exceeds_budget | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 33, in lambda_handler |     result=run(client,client,cutoff,Path(directory)/'run',gu
- `18:15:17` --- justhodl-portfolio-snapshot (9 of 9)
- `18:15:18`     config: timeout 180s memory 512 MB modified 2026-12-06T23:47:53.000+0000 runtime python3.12
- `18:15:19`     | 12-13 16:32 [ERROR] OrderingUnavailable: Snapshot retention conflicts with lifecycle expiry | Traceback (most recent call last): |   File "/var/task/previous_close_door.py", line 111, in lambda_handler |     return engine.lambda_han
- `18:15:19` --- justhodl-morning-intelligence (9 of 9)
- `18:15:19`     config: timeout 300s memory 1536 MB modified 2026-10-08T21:45:55.000+0000 runtime python3.12
- `18:15:19`     reserved concurrency 2
- `18:15:20`     (no error line in the newest 3 streams)
- `18:15:20` --- justhodl-proven-alpha (6 of 6)
- `18:15:20`     config: timeout 600s memory 512 MB modified 2026-07-19T17:38:19.613+0000 runtime python3.12
- `18:15:22`     (no error line in the newest 3 streams)
- `18:15:22` --- justhodl-estimate-revisions (7 of 11)
- `18:15:22`     config: timeout 120s memory 512 MB modified 2026-12-11T16:43:28.000+0000 runtime python3.12
- `18:15:23`     | 12-13 12:01 [ERROR] ValueError: Original received calendar required | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 452, in lambda_handler |     calendar_acquisition=_estimate_calendar_fetch();cale
- `18:15:23` --- justhodl-stock-volatility (3 of 6)
- `18:15:23`     config: timeout 900s memory 2048 MB modified 2026-12-11T14:44:06.000+0000 runtime python3.12
- `18:15:24`     (no error line in the newest 3 streams)
- `18:15:24` --- justhodl-cycle-clock (3 of 6)
- `18:15:25`     config: timeout 300s memory 512 MB modified 2026-12-11T14:09:58.000+0000 runtime python3.12
- `18:15:25`     reserved concurrency 2
- `18:15:26`     | 12-13 13:31 [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 29, in lambda_handler |     result=run(client,bu
- `18:15:26` --- justhodl-macro-nowcast (3 of 6)
- `18:15:26`     config: timeout 300s memory 512 MB modified 2026-09-21T01:33:11.000+0000 runtime python3.12
- `18:15:26`     reserved concurrency 2
- `18:15:28`     | 12-13 13:31 [ERROR] RuntimeError: Native nowcast publication failed; inspect reviewed request evidence | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 23, in lambda_handler |     result=run(client,
- `18:15:28` --- justhodl-campaign-scan (3 of 7)
- `18:15:28`     config: timeout 900s memory 2048 MB modified 2026-12-11T19:13:17.000+0000 runtime python3.12
- `18:15:29`     (no error line in the newest 3 streams)
- `18:15:29` --- justhodl-sector-rotation (3 of 7)
- `18:15:29`     config: timeout 300s memory 1024 MB modified 2026-12-11T18:57:15.000+0000 runtime python3.12
- `18:15:31`     | 12-11 18:38 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 31, in lambda_handler |     result=run(client,b
