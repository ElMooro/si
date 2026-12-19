# ops 9985 - pick engines in the Dec 19 freshness notice

**Status:** success  
**Duration:** 10.8s  
**Finished:** 2026-12-19T09:45:45+00:00  

## Log
## justhodl-risk-reward

- `09:45:35` timeout 900 s, memory 1536, modified 2026-12-17T12:26:47.000+0000, state Successful
- `09:45:35` reserved concurrency None
- `09:45:35` scheduler justhodl-risk-reward-daily cron(48 23 * * ? *) ENABLED
- `09:45:35` Invocations: 12-16=3, 12-17=1, 12-18=1
- `09:45:36` Errors: 12-16=1, 12-17=0, 12-18=0
- `09:45:36` Throttles: 12-16=0, 12-17=0, 12-18=0
- `09:45:36` data/risk-reward/calibration.json written 12-17 08:36, 9576 B, own dates [('as_of', '2026-12-17')]
- `09:45:36` data/risk-reward.json written 12-18 23:54, 125397 B, own dates []
- `09:45:38` 6 log lines over 4 pages
- `09:45:38` 12-17 07:59:10 START RequestId: e6c398d1-e17f-490a-a9e2-aac0a09caeba Version: $LATEST
- `09:45:38` 12-17 07:59:10 [ERROR] RuntimeError: risk engine list has no S&P 500 fund
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 499, in lambda_handler
    return run(event, context)
  File "/var/task/lambda_function.py", line 369, in run
    raise RuntimeError("risk engine list has no S&P 500 fund")
- `09:45:38` 12-17 08:30:15 START RequestId: e70f63f2-fc11-474a-9338-bacb85f94274 Version: $LATEST
- `09:45:38` 12-17 09:22:21 START RequestId: 3023ab84-b06d-4e1a-9b3a-c55655c1cf0e Version: $LATEST
- `09:45:38` 12-17 23:48:22 START RequestId: 7e6b2474-b0b4-4bd5-8ce6-da4abbcbb183 Version: $LATEST
- `09:45:38` 12-18 23:48:22 START RequestId: 7e6b25c6-30b4-4bd5-8ce6-da4abbcbb183 Version: $LATEST
## justhodl-pick-models

- `09:45:38` timeout 600 s, memory 3008, modified 2026-12-19T07:11:36.000+0000, state Successful
- `09:45:38` reserved concurrency None
- `09:45:38` scheduler justhodl-pick-models-daily cron(25 1 * * ? *) ENABLED
- `09:45:38` Invocations: 12-18=2
- `09:45:38` Errors: 12-18=0
- `09:45:38` Throttles: 12-18=0
- `09:45:38` data/pick-models/_state.json written 12-19 07:16, 275 B, own dates [('as_of', '2026-12-16')]
- `09:45:39` data/pick-models.json written 12-19 07:16, 14794 B, own dates [('generated_at', '2026-12-19T07:15:52+00:00'), ('as_of', '2026-12-16'), ('as_of', '2026-11-30'), ('as_of', '2026-11-30')]
- `09:45:39` 597 log lines over 3 pages
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.886Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.889Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.889Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.891Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.928Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.930Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 9
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.935Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 9
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.948Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.948Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.969Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.979Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:48 [WARNING]	2026-12-19T07:00:48.995Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:49 [WARNING]	2026-12-19T07:00:49.045Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:49 [WARNING]	2026-12-19T07:00:49.093Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:49 stocks: 941 of 1180 members since 1996 read from the asset picker's bank
- `09:45:39` 12-19 07:00:49 [WARNING]	2026-12-19T07:00:49.490Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:49 [WARNING]	2026-12-19T07:00:49.491Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:49 [WARNING]	2026-12-19T07:00:49.496Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:49 [WARNING]	2026-12-19T07:00:49.496Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.711Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.714Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.762Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.782Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.806Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.807Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.813Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.825Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:00:50 [WARNING]	2026-12-19T07:00:50.841Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:01:33 inputs: 14 funds, 46 markets, 42 FRED series; latest close 2026-12-16, last finished month 2026-11-30
- `09:45:39` 12-19 07:02:16 stocks: 371 months, 501 members scored today (2026-12-31)
- `09:45:39` 12-19 07:02:19 assets: sectors 11, countries 17, commodities 18, bonds 20, dual momentum holds us
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.048Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.050Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.051Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.051Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.053Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.053Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.054Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.056Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.056Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.058Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.058Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.059Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.060Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.061Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.064Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.065Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.066Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.066Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.067Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.069Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.076Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 [WARNING]	2026-12-19T07:02:23.081Z	dce1f123-30af-4062-9e0e-323269eacfc6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:45:39` 12-19 07:02:23 wrote {'doc': 14796, 'record': 60266, 'stocks': 48329}, 499 symbol files in 106.4 s
- `09:45:39` 12-19 07:15:23 START RequestId: a752013c-86c0-400b-aeba-337bf7d28cf5 Version: $LATEST
- `09:45:39` 12-19 07:15:32 stocks: 941 of 1180 members since 1996 read from the asset picker's bank
- `09:45:39` 12-19 07:15:52 inputs: 14 funds, 46 markets, 42 FRED series; latest close 2026-12-16, last finished month 2026-11-30
- `09:45:39` 12-19 07:16:34 stocks: 371 months, 501 members scored today (2026-12-31)
- `09:45:39` 12-19 07:16:37 assets: sectors 11, countries 17, commodities 18, bonds 20, dual momentum holds us
- `09:45:39` 12-19 07:16:40 wrote {'doc': 14794, 'record': 60297, 'stocks': 48329}, 499 symbol files in 77.5 s
## justhodl-forensic-screen

- `09:45:40` timeout 840 s, memory 1024, modified 2026-09-25T11:37:58.000+0000, state Successful
- `09:45:40` reserved concurrency None
- `09:45:40` rule justhodl-forensic-screen-12h cron(26 17 * * ? *) ENABLED
- `09:45:40` Invocations: 12-15=1, 12-16=1, 12-17=1, 12-18=1
- `09:45:40` Errors: 12-15=0, 12-16=0, 12-17=0, 12-18=0
- `09:45:41` Throttles: 12-15=0, 12-16=0, 12-17=0, 12-18=0
- `09:45:41` data/forensic-screen.json written 12-17 17:27, 2398348 B, own dates [('generated_at', '2026-12-16T23:08:10.492819+00:00')]
- `09:45:42` 3 log lines over 4 pages
- `09:45:42` 12-16 17:26:14 START RequestId: c4f9f541-7cf2-4da1-a5a3-a2eafc23f0ee Version: $LATEST
- `09:45:42` 12-17 17:26:14 START RequestId: 798c65ab-89ec-4912-b9f4-b1c500d90619 Version: $LATEST
- `09:45:42` 12-18 17:26:14 START RequestId: 9f935070-5124-49a3-9e4d-f27f9c73719f Version: $LATEST
## justhodl-sell-rules

- `09:45:42` timeout 900 s, memory 3008, modified 2026-12-17T13:18:21.000+0000, state Successful
- `09:45:42` reserved concurrency None
- `09:45:43` scheduler justhodl-sell-rules-daily cron(25 0 * * ? *) ENABLED
- `09:45:43` Invocations: 12-16=2, 12-17=2, 12-18=1
- `09:45:43` Errors: 12-16=0, 12-17=0, 12-18=0
- `09:45:43` Throttles: 12-16=0, 12-17=0, 12-18=0
- `09:45:43` data/sell-rules.json written 12-17 07:57, 42960 B, own dates [('generated_at', '2026-12-17T07:56:34+00:00'), ('as_of', '2026-12-16')]
- `09:45:45` 6 log lines over 4 pages
- `09:45:45` 12-17 07:55:03 START RequestId: 225a086a-babd-4266-ad43-70bf55547ad2 Version: $LATEST
- `09:45:45` 12-17 07:58:17 REPORT RequestId: 225a086a-babd-4266-ad43-70bf55547ad2	Duration: 193653.03 ms	Billed Duration: 193813 ms	Memory Size: 3008 MB	Max Memory Used: 1494 MB	Init Duration: 159.60 ms
- `09:45:45` 12-17 08:27:49 START RequestId: 0f9fbf84-eb95-41aa-897f-9757ad3e3d79 Version: $LATEST
- `09:45:45` 12-17 09:46:17 START RequestId: ec101be5-c364-445e-8f62-c34af3d9a821 Version: $LATEST
- `09:45:45` 12-18 00:25:22 START RequestId: 2f6b247d-5c3f-4a0f-b8b7-9f5224ebaf18 Version: $LATEST
- `09:45:45` 12-19 00:25:22 START RequestId: 2f6b25ce-dc3f-4a0f-b8b7-9f5224ebaf18 Version: $LATEST
- `09:45:45` ✅ probe done
