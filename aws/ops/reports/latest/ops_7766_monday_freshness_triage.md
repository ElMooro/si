# ops 7766 - Monday freshness triage

**Status:** success  
**Duration:** 75.1s  
**Finished:** 2026-12-14T09:46:05+00:00  

## Data

| peeked | recent |
|---|---|
| 400 | 152 |

## Log
## justhodl-stock-compare

- `09:44:50` schedule justhodl-stock-compare-daily ENABLED cron(40 23 * * ? *) UTC input={}
- `09:44:50` Invocations by day: 12-13=5
- `09:44:51` Errors by day: 12-13=1
- `09:44:52` ERR 12-13 19:59:38 REPORT RequestId: 4bd003df-80ea-4031-9d29-40bb7528cf17	Duration: 66336.94 ms	Billed Duration: 66337 ms	Memory Size: 2048 MB	Max Memory Used: 2048 MB	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1ef8e8-33e8ab3b0bf977c51433854c	SegmentId: d891adbc036d283c	Sampled: true
- `09:44:53` last stream $LATEST]096269c636fe4bb5ae8ac8c277f713b6
- `09:44:53`   12-13 23:40:26 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:44:53`   12-13 23:40:26 START RequestId: e16b1f2c-d020-4ee3-aef5-a786c651a2db Version: $LATEST
- `09:44:53`   12-13 23:40:27 [gather] 4094 stocks, 42 funds, 4059 share rows
- `09:44:53`   12-13 23:41:20 [gather] prices 4136, filings 3342, errors 0 in 53s
- `09:44:53`   12-13 23:42:18 [done] 4094 stocks, 145 industries, 111s
- `09:44:53`   12-13 23:42:18 END RequestId: e16b1f2c-d020-4ee3-aef5-a786c651a2db
- `09:44:53`   12-13 23:42:18 REPORT RequestId: e16b1f2c-d020-4ee3-aef5-a786c651a2db	Duration: 111402.19 ms	Billed Duration: 111560 ms	Memory Size: 3008 MB	Max Memory Used: 367 MB	Init Duration: 156.82 ms	
XRAY TraceId: 1-6b1f2cea-00fa2b5905c739f163bd9829	SegmentId: bbf2fbe967683b3b	Sampled: true
## justhodl-index-movers

- `09:44:53` schedule justhodl-index-movers-daily ENABLED cron(22 4 * * ? *) UTC input={}
- `09:44:53` Invocations by day: 12-13=3
- `09:44:53` Errors by day: 12-13=0
- `09:44:55` last stream $LATEST]6018b313c820433b920adafca4059d8d
- `09:44:55`   12-14 04:22:07 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:44:55`   12-14 04:22:07 START RequestId: b06b1f6e-e8da-4d6f-85dd-0214cc4d2069 Version: $LATEST
- `09:44:55`   12-14 04:22:10 END RequestId: b06b1f6e-e8da-4d6f-85dd-0214cc4d2069
- `09:44:55`   12-14 04:22:10 REPORT RequestId: b06b1f6e-e8da-4d6f-85dd-0214cc4d2069	Duration: 3041.08 ms	Billed Duration: 3192 ms	Memory Size: 512 MB	Max Memory Used: 123 MB	Init Duration: 150.26 ms	
XRAY TraceId: 1-6b1f6eef-769435031f7a6a473bdc8e9a	SegmentId: ad3449072a48bfcd	Sampled: true
## justhodl-intraday-pulse

- `09:44:55` Invocations by day: 12-10=98, 12-11=98, 12-12=1, 12-13=1
- `09:44:55` Errors by day: 12-10=0, 12-11=0, 12-12=0, 12-13=0
- `09:44:56` ERR 12-10 14:00:31 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:44:56` ERR 12-10 16:05:30 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:44:57` ERR 12-10 18:20:29 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:01` ERR 12-11 14:00:31 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:01` ERR 12-11 14:20:30 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:01` ERR 12-11 16:20:30 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:01` ERR 12-11 18:35:29 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:04` last stream $LATEST]0ded152c75c64602a221380f275fb013
- `09:45:04`   12-13 12:21:43 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:04`   12-13 12:21:43 START RequestId: 293a8fed-bf92-4ac2-b0d3-19e4f9bdd723 Version: $LATEST
- `09:45:04`   12-13 12:21:44 [bus_pulse] wired: {"marker": "ops4219", "us10y": 4.92, "usintr": 3.89, "de10y": null, "note": "rates trio beside the intraday tape"}
- `09:45:04`   12-13 12:21:44 END RequestId: 293a8fed-bf92-4ac2-b0d3-19e4f9bdd723
- `09:45:04`   12-13 12:21:44 REPORT RequestId: 293a8fed-bf92-4ac2-b0d3-19e4f9bdd723	Duration: 430.13 ms	Billed Duration: 864 ms	Memory Size: 512 MB	Max Memory Used: 108 MB	Init Duration: 433.52 ms	
XRAY TraceId: 1-6b1e8dd7-7107d4fa6e8510902f8fdc82	SegmentId: 2bdabd05df760297	Sampled: true
## justhodl-taiwan-revenue

- `09:45:04` schedule justhodl-taiwan-revenue-daily ENABLED cron(30 10 * * ? *) UTC input={}
- `09:45:04` Invocations by day: 12-10=1, 12-11=2, 12-12=1, 12-13=1
- `09:45:05` Errors by day: 12-10=0, 12-11=0, 12-12=0, 12-13=0
- `09:45:05` ERR 12-10 10:30:25 [taiwan-revenue] {"ok":false,"engine":"justhodl-taiwan-revenue","version":"1.0.0","dry_run":false,"at":"2026-12-10T10:30:01Z","taipei_day":"2026-12-10","requests":4,"months_changed":["2026-11","2026-10"],"months_changed_count":2,"errors":["2026-11 sii: URLError: <urlopen error [Errno 104] Connection
- `09:45:08` last stream $LATEST]3db962f8d06347f89a6cf4e51cd274f4
- `09:45:08`   12-13 10:30:00 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:08`   12-13 10:30:00 START RequestId: 086b1e73-a860-4a30-9ca2-57ce0049c318 Version: $LATEST
- `09:45:08`   12-13 10:30:20 [taiwan-revenue] {"ok":true,"engine":"justhodl-taiwan-revenue","version":"1.1.0","dry_run":false,"at":"2026-12-13T10:30:01Z","taipei_day":"2026-12-13","requests":4,"months_changed":[],"months_changed_count":0,"errors":[],"months_held":167,"months_still_to_fetch":0,"stopped":null,
- `09:45:08`   12-13 10:30:20 END RequestId: 086b1e73-a860-4a30-9ca2-57ce0049c318
- `09:45:08`   12-13 10:30:20 REPORT RequestId: 086b1e73-a860-4a30-9ca2-57ce0049c318	Duration: 19834.13 ms	Billed Duration: 20009 ms	Memory Size: 1024 MB	Max Memory Used: 113 MB	Init Duration: 174.24 ms	
XRAY TraceId: 1-6b1e73a8-2b261a3f21b83cbd3f5d6192	SegmentId: 9a7473cb2c22b9ee	Sampled: true
## justhodl-cftc-full-datasets

- `09:45:08` Invocations by day: 12-10=1, 12-11=1, 12-12=1, 12-13=1
- `09:45:09` Errors by day: 12-10=0, 12-11=0, 12-12=0, 12-13=0
- `09:45:11` last stream $LATEST]184226ea78484d6cbc0f0690447c8ae1
- `09:45:11`   12-13 21:40:46 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:11`   12-13 21:40:47 START RequestId: ecea0fe3-341c-4d96-83b1-dd66b821425f Version: $LATEST
- `09:45:11`   12-13 21:42:13 [cftc-bank] {"version":"2.1.0","phase":"STEADY","newest_report":"2026-12-08","years_missing":0,"planned":12,"pulled":0,"unchanged":12,"empty":0,"failed":[],"retried":0,"not_reached":0,"seconds":37.5,"dry_run":false,"markets_index":{"key":"data/warm/cftc/history/markets.json","sch
- `09:45:11`   12-13 21:42:13 {"ok": true, "loaded": {"legacy_futures": 5000, "disaggregated_futures": 5000}, "failed": [], "history": {"version": "2.1.0", "phase": "STEADY", "newest_report": "2026-12-08", "years_missing": 0, "planned": 12, "pulled": 0, "unchanged": 12, "empty": 0, "failed": [], "retried": 0,
- `09:45:11`   12-13 21:42:13 END RequestId: ecea0fe3-341c-4d96-83b1-dd66b821425f
- `09:45:11`   12-13 21:42:13 REPORT RequestId: ecea0fe3-341c-4d96-83b1-dd66b821425f	Duration: 86774.96 ms	Billed Duration: 87314 ms	Memory Size: 1024 MB	Max Memory Used: 510 MB	Init Duration: 538.46 ms	
XRAY TraceId: 1-6b1f10de-75cda45f69676963528f56ab	SegmentId: 36dd49bae3dd6535	Sampled: true
## justhodl-tv-bars

- `09:45:11` schedule justhodl-tv-bars-fmp-append ENABLED cron(58 23 * * ? *) UTC input={"mode":"fmp-append"}
- `09:45:11` schedule justhodl-tv-bars-universe-refresh ENABLED cron(30 2 * * ? *) UTC input={"mode": "refresh", "fanout": 4}
- `09:45:11` schedule justhodl-tv-bars-polygon-append ENABLED cron(52 22 ? * MON-FRI *) UTC input={"mode":"polygon-append"}
- `09:45:12` Invocations by day: 12-10=251, 12-11=975, 12-12=19064, 12-13=14602
- `09:45:12` Errors by day: 12-10=0, 12-11=0, 12-12=0, 12-13=1
- `09:45:33` ERR 12-13 22:12:14 [ERROR] ClientError: An error occurred (SlowDown) when calling the PutObject operation (reached max retries: 4): Please reduce your request rate.
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 962, in lambda_handler
    return universe_pull(event, context)
  File "/va
- `09:45:37` last stream $LATEST]a45a18ae3d1b4d469c1dd5661f2d4225
- `09:45:37`   12-14 06:37:31 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:37`   12-14 06:37:31 START RequestId: 7ac977e1-52ec-46fc-b2cc-a37c0bd7f1f0 Version: $LATEST
- `09:45:37`   12-14 06:37:32 END RequestId: 7ac977e1-52ec-46fc-b2cc-a37c0bd7f1f0
- `09:45:37`   12-14 06:37:32 REPORT RequestId: 7ac977e1-52ec-46fc-b2cc-a37c0bd7f1f0	Duration: 590.23 ms	Billed Duration: 1109 ms	Memory Size: 1024 MB	Max Memory Used: 106 MB	Init Duration: 518.61 ms	
XRAY TraceId: 1-6b1f8e95-5beccc85775a698a6415e4c2	SegmentId: 395134d0c96aad12	Sampled: true
- `09:45:37`   12-14 06:37:39 START RequestId: d4e7954d-10fd-4b83-bcd8-9683cdc50e5d Version: $LATEST
- `09:45:37`   12-14 06:37:40 END RequestId: d4e7954d-10fd-4b83-bcd8-9683cdc50e5d
- `09:45:37`   12-14 06:37:40 REPORT RequestId: d4e7954d-10fd-4b83-bcd8-9683cdc50e5d	Duration: 447.45 ms	Billed Duration: 448 ms	Memory Size: 1024 MB	Max Memory Used: 110 MB	
XRAY TraceId: 1-6b1f8e9f-2312ac0f649953987edae8c6	SegmentId: 25fad88e8590d293	Sampled: true
## justhodl-signal-genealogy

- `09:45:38` Invocations by day: 12-10=6, 12-11=6, 12-12=6, 12-13=8
- `09:45:38` Errors by day: 12-10=6, 12-11=6, 12-12=6, 12-13=6
- `09:45:39` ERR 12-10 13:36:03 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:39` ERR 12-10 13:42:05 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:39` ERR 12-10 13:49:09 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:39` ERR 12-11 06:45:31 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:39` ERR 12-11 06:51:39 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:39` ERR 12-11 06:58:45 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:40` ERR 12-11 13:35:47 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:40` ERR 12-11 13:41:27 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:40` ERR 12-11 13:47:54 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:40` ERR 12-12 06:45:38 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:40` ERR 12-12 06:51:33 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:40` ERR 12-12 06:57:54 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:41` ERR 12-12 13:35:28 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:41` ERR 12-12 13:41:01 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:41` ERR 12-12 13:48:10 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:41` ERR 12-13 06:45:40 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:41` ERR 12-13 06:51:27 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:41` ERR 12-13 06:57:51 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:42` ERR 12-13 13:35:57 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:42` ERR 12-13 13:42:01 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:42` ERR 12-13 13:48:46 [ERROR] ValueError: complete_artifact_exceeds_budget
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 105, in run
    proof=pipeli
- `09:45:42` ERR 12-13 19:03:06 [ERROR] ValueError: complete_original_archive_required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 108, in run
    ref=public
- `09:45:42` ERR 12-13 19:10:10 [ERROR] ValueError: complete_original_archive_required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 108, in run
    ref=public
- `09:45:42` ERR 12-13 19:18:23 [ERROR] ValueError: complete_original_archive_required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 108, in run
    ref=public
- `09:45:43` last stream $LATEST]4e8e73efe8c94719bd62f59d501c72e9
- `09:45:43`   12-14 06:40:43 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:45:43`   12-14 06:40:43 START RequestId: a7acb048-d3ce-4573-b124-38704f7a9a20 Version: $LATEST
- `09:45:43`   12-14 06:46:38 END RequestId: a7acb048-d3ce-4573-b124-38704f7a9a20
- `09:45:43`   12-14 06:46:38 REPORT RequestId: a7acb048-d3ce-4573-b124-38704f7a9a20	Duration: 355239.07 ms	Billed Duration: 355439 ms	Memory Size: 2048 MB	Max Memory Used: 729 MB	Init Duration: 199.08 ms	
XRAY TraceId: 1-6b1f8f6b-39f18cd67ba054f371aae912	SegmentId: e352e530b73a7f7c	Sampled: true
## justhodl-morning-intelligence

- `09:45:43` Invocations by day: 12-10=1, 12-11=3, 12-12=3, 12-13=4
- `09:45:43` Errors by day: 12-10=0, 12-11=3, 12-12=3, 12-13=3
- `09:45:44` ERR 12-10 16:44:41 [TG] HTTP Error 401: Unauthorized
- `09:45:44` ERR 12-10 16:44:41 [TG] HTTP Error 401: Unauthorized
- `09:45:44` ERR 12-10 16:44:42 [TG] HTTP Error 401: Unauthorized
- `09:45:44` ERR 12-10 16:44:43 [TG] HTTP Error 401: Unauthorized
- `09:45:46` ERR 12-13 18:58:09 [TG] HTTP Error 401: Unauthorized
- `09:45:46` ERR 12-13 18:58:09 [TG] HTTP Error 401: Unauthorized
- `09:45:46` ERR 12-13 18:58:10 [TG] HTTP Error 401: Unauthorized
- `09:45:46` ERR 12-13 18:58:11 [TG] HTTP Error 401: Unauthorized
- `09:45:46` last stream $LATEST]33bd75e94f8644018ef935c92c4c641e
- `09:45:46`   12-13 18:57:39 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:528a1f62ceab48183d548f944f99fe9d473db6131852b6f56d94482c6f07c61d
- `09:45:46`   12-13 18:57:39 START RequestId: a7c9b5e7-ccd6-4cbb-8121-9773e8d96177 Version: $LATEST
- `09:45:46`   12-13 18:57:39 [START] morning-intelligence v3 action=morning
- `09:45:46`   12-13 18:57:40 [WEIGHTS] 260 loaded
- `09:45:46`   12-13 18:57:48 [DATA] Khalid={'call': None, 'calls_eligible': False, 'reason': 'Model validation and account-specific portfolio constraints are not established.', 'regime': None, 'score': None, 'signals': [], 'sizing_eligible': False, 'status': 'unvalidated', 'value': None} BTC=$None FG=7 MVRV=
- `09:45:46`   12-13 18:58:06 [OUT] outcomes_door 1.0.0: 127322 outcome rows in the last 7 days (5 fields each)
- `09:45:46`   12-13 18:58:09 [TG] HTTP Error 401: Unauthorized
- `09:45:46`   12-13 18:58:09 [TG] HTTP Error 401: Unauthorized
- `09:45:46`   12-13 18:58:10 [TG] HTTP Error 401: Unauthorized
- `09:45:46`   12-13 18:58:11 [TG] HTTP Error 401: Unauthorized
- `09:45:46`   12-13 18:58:12 [DONE] Sent. Khalid={'call': None, 'calls_eligible': False, 'reason': 'Model validation and account-specific portfolio constraints are not established.', 'regime': None, 'score': None, 'signals': [], 'sizing_eligible': False, 'status': 'unvalidated', 'value': None} BTC=None outco
- `09:45:46`   12-13 18:58:12 END RequestId: a7c9b5e7-ccd6-4cbb-8121-9773e8d96177
- `09:45:46`   12-13 18:58:12 REPORT RequestId: a7c9b5e7-ccd6-4cbb-8121-9773e8d96177	Duration: 32529.44 ms	Billed Duration: 33208 ms	Memory Size: 1536 MB	Max Memory Used: 489 MB	Init Duration: 677.89 ms	
XRAY TraceId: 1-6b1eeaa2-28f252df2c19dadf76e393a1	SegmentId: ce97c71030198877	Sampled: true
## justhodl-equity-research

- `09:45:47` Invocations by day: 12-10=153, 12-11=295, 12-12=221, 12-13=74
- `09:45:47` Errors by day: 12-10=0, 12-11=0, 12-12=0, 12-13=0
- `09:45:59` ERR 12-11 14:16:39 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:59` ERR 12-11 14:16:39 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:45:59` ERR 12-11 14:16:40 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:45:59` ERR 12-11 14:16:40 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 15:10:35 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 15:10:35 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 15:10:35 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 15:10:35 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 15:22:05 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 15:22:05 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/4661.T - refused here
- `09:46:00` ERR 12-11 15:22:06 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 15:22:06 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/4661.T - refused here
- `09:46:00` ERR 12-11 15:22:48 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 15:22:48 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 15:28:20 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/7752.T - refused here
- `09:46:00` ERR 12-11 15:28:21 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 15:28:21 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/7752.T - refused here
- `09:46:00` ERR 12-11 15:38:30 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 15:38:30 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 17:04:44 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 17:04:44 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 17:04:46 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` ERR 12-11 17:04:46 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00` ERR 12-11 17:14:04 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/6908.T - refused here
- `09:46:00` ERR 12-11 17:14:06 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00` last stream $LATEST]be2e98b3225d4bc2a680b5e3cb4810cd
- `09:46:00`   12-14 08:54:45 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:46:00`   12-14 08:54:45 START RequestId: c7e42e72-c414-4f18-9727-68bd16cc2d5a Version: $LATEST
- `09:46:00`   12-14 08:54:45 [research] fetching MLCOU.PA
- `09:46:00`   12-14 08:54:46 [fmp_get] sec-filings → HTTP 404
- `09:46:00`   12-14 08:54:46 [fmp_get] stock-news → HTTP 404
- `09:46:00`   12-14 08:54:46 [fmp_get] stock-split → HTTP 404
- `09:46:00`   12-14 08:54:46 [fmp-bankfirst] first hit: hits=1 own=0 stale=0 misses=31 unshaped=9 passthrough=2 bypassed=0 errors=0 bank_time=1.8s
- `09:46:00`   12-14 08:54:46 [research] 22/43 endpoints returned data
- `09:46:00`   12-14 08:54:48 [peers] fetched detail for 5 peers
- `09:46:00`   12-14 08:54:48 [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `09:46:00`   12-14 08:54:48 [massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here
- `09:46:00`   12-14 08:54:48 [polygon_get] v3/snapshot/options/MLCOU.PA → HTTP 403
- `09:46:00`   12-14 08:54:48 [claude] 394 chars in 0.1s · parsed 5 top-level keys
- `09:46:00`   12-14 08:54:49 [cache] WROTE equity-research/MLCOU.PA.json
- `09:46:00`   12-14 08:54:49 [history] WROTE equity-research-history/2026-12-14/MLCOU.PA.json
- `09:46:00`   12-14 08:54:49 END RequestId: c7e42e72-c414-4f18-9727-68bd16cc2d5a
- `09:46:00`   12-14 08:54:49 REPORT RequestId: c7e42e72-c414-4f18-9727-68bd16cc2d5a	Duration: 3360.50 ms	Billed Duration: 3980 ms	Memory Size: 1024 MB	Max Memory Used: 228 MB	Init Duration: 618.70 ms	
XRAY TraceId: 1-6b1faed5-4fc0fc0d3f136b3735c930c6	SegmentId: 01cc87c270c14f95	Sampled: true
## documents

- `09:46:01` data/stock-compare/_state.json written 2026-12-13 23:42:18+00:00 size 89 {"as_of": "2026-12-11"}
- `09:46:01` data/stock-compare/industries.json written 2026-12-13 23:42:18+00:00 size 84805 {"as_of": "2026-12-11"}
- `09:46:01` data/index-movers.json written 2026-12-14 04:22:11+00:00 size 452886 {"as_of": "2026-12-11"}
- `09:46:01` data/index-movers/_state.json written 2026-12-14 04:22:11+00:00 size 343 {"as_of": "2026-12-11"}
- `09:46:01` data/intraday-pulse.json written 2026-12-13 12:21:45+00:00 size 1963 {"generated_at": "2026-12-11T19:55:28.679553+00:00"}
- `09:46:01` data/taiwan-revenue.json written 2026-12-11 21:19:44+00:00 size 69843 {"generated_at": "2026-12-11T21:19:30Z"}
- `09:46:02` data/warm/cftc/history/markets.json written 2026-12-11 21:42:24+00:00 size 323747 {"generated_at": "2026-12-11T21:40:47+00:00"}
- `09:46:02` data/signal-genealogy.json written 2026-09-28 06:42:59+00:00 size 93539 {"generated_at": "2026-09-28T06:42:58.767375+00:00"}
- `09:46:02` data/morning-intelligence.json: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
## dead letters since Dec 12 (peek)

- `09:46:05` 12-12 14:00:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "3801ca6b-f9fe-4469-9e67-94be17cc47d5"} cc466c7e body={"version":"0","id":"949361a9-4586-0a2b-046e-8fe191d1ad8a","detail-type":"political.cluster_buy","source":"justhodl.political-stocks","account":"857687956942","
- `09:46:05` 12-12 17:02:24 {"ErrorCode": "200", "ErrorMessage": "RequestId: 2a74a954-3851-474f-8bed-0e1ec14440c6 Error: Task timed out after 300.00 seconds", "RequestID": "2a74a954-3851-474f-8bed-0e1ec14440c6"} 4b90d26d body={"version":"0","id":"10a6c854-2e9f-a4fc-7eba-c4167a4e0cd0","detail-type":"Scheduled Event","source":"aws.events","account":"857687956942","time":"2026-12-12T16:
- `09:46:05` 12-12 20:01:07 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "e0ab76f0-158b-411c-b716-24adb25887d8"} 4925c2fe body={"version":"0","id":"ba1d0fb8-3220-8632-a394-07def97c4d71","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:46:05` 12-12 20:01:07 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "e51cb3a2-5d6f-45b0-848b-1b5253051695"} 4fed8a6b body={"version":"0","id":"27e706d5-7317-3100-5da9-9f40ba1d21a9","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:46:05` 12-12 20:01:07 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "de6589e1-921d-47cd-95ba-016566b127dc"} 811a3f2b body={"version":"0","id":"d59dc6ba-2e60-1402-ab9c-cc256e671fd8","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:46:05` 12-12 20:01:07 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7377e67f-9fe2-4ec2-ab21-27c180ad8cd1"} b77bfd52 body={"version":"0","id":"66c55c7a-4995-f9be-99de-724b8ac587cc","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:46:05` 12-12 21:01:52 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "5acc5ea7-2374-4bf3-8ec8-587db03a704d"} 5e991968 body={"version":"0","id":"96d61939-a565-f679-cc1f-23891fbf29a9","detail-type":"ticker_trends.spike","source":"justhodl.ticker-trends","account":"857687956942","time"
- `09:46:05` 12-12 21:32:41 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f7bfebfe-9bdd-4e1e-8954-9b3f7058f2ae"} b3f36f22 body={"version":"0","id":"fda2f206-a70d-93b7-c239-f24cc2b96f74","detail-type":"outcome.resolved","source":"justhodl.outcome-checker","account":"857687956942","time":
- `09:46:05` 12-12 21:43:26 {"ErrorCode": "200", "ErrorMessage": "Snapshot retention conflicts with lifecycle expiry", "RequestID": "402f1abc-a5f9-453b-bdfd-5bdff2c917b5"} 657807e9 body={"version":"0","id":"f438aa90-f10b-6368-9ef5-9c35c717afef","detail-type":"Scheduled Event","source":"aws.events","account":"857687956942","time":"2026-12-12T21:
- `09:46:05` 12-12 22:06:01 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "e9e707d5-6aa5-4024-bf2a-14d7c6443c29"} 12613f85 body={"version":"0","id":"52756ebf-5bfd-50c0-ccb6-7ffcd257172a","detail-type":"calibrator.weights_updated","source":"justhodl.calibrator","account":"857687956942","t
- `09:46:05` 12-12 23:31:37 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "9e6b1dd9-34b5-4cd0-b5b1-cbc0e37c1f7d"} 4e2b1d1a body={"mode":"fredfresh","limit":400}
- `09:46:05` 12-12 23:32:47 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "8e6b1dd9-70ee-4cab-8d11-89f4882fd625"} bdd9c455 body={"mode":"titles"}
- `09:46:05` 12-12 23:58:00 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0a6b1ddf-887e-40ec-9d5f-597ad849acdb"} 25ed4a19 body={"mode":"fmp-append"}
- `09:46:05` 12-13 01:00:11 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "4b1b6707-5202-4b6d-aa34-97cc555621c5"} d5082dda body={"version":"0","id":"17f314dc-b851-5731-ab8f-b014bfdd05f4","detail-type":"miss.detected","source":"justhodl.miss-detector","account":"857687956942","time":"2026
- `09:46:05` 12-13 02:30:02 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ba6b1e03-28f0-42dd-a454-3004d1e511ea"} e670b66c body={"mode": "refresh", "fanout": 4}
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "80541cdf-1ced-4357-b8a3-7eb86f9f3b08"} c45fe7c8 body={"version":"0","id":"0fd2e92b-7904-402f-66d2-c5fd3eb213ed","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "eebd02bf-c691-45cb-82df-7a8fa62284c7"} c00c54d7 body={"version":"0","id":"44d92783-0038-84e1-57d9-7db5ebbbfcb7","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7297db48-fb81-496c-9772-bb9552331113"} fa7b5acf body={"version":"0","id":"ba91102d-7092-5fd7-73a4-1e343f343350","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0074511e-f358-47fd-a08c-a9f0c6c4ed51"} c5facd6d body={"version":"0","id":"319a6024-78ea-117b-36c0-61acdae077d4","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f8d1746e-4655-4ba4-b575-6fb417bafc8c"} 6b73fbc2 body={"version":"0","id":"c2fef319-409e-3f66-d2cc-2120295ae914","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "50d917c4-20b9-44e8-9c1f-b0e2301140ac"} 0dc8b8d4 body={"version":"0","id":"0f175f48-7517-6e23-4c3c-fe4bf2100c50","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "e83f5e27-75b7-4df7-b78b-0bc665d952c8"} bc4ee3a3 body={"version":"0","id":"3f98e4ac-a4d1-9f2d-f198-8d1ec89b9c25","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "293af7c7-dccd-436e-936d-a7add8005338"} 2ffc64ec body={"version":"0","id":"f4f67fd8-8326-f3ec-277b-fd80edea2bba","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "42e5638b-0323-4c2e-ad7b-040a012f4cf7"} 7c3ff0f3 body={"version":"0","id":"d3380eda-a2c8-279d-e49a-db46fdca6240","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "97b1e891-7993-48d1-ab02-f5b03d1039a1"} 6dd6e9c5 body={"version":"0","id":"03f29681-39d3-ed2a-8b48-51ef3645d184","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "79abb844-bea7-4b48-a773-0f4a0c1eb068"} 2b383a15 body={"version":"0","id":"625a25d2-9fa5-a87d-1e40-f2b69f2916c7","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "c474667d-a5e8-4448-ae8f-b2eccaac1f46"} b2e9064e body={"version":"0","id":"4bc7c8d0-e0e2-cbd3-e2f9-d2ea2ebe8711","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "808318e8-4a31-4c2b-9e0c-a080e7e31977"} dadbf4b9 body={"version":"0","id":"8f98aa23-0e9a-92d5-3f26-48f9bf2a5b45","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "9cc6653d-4c85-4f76-a1e8-90f36636fc74"} ecf72959 body={"version":"0","id":"6a5fa751-fafa-02d6-8ae7-45001d08cc61","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0880e3ba-7b40-4fb2-b9fd-83b9ceb47800"} 644ad71e body={"version":"0","id":"93c61399-2702-7389-bab0-b69740f6aa06","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "3924a3db-7203-4456-84cc-b13d8f70e499"} baf52ec9 body={"version":"0","id":"31752c44-83f8-5a64-7074-a0b53ea91e95","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "cee643f7-d602-489f-98ee-c35c3434c949"} fd1567e0 body={"version":"0","id":"c4856915-0391-9f76-ce12-083e43a10a03","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7045fa44-f7b6-4361-b66f-07e92eee8dce"} 86cd89d1 body={"version":"0","id":"2c8eb87c-b721-d271-c717-c0690ba3bf09","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "bab984c0-700b-43b8-bcdc-0e85f489a163"} 36194e53 body={"version":"0","id":"7f2682e4-eb5b-0648-229e-df5ccc3ac198","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "fa207de2-0847-48ba-8419-0a8238e284cb"} 06fa4121 body={"version":"0","id":"e7d26c6e-bdb7-6b0e-95af-03b23734db41","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a605ff03-baf0-40f6-a817-b85f91e51bbc"} f025f2c2 body={"version":"0","id":"c0723368-e3f6-9ded-6d8e-970f670995e5","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "13348cf7-8063-4176-abae-46c1bfd56771"} f25692ae body={"version":"0","id":"b5d7c85a-c396-21fb-62b1-da3fbf358195","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "4a8bf258-7e77-4da4-a022-6e47d67edc99"} 14507a38 body={"version":"0","id":"7cea04f2-82c5-ba0f-da88-05febfa04516","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f0228d27-04c9-42b1-9c7a-e8ec21389ff0"} ecf1a5f6 body={"version":"0","id":"21aebd10-4318-5852-e78b-7cc9ce8bc0ca","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "e6634bca-67f2-4732-ac8a-a1e02498f879"} 0f8244cb body={"version":"0","id":"ffee1f5a-ee51-02e2-4aa5-007da7c725fb","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:19 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "694d04ea-601b-43fd-ab01-64b34d5b585d"} 7760e430 body={"version":"0","id":"f03d12a8-224a-f97d-6be6-574b596b97aa","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "cd6e18f2-93d2-4942-9b47-932b5f569a54"} 769abeec body={"version":"0","id":"00a0e841-dc66-605d-2868-cd301e66ff15","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "b3be2763-12ec-4622-98aa-b61bcd0b8a49"} 9b99f691 body={"version":"0","id":"9894080e-53aa-c72d-364d-a36efc66fe7d","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "b0506bf2-20b2-41eb-a0ea-8c6be8a2605e"} 18272665 body={"version":"0","id":"f3d8a3e8-4bb6-3d8b-83ca-a0901e6025e5","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "1b6e6a68-5a33-4d0d-bdb2-3d7835692482"} 5d2d1758 body={"version":"0","id":"4885548b-29aa-49ba-270c-263c05df8847","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "32ca36c9-71c7-44aa-9903-3a4b1f9f8876"} fadfa206 body={"version":"0","id":"0194d653-c85a-326e-233c-410937a85083","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "52079b24-801b-468a-a4eb-240d3f3ea859"} 0f621742 body={"version":"0","id":"0301d559-bb39-63c3-1d32-e71dd5070e94","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "017f6150-db86-461a-a372-2b7e884c0d38"} 29cd81e9 body={"version":"0","id":"b199757a-60dd-918a-da49-2634bcd929ab","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "c9c05012-902d-489c-96e8-05ab408c6350"} d2f8c555 body={"version":"0","id":"3f99bc3c-6677-6e40-012e-bda602e3fa49","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "1c39eed5-f763-4444-8233-98189f85c0f9"} eec8b3ae body={"version":"0","id":"966b397a-15b1-2f20-a134-24432580132c","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "1d9773be-2510-4fa4-9921-030934b9bec6"} e2fcb4ba body={"version":"0","id":"dca15a2a-21f0-1205-c3cd-16ab4ded1fc0","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "6581af08-e7d3-46a2-8343-3691647e9aea"} d9c6c2c0 body={"version":"0","id":"ca18eb82-825e-8eb1-9c80-061267036a13","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "6c11662f-ffce-4ffe-a626-d6bfd5f3022d"} 5288a3ee body={"version":"0","id":"e5203c64-72f3-c1dd-464c-f1e73ae18934","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a48bf450-49b3-4aa9-acaf-755328f3159f"} d992bd08 body={"version":"0","id":"12a39616-24cb-a85e-c6fb-21f78e047ff6","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a00450e6-3843-4adc-9992-ba4115818c83"} 2a2f2058 body={"version":"0","id":"d06ce916-93cf-f187-3bfd-686e2d08a285","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "2d6efc99-5399-47ad-84ed-d70add192a4d"} 0cf52176 body={"version":"0","id":"0d0f2913-618d-d1fb-e7a1-174172a229e8","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "07f9b8e2-6010-45bc-a771-4bbe318f536d"} 8a73e105 body={"version":"0","id":"2135811e-504f-1362-36a0-b80c505700f1","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a76501cf-d97c-49cb-8c6f-55d767821607"} 74e31b0a body={"version":"0","id":"48755c49-0170-e298-cf02-f46e2f92ac3d","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "3120e7f3-2029-4477-af8e-8faeab6b7df2"} ddbd707b body={"version":"0","id":"469de7bb-122c-d145-b5d2-062494f9ba48","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:20 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7c06f9a9-90eb-4c66-97db-f267031ffdee"} 42380b60 body={"version":"0","id":"b882229b-9e23-52b1-9bb5-367deced25ca","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "d4117a84-1c22-46f2-a7fa-e9433b592e77"} a9873e15 body={"version":"0","id":"404d5be5-a28d-eda2-5b41-102d1e4f7176","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "25ba9183-edf6-4bae-997f-5723e1b63d33"} f50ba55d body={"version":"0","id":"b039bd9a-024a-99a5-c792-bdc2d72362b9","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "d56053f9-b9ab-43b3-8d90-f7e36d724751"} 1070b501 body={"version":"0","id":"506865fd-137a-78be-e61f-1c1e0dfe0139","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "6438f845-8386-481a-b5f1-ef14b1e4bdc9"} 2a862e94 body={"version":"0","id":"bd0563f4-4930-8ad7-7db5-d4f6e01e5a33","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "41591102-ac51-4b6c-96ec-af22bebfbf69"} bc64749a body={"version":"0","id":"b77a3219-eb7a-236f-f9cf-7a3e58b3c693","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "5255c2bf-ebca-4722-aca0-35f3998d33cd"} a9b84c74 body={"version":"0","id":"508128b8-200d-7078-a8ec-9bb338152976","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "1c7fd294-89e3-4eba-8e5b-b04324c11b84"} 4983d54f body={"version":"0","id":"131c01eb-83a7-8df5-720d-6458222752e1","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "50a77d01-148f-4057-aedd-65cf0dfbfcbe"} 9f493739 body={"version":"0","id":"da93ee23-afb4-db8f-89f1-da02b67b6549","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "aec4fbf4-76fd-49cc-8bbe-6de2925f0e4a"} c1557d16 body={"version":"0","id":"181edd71-066c-f335-7aca-3378e47c5fd4","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ea294fbf-a1d5-4649-912a-f9524613fda4"} e885c09f body={"version":"0","id":"6d635990-3be7-5453-c5f6-5627679eaa64","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "20881cd0-8c6e-47d0-97fd-06c3b89a6027"} b80a4ece body={"version":"0","id":"e81c03f1-cb21-1fea-1f52-887087d8f75a","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "2ac5e7b4-8a0e-4671-be16-9b29a8864c3f"} 1725f428 body={"version":"0","id":"4f2e81cf-3bd3-8b8c-ff4f-504ee42af980","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "68b90c5e-3656-4796-af1e-d1a9fd7e5954"} 0005d63e body={"version":"0","id":"666fc5c7-3302-999d-5b6b-5302f201555e","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "007984a1-7692-48b0-a7f9-0065981d88d7"} 114bbd72 body={"version":"0","id":"1dc0661c-3ee3-50dd-f77a-8294f623cfef","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "936b5822-dea9-4cb4-88a4-dc40d569c53e"} 10bd4baf body={"version":"0","id":"213406a7-ef97-211c-d779-f90f61f9babd","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ab71f312-c538-4803-9e4c-620041e0386e"} 6ff660db body={"version":"0","id":"1fc94236-bae9-cfe5-8533-a180c759e63f","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:21 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "e8473b01-1e74-4895-8bcd-e5f862ad0abc"} 351f7635 body={"version":"0","id":"6c6099b5-530a-aed7-38af-9957c975c15d","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f7a0a83d-182e-48c3-9dff-8e0eacb5cb39"} 6e28a53e body={"version":"0","id":"6e89c034-ef34-d67f-2155-97707bbe0d13","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f9819382-7df0-4c75-9ab6-b3bc3d6d0a63"} ba8b94a3 body={"version":"0","id":"d444bc35-3f76-7e4a-1e9b-b8c64a79453a","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "98bcf975-b779-4489-9256-018302d08549"} 16ed8ef4 body={"version":"0","id":"b12d3ab1-38d0-6d78-62e4-73ec242a4d01","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "4223acfc-5976-4c69-84a0-85b4ec6871f4"} a7eaf3d6 body={"version":"0","id":"3839ea1b-fa23-ffc2-860a-58499480808f","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7bd2c288-7627-471a-9018-899317675713"} 85bfbcee body={"version":"0","id":"3d8a0da4-4419-6020-50e4-056f809d54ce","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "8d58a1eb-70ad-423f-b968-d0c80fe5cb99"} 26014d5c body={"version":"0","id":"f64044f0-77bf-e60c-5091-d2322ab59f3f","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "5b4da973-38a8-4e39-b48a-83700a625bdb"} 9eec79f7 body={"version":"0","id":"09e09254-35dd-3c6e-516e-352f551a95ab","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "63e6cadc-14c7-45b9-bfa9-ef486c5673e8"} d2ed4c9c body={"version":"0","id":"86cd81f3-98eb-686b-525e-110cd2bac4c5","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "5b12a6bf-9498-4a32-b90e-10fbec3214ab"} 680f9a82 body={"version":"0","id":"f19dfd6f-1d4e-c853-5c8b-307b41990cd6","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "8cf1adf4-bb0d-41b9-b72c-9be972ecb8c6"} 9d0027bc body={"version":"0","id":"80b2b2d5-d43c-e8ce-a9da-222bb601c992","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "b9740ec7-b61c-49c6-9e35-2247b15c8891"} e82009c8 body={"version":"0","id":"8dc47ffd-a54c-e82d-f1a1-3db1eb776c59","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "dd4ee6a8-484f-420d-ae83-bfdfa14ad991"} aa79bf58 body={"version":"0","id":"8b47c57c-5a25-5cd1-36ea-89ae87ec6d4c","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "2a01bcd8-7bde-4045-947e-e37552af577f"} 42d0bfb2 body={"version":"0","id":"f6ce0933-3150-fc5c-2fa1-11b21464f50a","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ebb13e5d-70d2-4edb-bfdf-77e1c9336d92"} c9a4d59c body={"version":"0","id":"5674418d-b539-46d2-f645-4c7b4520a0ca","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "344e3f91-bd76-4777-8c1a-882bffcc6f8e"} 5c94b8cf body={"version":"0","id":"dbf1cd94-4f67-4d0d-5aa4-5fbb1686a003","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f704964c-a616-411b-be19-3d9aa092aef9"} 51894983 body={"version":"0","id":"3bcb100b-97a0-fbbc-c5cd-c5e833bd6a66","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ddcbd11d-fe93-4aa9-ad8c-60fb5360d940"} bd3649d3 body={"version":"0","id":"8efa9f83-becf-a137-34da-966134701b41","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "44a21102-3cb0-4cc1-b0ad-8d4a02b53edb"} abb8a006 body={"version":"0","id":"4133a606-50f7-10f9-3e7a-b13b431ac31a","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:22 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "cbd0842a-a41a-42d7-8c8b-2e73b619d925"} bd8a744f body={"version":"0","id":"68964a5a-1fde-3987-ec07-a5613a2be992","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "efdb2d94-b594-47ee-936b-8cff4eccfb81"} de64f3c2 body={"version":"0","id":"56fad72b-29c5-630a-3237-472b2126570a","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "055d1675-e470-4e34-a7b8-69f6ccd48580"} 9f5d0ea7 body={"version":"0","id":"87043888-0833-0324-599a-c32b4bb3ab77","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "680f04f6-ef7f-4d02-8ac3-36de24f393cd"} 97414892 body={"version":"0","id":"52665406-7aaf-2b25-c1bf-b5d7f1fb294e","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "4c0bf6da-ea07-4f13-958b-b30e6a6c6e0c"} 3caca6d7 body={"version":"0","id":"b2fb7b3a-d980-21d9-66cd-0cffcb066387","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "4c18175a-d2f9-4bac-a787-5472de981b09"} 088e2cea body={"version":"0","id":"e7b6a8e3-7dfa-c428-4fa0-234ffe34de05","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "79c21f55-940f-4f41-8d04-d30fb8e1f51a"} c0b38265 body={"version":"0","id":"5e819da3-2171-ab45-67c8-35a6f307e8bf","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "46d6b17c-e3f1-4b8c-9f52-ce73bff60a35"} 19151776 body={"version":"0","id":"2f7099bd-8c6c-b238-da4b-f3b8893ad041","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "f1d66874-5b44-49e8-979e-7295a486a8ad"} 58dd26fa body={"version":"0","id":"54612acc-0ed2-9110-381b-7bcc262db0c1","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "30b1d75b-6c5b-4cd1-98ca-3621442e04a6"} 2c961f87 body={"version":"0","id":"64f0ff43-d401-4ac6-bc1b-c2fb0a68973e","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "842ba86e-40b4-4e27-817f-64dc32fb27ba"} 795cd755 body={"version":"0","id":"a29a1975-3d4c-68d3-6741-5d8e486aef2b","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "794de016-adfe-46ab-8cca-cfed36440d59"} 64197f66 body={"version":"0","id":"9383c8a9-81b7-b096-0811-f231821b6fea","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "54bbcad5-daff-4865-8305-db0e6f963276"} a742cfe9 body={"version":"0","id":"d409a64b-0a08-3099-b15a-c217d1586e5b","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0a2569ed-7a97-49c5-a8e1-dea5be9566f2"} d960b6cc body={"version":"0","id":"59a280d2-76d5-2176-a83f-30ea22802f59","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "156c9a18-befe-4e10-b982-366ccbe9f1d0"} a3fa6266 body={"version":"0","id":"dd8e9cf2-3168-4bd9-6a75-ef07b3585e11","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "94fa9ff9-1d23-464d-85e5-ec2b454d17ef"} 15d51507 body={"version":"0","id":"f973d2b1-2cb0-26d5-9a28-9607b35ea748","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:23 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7d4936b3-f6cb-4c36-93db-029facefbd11"} 82c04513 body={"version":"0","id":"cabc3259-8bfc-7431-448f-cc025fecc7d2","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "daba2a26-55f9-4c97-93ff-f6a5508e8019"} 44edacc6 body={"version":"0","id":"b132e5a0-04eb-aac3-306a-602e95a6ed03","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "2df0fcf0-cb63-4f4a-9163-e0d93e200fd7"} 544ecc57 body={"version":"0","id":"4ac07465-58b8-2a41-b08e-aaa4bef1a349","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "adecac17-3680-4dda-ad25-3e41f12a6892"} bcc2ae98 body={"version":"0","id":"6f03fd6e-9749-1bda-94e8-c20e3571592d","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "7f7cd662-6bca-4cd6-9c68-794b48221601"} fb2f3fe9 body={"version":"0","id":"228eabfc-731b-54d4-f3ef-377975e61242","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "592ab654-c0ff-4f6f-86b5-a37984a2ab1b"} b927934c body={"version":"0","id":"bb7d6ea4-9ff9-a033-e450-fb57c64ac749","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:24 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a0e789bd-ae12-4b20-a3e8-de621ef26e31"} e41d155e body={"version":"0","id":"92f53dea-8276-89fa-786d-1b3753a2ae6e","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:25 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "99bf862f-6c86-4788-86f9-5c9c37397b0c"} 01a01dd5 body={"version":"0","id":"e815c54d-2444-1b4a-1ff7-903f46b50069","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:25 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0d35fc44-fecc-485d-a40a-27904ed9161f"} 2d674ced body={"version":"0","id":"ffbb97d6-c701-7891-27f1-b4e0e26baeff","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:25 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ca25de9c-afde-4d75-84d5-a8da27f076c6"} 1d1e6531 body={"version":"0","id":"ca5c7c51-6350-8364-8210-0ad63e59a9d4","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:25 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "499f1edc-d488-46ba-95d4-378f5c0598e1"} 1230e875 body={"version":"0","id":"75678f47-05e9-143d-61ba-12b1a7132603","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
- `09:46:05` 12-13 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "0b5b85e5-7737-4523-a8ac-d240f6fa4969"} 71c7288b body={"version":"0","id":"807f3486-3f26-d923-65bd-fc7caacabee5","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "9b82e533-cd7b-4d26-9987-a99772b318f7"} 4f46260b body={"version":"0","id":"8057df81-20c4-32c0-4a58-82788f35dcf6","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "57543a3c-5b9d-4466-bb52-e6b15d3eac43"} e52b8e72 body={"version":"0","id":"3c53c7ef-4969-d2d5-afff-d6d646ef53c3","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "77146121-d823-4f38-9065-3b9be327ead4"} 407b7be1 body={"version":"0","id":"4c782100-59d8-aabc-0c80-99ae3d08a81d","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:26 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "950dc609-4e2f-40be-a2da-3710f7705cf3"} 3b32768a body={"version":"0","id":"3e34f018-d973-075e-d3d8-0c4ab39eb394","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "3fa365ea-f6be-4989-a856-21e883b6bbf1"} ae9dfe06 body={"version":"0","id":"07d2e96d-10e6-389f-7538-e003739ec069","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ade82476-ff92-4216-bbd2-04c2c8884f53"} 8200fc8b body={"version":"0","id":"8bee0102-bfb7-f93c-4cfb-f460da63d661","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "946f7b6e-cc9e-4f2a-bfb6-bb4fb26c8a14"} ff1f07a7 body={"version":"0","id":"0a327b95-6d6b-f45b-225c-e30b9ca6fcca","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
- `09:46:05` 12-13 03:28:27 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "474cf048-0622-47e1-9193-db608254c2c8"} f5bf3527 body={"version":"0","id":"0844de53-e624-855d-58d5-e603569d1a0d","detail-type":"jhsignal.revised","source":"justhodl.jhsignal-bridge","account":"857687956942","time":
