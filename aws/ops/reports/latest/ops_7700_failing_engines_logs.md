# ops 7700 - newest failing run's log for six failing engines (read-only)

**Status:** success  
**Duration:** 4.7s  
**Finished:** 2026-12-13T18:17:04+00:00  

## Log
## justhodl-proven-alpha

- `18:17:01` stream last event 2026-12-12T23:13, 10 events
- `18:17:01` 12-12 22:40:07 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `18:17:01` 12-12 22:40:07 START RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc Version: $LATEST
- `18:17:01` 12-12 22:50:08 END RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc
- `18:17:01` 12-12 22:50:08 REPORT RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc	Duration: 600000.00 ms	Billed Duration: 600571 ms	Memory Size: 512 MB	Max Memory Used: 512 MB	Init Duration: 570.36 ms	Status: timeout
- `18:17:01` 12-12 22:51:05 START RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc Version: $LATEST
- `18:17:01` 12-12 23:01:05 END RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc
- `18:17:01` 12-12 23:01:05 REPORT RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc	Duration: 600000.00 ms	Billed Duration: 600000 ms	Memory Size: 512 MB	Max Memory Used: 512 MB	Status: timeout
- `18:17:01` 12-12 23:03:08 START RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc Version: $LATEST
- `18:17:01` 12-12 23:13:08 END RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc
- `18:17:01` 12-12 23:13:08 REPORT RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc	Duration: 600000.00 ms	Billed Duration: 600000 ms	Memory Size: 512 MB	Max Memory Used: 512 MB	Status: timeout
- `18:17:01` REPORT RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc Duration: 600000.00 ms Billed Duration: 600571 ms Memory Size: 512 MB Max Memory Used: 512 MB Init Duration: 570.36 ms Status: timeout
- `18:17:01` REPORT RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc Duration: 600000.00 ms Billed Duration: 600000 ms Memory Size: 512 MB Max Memory Used: 512 MB Status: timeout
- `18:17:01` REPORT RequestId: e46b1dcd-40f2-4767-9c90-47797a9a3ccc Duration: 600000.00 ms Billed Duration: 600000 ms Memory Size: 512 MB Max Memory Used: 512 MB Status: timeout
## justhodl-morning-intelligence

- `18:17:03` stream last event 2026-12-13T16:57, 19 events
- `18:17:03` 12-13 16:44:24 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `18:17:03` 12-13 16:44:25 START RequestId: 20b03539-3551-4e85-b823-a35a04727317 Version: $LATEST
- `18:17:03` 12-13 16:44:25 [START] morning-intelligence v3 action=morning
- `18:17:03` 12-13 16:44:25 [WEIGHTS] 260 loaded
- `18:17:03` 12-13 16:44:34 [DATA] Khalid={'call': None, 'calls_eligible': False, 'reason': 'Model validation and account-specific portfolio constraints are not established.', 'regime': None, 'score': None, 'signals': [], 'sizing_eligible': False, 'status': 'unvalidated', 'value': None} BTC=$None FG=7 MVRV=None
- `18:17:03` 12-13 16:49:25 END RequestId: 20b03539-3551-4e85-b823-a35a04727317
- `18:17:03` 12-13 16:49:25 REPORT RequestId: 20b03539-3551-4e85-b823-a35a04727317	Duration: 300000.00 ms	Billed Duration: 300657 ms	Memory Size: 1536 MB	Max Memory Used: 1535 MB	Init Duration: 656.08 ms	Status: timeout | XRAY TraceId: 1-6b1ecb68-7288a5f020dbc0b51d935aa7	SegmentId: 0f741d68d484cade	Sampled: true
- `18:17:03` 12-13 16:50:19 START RequestId: 20b03539-3551-4e85-b823-a35a04727317 Version: $LATEST
- `18:17:03` 12-13 16:50:19 [START] morning-intelligence v3 action=morning
- `18:17:03` 12-13 16:50:19 [WEIGHTS] 260 loaded
- `18:17:03` 12-13 16:50:27 [DATA] Khalid={'call': None, 'calls_eligible': False, 'reason': 'Model validation and account-specific portfolio constraints are not established.', 'regime': None, 'score': None, 'signals': [], 'sizing_eligible': False, 'status': 'unvalidated', 'value': None} BTC=$None FG=7 MVRV=None
- `18:17:03` 12-13 16:55:18 END RequestId: 20b03539-3551-4e85-b823-a35a04727317
- `18:17:03` 12-13 16:55:18 REPORT RequestId: 20b03539-3551-4e85-b823-a35a04727317	Duration: 300000.00 ms	Billed Duration: 300000 ms	Memory Size: 1536 MB	Max Memory Used: 1535 MB	Status: timeout | XRAY TraceId: 1-6b1ecb68-7288a5f020dbc0b51d935aa7	SegmentId: 0c99b923ed042802	Sampled: true
- `18:17:03` 12-13 16:57:17 START RequestId: 20b03539-3551-4e85-b823-a35a04727317 Version: $LATEST
- `18:17:03` 12-13 16:57:17 [START] morning-intelligence v3 action=morning
- `18:17:03` 12-13 16:57:17 [WEIGHTS] 260 loaded
- `18:17:03` 12-13 16:57:25 [DATA] Khalid={'call': None, 'calls_eligible': False, 'reason': 'Model validation and account-specific portfolio constraints are not established.', 'regime': None, 'score': None, 'signals': [], 'sizing_eligible': False, 'status': 'unvalidated', 'value': None} BTC=$None FG=7 MVRV=None
- `18:17:03` 12-13 17:02:16 END RequestId: 20b03539-3551-4e85-b823-a35a04727317
- `18:17:03` 12-13 17:02:16 REPORT RequestId: 20b03539-3551-4e85-b823-a35a04727317	Duration: 300000.00 ms	Billed Duration: 300000 ms	Memory Size: 1536 MB	Max Memory Used: 1535 MB	Status: timeout | XRAY TraceId: 1-6b1ecb68-7288a5f020dbc0b51d935aa7	SegmentId: 652ceb1f7fd20f8b	Sampled: true
- `18:17:03` REPORT RequestId: 20b03539-3551-4e85-b823-a35a04727317 Duration: 300000.00 ms Billed Duration: 300657 ms Memory Size: 1536 MB Max Memory Used: 1535 MB Init Duration: 656.08 ms Status: timeout
XRAY Tra
- `18:17:03` REPORT RequestId: 20b03539-3551-4e85-b823-a35a04727317 Duration: 300000.00 ms Billed Duration: 300000 ms Memory Size: 1536 MB Max Memory Used: 1535 MB Status: timeout
XRAY TraceId: 1-6b1ecb68-7288a5f0
- `18:17:03` REPORT RequestId: 20b03539-3551-4e85-b823-a35a04727317 Duration: 300000.00 ms Billed Duration: 300000 ms Memory Size: 1536 MB Max Memory Used: 1535 MB Status: timeout
XRAY TraceId: 1-6b1ecb68-7288a5f0
## justhodl-cycle-clock

- `18:17:04` stream last event 2026-12-13T13:32, 8 events
- `18:17:04` 12-13 13:30:53 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `18:17:04` 12-13 13:30:53 START RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9 Version: $LATEST
- `18:17:04` 12-13 13:31:27 [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 29, in lambda_handler |     result=run(client,bucket,event.get('request_id',execution_id),execution_id) |   File "/var/task/cycl
- `18:17:04` 12-13 13:31:27 END RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9
- `18:17:04` 12-13 13:31:27 REPORT RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9	Duration: 33891.97 ms	Billed Duration: 34286 ms	Memory Size: 512 MB	Max Memory Used: 372 MB	Init Duration: 393.56 ms	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: 267ebbb484c38ba9	Sampled: true
- `18:17:04` 12-13 13:32:26 START RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9 Version: $LATEST
- `18:17:04` 12-13 13:32:27 END RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9
- `18:17:04` 12-13 13:32:27 REPORT RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9	Duration: 540.59 ms	Billed Duration: 541 ms	Memory Size: 512 MB	Max Memory Used: 372 MB	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: 6be1096adc59f343	Sampled: true
- `18:17:04` REPORT RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9 Duration: 33891.97 ms Billed Duration: 34286 ms Memory Size: 512 MB Max Memory Used: 372 MB Init Duration: 393.56 ms 
XRAY TraceId: 1-6b1e9dfe-06
- `18:17:04` REPORT RequestId: 1a257348-b5f7-47c5-b56b-f829d5c8fda9 Duration: 540.59 ms Billed Duration: 541 ms Memory Size: 512 MB Max Memory Used: 372 MB 
XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34 Segmen
## justhodl-macro-nowcast

- `18:17:04` stream last event 2026-12-13T13:32, 8 events
- `18:17:04` 12-13 13:30:55 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `18:17:04` 12-13 13:30:55 START RequestId: 68f633e2-f8f8-4709-887b-24db52459192 Version: $LATEST
- `18:17:04` 12-13 13:31:00 [ERROR] RuntimeError: Native nowcast publication failed; inspect reviewed request evidence | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 23, in lambda_handler |     result=run(client,bucket,event.get('request_id',execution_id),execution_id) |   File "/var/task/no
- `18:17:04` 12-13 13:31:00 END RequestId: 68f633e2-f8f8-4709-887b-24db52459192
- `18:17:04` 12-13 13:31:00 REPORT RequestId: 68f633e2-f8f8-4709-887b-24db52459192	Duration: 4308.47 ms	Billed Duration: 4662 ms	Memory Size: 512 MB	Max Memory Used: 141 MB	Init Duration: 352.86 ms	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: 2f4594ad61bc191c	Sampled: true
- `18:17:04` 12-13 13:32:00 START RequestId: 68f633e2-f8f8-4709-887b-24db52459192 Version: $LATEST
- `18:17:04` 12-13 13:32:00 END RequestId: 68f633e2-f8f8-4709-887b-24db52459192
- `18:17:04` 12-13 13:32:00 REPORT RequestId: 68f633e2-f8f8-4709-887b-24db52459192	Duration: 259.88 ms	Billed Duration: 260 ms	Memory Size: 512 MB	Max Memory Used: 141 MB	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: b6cc8d3d4d7a194a	Sampled: true
- `18:17:04` REPORT RequestId: 68f633e2-f8f8-4709-887b-24db52459192 Duration: 4308.47 ms Billed Duration: 4662 ms Memory Size: 512 MB Max Memory Used: 141 MB Init Duration: 352.86 ms 
XRAY TraceId: 1-6b1e9dfe-06e4
- `18:17:04` REPORT RequestId: 68f633e2-f8f8-4709-887b-24db52459192 Duration: 259.88 ms Billed Duration: 260 ms Memory Size: 512 MB Max Memory Used: 141 MB 
XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34 Segmen
## justhodl-estimate-revisions

- `18:17:04` stream last event 2026-12-13T12:02, 17 events
- `18:17:04` 12-13 12:01:00 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `18:17:04` 12-13 12:01:00 START RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153 Version: $LATEST
- `18:17:04` 12-13 12:01:02 [ERROR] ValueError: Original received calendar required | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 452, in lambda_handler |     calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_eviden
- `18:17:04` 12-13 12:01:02 END RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153
- `18:17:04` 12-13 12:01:02 REPORT RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153	Duration: 1207.80 ms	Billed Duration: 1625 ms	Memory Size: 512 MB	Max Memory Used: 142 MB	Init Duration: 416.55 ms	 | XRAY TraceId: 1-6b1e88fc-30c6cc0e185c5b975988e538	SegmentId: e6600af3932beb50	Sampled: true
- `18:17:04` 12-13 12:02:09 START RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153 Version: $LATEST
- `18:17:04` 12-13 12:02:17 [fmp-bankfirst] hits=0 own=0 stale=9 misses=38 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=10.6s
- `18:17:04` 12-13 12:02:18 [fmp-bankfirst] hits=0 own=0 stale=9 misses=39 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=11.0s
- `18:17:04` 12-13 12:02:18 [fmp-bankfirst] hits=0 own=0 stale=9 misses=40 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=11.4s
- `18:17:04` 12-13 12:02:18 [fmp-bankfirst] hits=0 own=0 stale=9 misses=41 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=11.9s
- `18:17:04` 12-13 12:02:21 [fmp-bankfirst] analyst-estimates: 25 consecutive misses - live for the rest of this invocation
- `18:17:04` 12-13 12:02:21 [fmp-bankfirst] analyst-estimates: 26 consecutive misses - live for the rest of this invocation
- `18:17:04` 12-13 12:02:21 [fmp-bankfirst] analyst-estimates: 27 consecutive misses - live for the rest of this invocation
- `18:17:04` 12-13 12:02:22 [fmp-bankfirst] analyst-estimates: 28 consecutive misses - live for the rest of this invocation
- `18:17:04` 12-13 12:02:22 [fmp-bankfirst] analyst-estimates: 29 consecutive misses - live for the rest of this invocation
- `18:17:04` 12-13 12:02:25 END RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153
- `18:17:04` 12-13 12:02:25 REPORT RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153	Duration: 16468.74 ms	Billed Duration: 16469 ms	Memory Size: 512 MB	Max Memory Used: 236 MB	 | XRAY TraceId: 1-6b1e88fc-30c6cc0e185c5b975988e538	SegmentId: 53717b3078353a74	Sampled: true
- `18:17:04` REPORT RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153 Duration: 1207.80 ms Billed Duration: 1625 ms Memory Size: 512 MB Max Memory Used: 142 MB Init Duration: 416.55 ms 
XRAY TraceId: 1-6b1e88fc-30c6
- `18:17:04` REPORT RequestId: 5dfdab32-ee3d-4511-bf13-5a96974c1153 Duration: 16468.74 ms Billed Duration: 16469 ms Memory Size: 512 MB Max Memory Used: 236 MB 
XRAY TraceId: 1-6b1e88fc-30c6cc0e185c5b975988e538 Se
## justhodl-signal-genealogy

- `18:17:04` stream last event 2026-12-13T13:48, 13 events
- `18:17:04` 12-13 13:30:59 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:***
- `18:17:04` 12-13 13:30:59 START RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3 Version: $LATEST
- `18:17:04` 12-13 13:35:57 [ERROR] ValueError: complete_artifact_exceeds_budget | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 33, in lambda_handler |     result=run(client,client,cutoff,Path(directory)/'run',guard) |   File "/var/task/genealogy_native_runtime.py", line 105, in run |     pr
- `18:17:04` 12-13 13:35:57 END RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3
- `18:17:04` 12-13 13:35:57 REPORT RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3	Duration: 298484.15 ms	Billed Duration: 298653 ms	Memory Size: 2048 MB	Max Memory Used: 571 MB	Init Duration: 168.36 ms	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: a7f49c9c7a076b20	Sampled: true
- `18:17:04` 12-13 13:36:58 START RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3 Version: $LATEST
- `18:17:04` 12-13 13:42:01 [ERROR] ValueError: complete_artifact_exceeds_budget | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 33, in lambda_handler |     result=run(client,client,cutoff,Path(directory)/'run',guard) |   File "/var/task/genealogy_native_runtime.py", line 105, in run |     pr
- `18:17:04` 12-13 13:42:01 END RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3
- `18:17:04` 12-13 13:42:01 REPORT RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3	Duration: 302651.68 ms	Billed Duration: 302652 ms	Memory Size: 2048 MB	Max Memory Used: 573 MB	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: d269829f3f197b85	Sampled: true
- `18:17:04` 12-13 13:43:47 START RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3 Version: $LATEST
- `18:17:04` 12-13 13:48:46 [ERROR] ValueError: complete_artifact_exceeds_budget | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 33, in lambda_handler |     result=run(client,client,cutoff,Path(directory)/'run',guard) |   File "/var/task/genealogy_native_runtime.py", line 105, in run |     pr
- `18:17:04` 12-13 13:48:46 END RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3
- `18:17:04` 12-13 13:48:46 REPORT RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3	Duration: 299173.25 ms	Billed Duration: 299174 ms	Memory Size: 2048 MB	Max Memory Used: 573 MB	 | XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34	SegmentId: 1602b8e881af89d7	Sampled: true
- `18:17:04` REPORT RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3 Duration: 298484.15 ms Billed Duration: 298653 ms Memory Size: 2048 MB Max Memory Used: 571 MB Init Duration: 168.36 ms 
XRAY TraceId: 1-6b1e9dfe
- `18:17:04` REPORT RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3 Duration: 302651.68 ms Billed Duration: 302652 ms Memory Size: 2048 MB Max Memory Used: 573 MB 
XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34
- `18:17:04` REPORT RequestId: 388652a7-b1e8-43cc-9b7a-13281c1984e3 Duration: 299173.25 ms Billed Duration: 299174 ms Memory Size: 2048 MB Max Memory Used: 573 MB 
XRAY TraceId: 1-6b1e9dfe-06e4367c74ebcc8207fe2a34
