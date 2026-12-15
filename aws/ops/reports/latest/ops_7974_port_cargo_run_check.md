# ops 7974 - port-cargo run check

**Status:** success  
**Duration:** 63.1s  
**Finished:** 2026-12-15T11:13:51+00:00  

## Log
## runs since 10:00 UTC

- `11:12:48` stream $LATEST]acb2db7edebf420e91a0796bd0e786e9 (37 events)
- `11:12:48`   10:39:57 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `11:12:48`   10:39:58 START RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff Version: $LATEST
- `11:12:48`   10:40:01 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `11:12:48`   10:41:04 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `11:12:48`   10:42:06 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `11:12:48`   10:43:19 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `11:12:48`   10:44:22 [port-cargo] provider quota throttle 5/8; retrying in 62s
- `11:12:48`   10:45:24 [port-cargo] provider quota throttle 6/8; retrying in 62s
- `11:12:48`   10:46:26 [port-cargo] provider quota throttle 7/8; retrying in 62s
- `11:12:48`   10:47:29 [port-cargo] provider quota throttle 8/8; retrying in 62s
- `11:12:48`   10:48:31 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py",
- `11:12:48`   10:48:31 END RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff
- `11:12:48`   10:48:31 REPORT RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff	Duration: 513195.04 ms	Billed Duration: 513663 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 467.18 ms	
XRAY TraceId: 1-6b2118fd-2d81f1937620709c385cb5b6	SegmentId: 747d2c441e5fc301	Sampled: true
- `11:12:48`   10:49:34 START RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff Version: $LATEST
- `11:12:48`   10:49:37 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `11:12:48`   10:50:40 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `11:12:48`   10:51:42 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `11:12:48`   10:52:44 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `11:12:48`   10:53:46 [port-cargo] provider quota throttle 5/8; retrying in 62s
- `11:12:48`   10:54:49 [port-cargo] provider quota throttle 6/8; retrying in 62s
- `11:12:48`   10:55:51 [port-cargo] provider quota throttle 7/8; retrying in 62s
- `11:12:48`   10:56:53 [port-cargo] provider quota throttle 8/8; retrying in 62s
- `11:12:48`   10:57:56 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py",
- `11:12:48`   10:57:56 END RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff
- `11:12:48`   10:57:56 REPORT RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff	Duration: 501393.46 ms	Billed Duration: 501394 ms	Memory Size: 1536 MB	Max Memory Used: 218 MB	
XRAY TraceId: 1-6b2118fd-2d81f1937620709c385cb5b6	SegmentId: 236a2c40a1787b2a	Sampled: true
- `11:12:48`   10:59:57 START RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff Version: $LATEST
- `11:12:48`   11:00:00 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `11:12:48`   11:01:02 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `11:12:48`   11:02:04 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `11:12:48`   11:03:07 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `11:12:48`   11:04:09 [port-cargo] provider quota throttle 5/8; retrying in 62s
- `11:12:48`   11:05:11 [port-cargo] provider quota throttle 6/8; retrying in 62s
- `11:12:48`   11:06:13 [port-cargo] provider quota throttle 7/8; retrying in 62s
- `11:12:48`   11:07:16 [port-cargo] provider quota throttle 8/8; retrying in 62s
- `11:12:48`   11:08:18 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py",
- `11:12:48`   11:08:18 END RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff
- `11:12:48`   11:08:18 REPORT RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff	Duration: 501362.81 ms	Billed Duration: 501363 ms	Memory Size: 1536 MB	Max Memory Used: 247 MB	
XRAY TraceId: 1-6b2118fd-2d81f1937620709c385cb5b6	SegmentId: 5ea271c4720af5e7	Sampled: true
- `11:12:49` stream $LATEST]4df4744175cd4f39b14fa0c59730d3db (13 events)
- `11:12:49`   10:11:31 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `11:12:49`   10:11:31 START RequestId: a5329073-3a74-4800-9157-256b917e0793 Version: $LATEST
- `11:12:49`   10:11:34 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `11:12:49`   10:12:36 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `11:12:49`   10:13:39 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `11:12:49`   10:14:41 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `11:12:49`   10:15:43 [port-cargo] provider quota throttle 5/8; retrying in 62s
- `11:12:49`   10:16:46 [port-cargo] provider quota throttle 6/8; retrying in 62s
- `11:12:49`   10:17:48 [port-cargo] provider quota throttle 7/8; retrying in 62s
- `11:12:49`   10:18:50 [port-cargo] provider quota throttle 8/8; retrying in 62s
- `11:12:49`   10:19:52 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py",
- `11:12:49`   10:19:52 END RequestId: a5329073-3a74-4800-9157-256b917e0793
- `11:12:49`   10:19:52 REPORT RequestId: a5329073-3a74-4800-9157-256b917e0793	Duration: 500961.76 ms	Billed Duration: 501488 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 525.67 ms	
XRAY TraceId: 1-6b211253-0ee9d1c43f2699fe4d1b77b3	SegmentId: 4186b5a25acd7b3f	Sampled: true
## file state

- `11:12:50` data/port-cargo.json LastModified=2026-12-13T12:41:48+00:00 bytes=15119951 generated_at=2026-12-13T12:40:37.685707+00:00 version=1.3.2 fetch_status=OK n_rows_window=86982 n_ports=2071 latest_data_date=2026-12-04 complete_through=2026-12-04 gaps=[]
## provider precheck (one feature query every 6 s for 60 s)

- `11:12:50` 429 exceeded (56277 request units)! maximum 
- `11:12:56` 429 exceeded (62817 request units)! maximum 
- `11:13:02` 429 exceeded (8962 request units)! maximum a
- `11:13:08` 429 exceeded (15353 request units)! maximum 
- `11:13:14` 429 exceeded (21981 request units)! maximum 
- `11:13:21` 429 exceeded (28041 request units)! maximum 
- `11:13:27` 429 exceeded (33904 request units)! maximum 
- `11:13:33` 429 exceeded (40570 request units)! maximum 
- `11:13:39` 429 exceeded (47148 request units)! maximum 
- `11:13:45` 429 exceeded (53638 request units)! maximum 
- `11:13:51` ⚠ PortWatch still refuses every feature query; no invoke (it would only be throttled)
