# ops 7974 - port-cargo run check

**Status:** failure  
**Duration:** 851.2s  
**Finished:** 2026-12-15T10:54:06+00:00  

## Log
## runs since 10:00 UTC

- `10:39:56` stream $LATEST]4df4744175cd4f39b14fa0c59730d3db (13 events)
- `10:39:56`   10:11:31 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `10:39:56`   10:11:31 START RequestId: a5329073-3a74-4800-9157-256b917e0793 Version: $LATEST
- `10:39:56`   10:11:34 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `10:39:56`   10:12:36 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `10:39:56`   10:13:39 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `10:39:56`   10:14:41 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `10:39:56`   10:15:43 [port-cargo] provider quota throttle 5/8; retrying in 62s
- `10:39:56`   10:16:46 [port-cargo] provider quota throttle 6/8; retrying in 62s
- `10:39:56`   10:17:48 [port-cargo] provider quota throttle 7/8; retrying in 62s
- `10:39:56`   10:18:50 [port-cargo] provider quota throttle 8/8; retrying in 62s
- `10:39:56`   10:19:52 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py",
- `10:39:56`   10:19:52 END RequestId: a5329073-3a74-4800-9157-256b917e0793
- `10:39:56`   10:19:52 REPORT RequestId: a5329073-3a74-4800-9157-256b917e0793	Duration: 500961.76 ms	Billed Duration: 501488 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 525.67 ms	
XRAY TraceId: 1-6b211253-0ee9d1c43f2699fe4d1b77b3	SegmentId: 4186b5a25acd7b3f	Sampled: true
## file state

- `10:39:57` data/port-cargo.json LastModified=2026-12-13T12:41:48+00:00 bytes=15119951 generated_at=2026-12-13T12:40:37.685707+00:00 version=1.3.2 fetch_status=OK n_rows_window=86982 n_ports=2071 latest_data_date=2026-12-04 complete_through=2026-12-04 gaps=[]
## async invoke

- `10:39:57` async invoke status=202 at 2026-12-15T10:39:57.403732+00:00
## logs of the async run

- `10:54:05` stream $LATEST]acb2db7edebf420e91a0796bd0e786e9 (19 events)
- `10:54:05`   10:39:57 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `10:54:05`   10:39:58 START RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff Version: $LATEST
- `10:54:05`   10:40:01 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `10:54:05`   10:41:04 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `10:54:05`   10:42:06 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `10:54:05`   10:43:19 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `10:54:05`   10:44:22 [port-cargo] provider quota throttle 5/8; retrying in 62s
- `10:54:05`   10:45:24 [port-cargo] provider quota throttle 6/8; retrying in 62s
- `10:54:05`   10:46:26 [port-cargo] provider quota throttle 7/8; retrying in 62s
- `10:54:05`   10:47:29 [port-cargo] provider quota throttle 8/8; retrying in 62s
- `10:54:05`   10:48:31 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py",
- `10:54:05`   10:48:31 END RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff
- `10:54:05`   10:48:31 REPORT RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff	Duration: 513195.04 ms	Billed Duration: 513663 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 467.18 ms	
XRAY TraceId: 1-6b2118fd-2d81f1937620709c385cb5b6	SegmentId: 747d2c441e5fc301	Sampled: true
- `10:54:05`   10:49:34 START RequestId: dc81b202-9c7e-486b-ab18-f988e5a595ff Version: $LATEST
- `10:54:05`   10:49:37 [port-cargo] provider quota throttle 1/8; retrying in 62s
- `10:54:05`   10:50:40 [port-cargo] provider quota throttle 2/8; retrying in 62s
- `10:54:05`   10:51:42 [port-cargo] provider quota throttle 3/8; retrying in 62s
- `10:54:05`   10:52:44 [port-cargo] provider quota throttle 4/8; retrying in 62s
- `10:54:05`   10:53:46 [port-cargo] provider quota throttle 5/8; retrying in 62s
## file state after

- `10:54:06` data/port-cargo.json LastModified=2026-12-13T12:41:48+00:00 bytes=15119951 generated_at=2026-12-13T12:40:37.685707+00:00 version=1.3.2 fetch_status=OK n_rows_window=86982 n_ports=2071 latest_data_date=2026-12-04 complete_through=2026-12-04 gaps=[]
- `10:54:06` ✗ data/port-cargo.json rewritten by the live run: False (checked 2026-12-15T10:54:06.258930+00:00)
