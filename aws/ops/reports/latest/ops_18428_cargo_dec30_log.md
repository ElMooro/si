# ops 18428 - port cargo log lines

**Status:** success  
**Duration:** 1.2s  
**Finished:** 2026-12-31T09:54:18+00:00  

## Log
## Dec 26

- `09:54:17` 12:42:48 [port-cargo] DONE 0.0s — ports=2071 rows=86982 age=8d status=OK gaps=0
- `09:54:17` 12:42:50 REPORT RequestId: <x> Duration: 132539.36 ms Billed Duration: 133072 ms Memory Size: 1536 MB Max Memory Used: 357 MB Init Duration: 532.21 ms XRAY TraceId: <x> SegmentId: fe11dc66edcd229a Sampled: true
- `09:54:17` 2 lines in all
## Dec 30

- `09:54:18` 12:40:40 [port-cargo] provider quota throttle 1/10; retrying in 62s
- `09:54:18` 12:41:43 [port-cargo] provider quota throttle 2/10; retrying in 62s
- `09:54:18` 12:42:45 [port-cargo] provider quota throttle 3/10; retrying in 62s
- `09:54:18` 12:43:47 [port-cargo] provider quota throttle 4/10; retrying in 62s
- `09:54:18` 12:44:50 [port-cargo] provider quota throttle 5/10; retrying in 62s
- `09:54:18` 12:45:52 [port-cargo] provider quota throttle 6/10; retrying in 62s
- `09:54:18` 12:46:56 [port-cargo] provider quota throttle 7/10; retrying in 62s
- `09:54:18` 12:47:59 [port-cargo] provider quota throttle 8/10; retrying in 62s
- `09:54:18` 12:49:02 [port-cargo] provider error HTTP 200 on ['PortWatch_ports_database']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6053 request units)! maximum allowed re
- `09:54:18` 12:49:02 [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/
- `09:54:18` 12:49:02 REPORT RequestId: <x> Duration: 504254.77 ms Billed Duration: 504802 ms Memory Size: 1536 MB Max Memory Used: 184 MB Init Duration: 547.06 ms XRAY TraceId: <x> SegmentId: 3bb3c3c74817acea Sampled: true
- `09:54:18` 12:50:11 [port-cargo] provider quota throttle 1/10; retrying in 62s
- `09:54:18` 12:51:13 [port-cargo] provider quota throttle 2/10; retrying in 62s
- `09:54:18` 12:52:16 [port-cargo] provider quota throttle 3/10; retrying in 62s
- `09:54:18` 12:53:19 [port-cargo] provider quota throttle 4/10; retrying in 62s
- `09:54:18` 12:54:21 [port-cargo] provider quota throttle 5/10; retrying in 62s
- `09:54:18` 12:55:25 [port-cargo] provider quota throttle 6/10; retrying in 62s
- `09:54:18` 12:56:27 [port-cargo] provider quota throttle 7/10; retrying in 62s
- `09:54:18` 12:57:30 [port-cargo] provider quota throttle 8/10; retrying in 62s
- `09:54:18` 12:58:32 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6018 request units)! maximum allowed request un
- `09:54:18` 12:58:32 [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/
- `09:54:18` 12:58:32 REPORT RequestId: <x> Duration: 505496.39 ms Billed Duration: 505497 ms Memory Size: 1536 MB Max Memory Used: 221 MB XRAY TraceId: <x> SegmentId: dd423f5849e68f3a Sampled: true
- `09:54:18` 13:00:23 [port-cargo] provider quota throttle 1/10; retrying in 62s
- `09:54:18` 13:01:26 [port-cargo] provider quota throttle 2/10; retrying in 62s
- `09:54:18` 13:02:28 [port-cargo] provider quota throttle 3/10; retrying in 62s
- `09:54:18` 13:03:31 [port-cargo] provider quota throttle 4/10; retrying in 62s
- `09:54:18` 13:04:34 [port-cargo] provider quota throttle 5/10; retrying in 62s
- `09:54:18` 13:05:37 [port-cargo] provider quota throttle 6/10; retrying in 62s
- `09:54:18` 13:06:39 [port-cargo] provider quota throttle 7/10; retrying in 62s
- `09:54:18` 13:07:42 [port-cargo] provider quota throttle 8/10; retrying in 62s
- `09:54:18` 13:08:44 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6003 request units)! maximum allowed request un
- `09:54:18` 13:08:44 [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/
- `09:54:18` 13:08:44 REPORT RequestId: <x> Duration: 505517.86 ms Billed Duration: 505518 ms Memory Size: 1536 MB Max Memory Used: 251 MB XRAY TraceId: <x> SegmentId: 39440a20920f362e Sampled: true
- `09:54:18` 33 lines in all
