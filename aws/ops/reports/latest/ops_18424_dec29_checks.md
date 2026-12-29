# ops 18424 - port cargo, calibrator schedule guard, freshness engines

**Status:** success  
**Duration:** 5.7s  
**Finished:** 2026-12-29T09:49:22+00:00  

## Log
## port cargo since Dec 28 12:00 UTC

- `09:49:16` 12-28 12:40 [port-cargo] provider quota throttle 1/4; retrying in 62s
- `09:49:16` 12-28 12:41 [port-cargo] provider quota throttle 2/4; retrying in 62s
- `09:49:16` 12-28 12:42 [port-cargo] provider quota throttle 3/4; retrying in 62s
- `09:49:16` 12-28 12:43 [port-cargo] provider quota throttle 4/4; retrying in 62s
- `09:49:16` 12-28 12:44 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (12249 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec
- `09:49:16` 12-28 12:44 [ERROR] CaptureError: Whole provider acquisition failed | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 539, in lambda_handler |     return cargo_store.run(sys.modules[__name__], event, context) |   File "/var/task/cargo_store.py", line 297, in run |     result = c
- `09:49:16` 12-28 12:44 REPORT 252s
- `09:49:16` 12-28 12:45 [port-cargo] provider quota throttle 1/4; retrying in 62s
- `09:49:16` 12-28 12:47 [port-cargo] provider quota throttle 2/4; retrying in 62s
- `09:49:16` 12-28 12:48 [port-cargo] provider quota throttle 3/4; retrying in 62s
- `09:49:16` 12-28 12:49 [port-cargo] provider quota throttle 4/4; retrying in 62s
- `09:49:16` 12-28 12:50 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (7145 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec.
- `09:49:16` 12-28 12:50 [ERROR] CaptureError: Whole provider acquisition failed | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 539, in lambda_handler |     return cargo_store.run(sys.modules[__name__], event, context) |   File "/var/task/cargo_store.py", line 297, in run |     result = c
- `09:49:16` 12-28 12:50 REPORT 252s
- `09:49:16` 12-28 12:52 [port-cargo] provider quota throttle 1/4; retrying in 62s
- `09:49:16` 12-28 12:53 [port-cargo] provider quota throttle 2/4; retrying in 62s
- `09:49:16` 12-28 12:54 [port-cargo] provider quota throttle 3/4; retrying in 62s
- `09:49:16` 12-28 12:55 [port-cargo] provider quota throttle 4/4; retrying in 62s
- `09:49:16` 12-28 12:56 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (9791 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec.
- `09:49:16` 12-28 12:56 [ERROR] CaptureError: Whole provider acquisition failed | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 539, in lambda_handler |     return cargo_store.run(sys.modules[__name__], event, context) |   File "/var/task/cargo_store.py", line 297, in run |     result = c
- `09:49:16` 12-28 12:56 REPORT 252s
## calibrator schedule guard

- `09:49:17` ✅ guard passes: {'phase': 'existing_schedule_guard', 'status': 'VERIFIED', 'function': 'justhodl-opportunity-calibrator', 'bindings_checked': ['classic_existing_binding'], 'schedule_writes': 0, 'native_invocations': 
## freshness notice engines, errors since Dec 26

- `09:49:18` justhodl-ici-flows errors=0 runs=0 last_run=-
- `09:49:18` justhodl-repo errors=0 runs=1 last_run=12-26 06:15
- `09:49:19` justhodl-data-library errors=0 runs=1 last_run=12-26 06:31
- `09:49:20` justhodl-katlin errors=0 runs=1 last_run=12-26 04:11
- `09:49:21` justhodl-usgov-direct errors=0 runs=1 last_run=12-26 14:01
- `09:49:22` justhodl-theme-classifier errors=0 runs=1 last_run=12-26 15:01
