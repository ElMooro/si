# ops 18427 - Dec 31 checks

**Status:** success  
**Duration:** 7.7s  
**Finished:** 2026-12-31T09:48:43+00:00  

## Log
## runs/errors per day

- `09:48:36` justhodl-port-cargo 12-28 runs 3 err 3 max 251s  12-29 runs 3 err 3 max 252s  12-30 runs 3 err 3 max 505s
- `09:48:36` justhodl-season 12-30 runs 5 err 3 max 79s
- `09:48:37` justhodl-where-to-hide 12-30 runs 1 err 0 max 10s
- `09:48:37` justhodl-bis-xru 12-28 runs 1 err 1 max 0s  12-29 runs 1 err 1 max 0s  12-30 runs 1 err 1 max 0s
## error lines, last 72 h

- `09:48:39` justhodl-port-cargo: 18 matching lines (pages 4)
- `09:48:39`   12-28 12:44 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (12249 request units)! maximum allowed request units (6000) per Minute. Retry after 60 s
- `09:48:39`   12-28 12:44 [ERROR] CaptureError: Whole provider acquisition failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297,
- `09:48:39`   12-28 12:50 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (7145 request units)! maximum allowed request units (6000) per Minute. Retry after 60 se
- `09:48:39`   12-28 12:50 [ERROR] CaptureError: Whole provider acquisition failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297,
- `09:48:39`   12-28 12:56 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (9791 request units)! maximum allowed request units (6000) per Minute. Retry after 60 se
- `09:48:39`   12-28 12:56 [ERROR] CaptureError: Whole provider acquisition failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297,
- `09:48:39`   12-29 12:44 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (37610 request units)! maximum allowed request units (6000) per Minute. Retry after 60 s
- `09:48:39`   12-29 12:44 [ERROR] CaptureError: Whole provider acquisition failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297,
- `09:48:39`   12-29 12:49 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (35037 request units)! maximum allowed request units (6000) per Minute. Retry after 60 s
- `09:48:39`   12-29 12:49 [ERROR] CaptureError: Whole provider acquisition failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297,
- `09:48:39`   12-29 12:56 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (9822 request units)! maximum allowed request units (6000) per Minute. Retry after 60 se
- `09:48:39`   12-29 12:56 [ERROR] CaptureError: Whole provider acquisition failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297,
- `09:48:39`   12-30 12:49 [port-cargo] provider error HTTP 200 on ['PortWatch_ports_database']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6053 request units)! maximum allowed request units (6000) per Minute. Retry aft
- `09:48:39`   12-30 12:49 [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297, in r
- `09:48:39`   12-30 12:58 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6018 request units)! maximum allowed request units (6000) per Minute. Retry after 60 se
- `09:48:39`   12-30 12:58 [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297, in r
- `09:48:39`   12-30 13:08 [port-cargo] provider error HTTP 200 on ['Daily_Ports_Data']: {'code': 429, 'message': 'Unable to perform query. Too many requests.', 'details': ['API calls quota exceeded (6003 request units)! maximum allowed request units (6000) per Minute. Retry after 60 se
- `09:48:39`   12-30 13:08 [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 539, in lambda_handler return cargo_store.run(sys.modules[__name__], event, context) File "/var/task/cargo_store.py", line 297, in r
- `09:48:40` justhodl-season: 5 matching lines (pages 2)
- `09:48:40`   12-30 18:23 [ERROR] TypeError: 'int' object is not iterable Traceback (most recent call last): File "/var/task/lambda_function.py", line 290, in lambda_handler return run(event if isinstance(event, dict) else {}, context) File "/var/task/lambda_function.py", line 193, in 
- `09:48:40`   12-30 18:24 [ERROR] TypeError: 'int' object is not iterable Traceback (most recent call last): File "/var/task/lambda_function.py", line 290, in lambda_handler return run(event if isinstance(event, dict) else {}, context) File "/var/task/lambda_function.py", line 193, in 
- `09:48:40`   12-30 18:26 [ERROR] TypeError: 'int' object is not iterable Traceback (most recent call last): File "/var/task/lambda_function.py", line 290, in lambda_handler return run(event if isinstance(event, dict) else {}, context) File "/var/task/lambda_function.py", line 193, in 
- `09:48:40`   12-30 18:45 histories: 0 names wait for the next run; 0 questions, no refusals, 4 s
- `09:48:40`   12-30 23:10 histories: 0 names wait for the next run; 0 questions, no refusals, 4 s
- `09:48:41` justhodl-where-to-hide: 0 matching lines (pages 2)
- `09:48:42` justhodl-bis-xru: 3 matching lines (pages 4)
- `09:48:42`   12-28 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable Traceback (most recent call last): File "/var/task/lambda_function.py", line 61, in lambda_handler text = ask() File "/var/task/lambda_function.py", line 44, in ask with urllib.request.urlopen(req, timeout
- `09:48:42`   12-29 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable Traceback (most recent call last): File "/var/task/lambda_function.py", line 61, in lambda_handler text = ask() File "/var/task/lambda_function.py", line 44, in ask with urllib.request.urlopen(req, timeout
- `09:48:42`   12-30 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable Traceback (most recent call last): File "/var/task/lambda_function.py", line 61, in lambda_handler text = ask() File "/var/task/lambda_function.py", line 44, in ask with urllib.request.urlopen(req, timeout
## outputs

- `09:48:43` data/port-cargo.json 12-26 12:42 15117000 bytes
- `09:48:43` data/season.json 12-30 23:11 58619 bytes
- `09:48:43` data/season/live.json 12-30 23:11 829 bytes
- `09:48:43` data/where-to-hide.json 12-30 19:14 66806 bytes
- `09:48:43` data/where-to-hide/all.json 12-30 19:14 384021 bytes
- `09:48:43` data/where-to-hide/history.json 12-30 19:14 258 bytes
- `09:48:43` data/warm/bis/xru/latest-summary.json 12-22 21:37 460 bytes
