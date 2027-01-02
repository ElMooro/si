# ops 18435 - Jan 2 checks

**Status:** success  
**Duration:** 47.2s  
**Finished:** 2027-01-02T09:47:34+00:00  

## Log
## justhodl-port-cargo

- `09:46:47` 01-01 runs 1 err 0 max 64s  12-30 runs 3 err 3 max 505s  12-31 runs 1 err 0 max 65s
- `09:46:49` 0 matching lines
## justhodl-fedwatch-rate-probability

- `09:46:49` 01-01 runs 1 err 0 max 9s  12-30 runs 2 err 1 max 6s  12-31 runs 2 err 1 max 6s
- `09:46:51` 2 matching lines
- `09:46:51`   12-30 23:00 [ERROR] RuntimeError: Native fedwatch publication failed; inspect reviewed request evidence Traceback (most recent call last): File "/var/task/lambda_function.py", line 27, in lambda_handler result=run(client,bucket,event.get('request_id',execution_id),execution_id) File "/var/ta
- `09:46:51`   12-31 23:00 [ERROR] RuntimeError: Native fedwatch publication failed; inspect reviewed request evidence Traceback (most recent call last): File "/var/task/lambda_function.py", line 27, in lambda_handler result=run(client,bucket,event.get('request_id',execution_id),execution_id) File "/var/ta
## justhodl-boom-signs

- `09:46:51` 01-02 runs 6 err 3 max 509s
- `09:46:52` 0 matching lines
## justhodl-index-breadth

- `09:46:52` 01-01 runs 3 err 3 max 0s  01-02 runs 3 err 3 max 0s  12-30 runs 1 err 0 max 81s  12-31 runs 1 err 0 max 82s
- `09:46:54` 6 matching lines
- `09:46:54`   01-01 04:25 [ERROR] RuntimeError: no S&P 500 member list: ['sp500: FMP HTTP 429 on sp500-constituent', 'ndx: FMP HTTP 429 on nasdaq-constituent', 'dow: FMP HTTP 429 on dowjones-constituent', 'sp100 (OEF): FMP HTTP 429 on etf/holdings', 'sp400 (IJH): FMP HTTP 429 on etf/holdings', 'sp600 (IJR
- `09:46:54`   01-01 04:26 [ERROR] RuntimeError: no S&P 500 member list: ['sp500: FMP HTTP 429 on sp500-constituent', 'ndx: FMP HTTP 429 on nasdaq-constituent', 'dow: FMP HTTP 429 on dowjones-constituent', 'sp100 (OEF): FMP HTTP 429 on etf/holdings', 'sp400 (IJH): FMP HTTP 429 on etf/holdings', 'sp600 (IJR
- `09:46:54`   01-01 04:28 [ERROR] RuntimeError: no S&P 500 member list: ['sp500: FMP HTTP 429 on sp500-constituent', 'ndx: FMP HTTP 429 on nasdaq-constituent', 'dow: FMP HTTP 429 on dowjones-constituent', 'sp100 (OEF): FMP HTTP 429 on etf/holdings', 'sp400 (IJH): FMP HTTP 429 on etf/holdings', 'sp600 (IJR
- `09:46:54`   01-02 04:25 [ERROR] RuntimeError: no S&P 500 member list: ['sp500: FMP HTTP 429 on sp500-constituent', 'ndx: FMP HTTP 429 on nasdaq-constituent', 'dow: FMP HTTP 429 on dowjones-constituent', 'sp100 (OEF): FMP HTTP 429 on etf/holdings', 'sp400 (IJH): FMP HTTP 429 on etf/holdings', 'sp600 (IJR
- `09:46:54`   01-02 04:26 [ERROR] RuntimeError: no S&P 500 member list: ['sp500: FMP HTTP 429 on sp500-constituent', 'ndx: FMP HTTP 429 on nasdaq-constituent', 'dow: FMP HTTP 429 on dowjones-constituent', 'sp100 (OEF): FMP HTTP 429 on etf/holdings', 'sp400 (IJH): FMP HTTP 429 on etf/holdings', 'sp600 (IJR
- `09:46:54`   01-02 04:27 [ERROR] RuntimeError: no S&P 500 member list: ['sp500: FMP HTTP 429 on sp500-constituent', 'ndx: FMP HTTP 429 on nasdaq-constituent', 'dow: FMP HTTP 429 on dowjones-constituent', 'sp100 (OEF): FMP HTTP 429 on etf/holdings', 'sp400 (IJH): FMP HTTP 429 on etf/holdings', 'sp600 (IJR
## justhodl-company-book

- `09:46:54` 01-01 runs 3 err 3 max 9s  01-02 runs 3 err 3 max 9s  12-30 runs 17 err 0 max 21s  12-31 runs 1 err 0 max 11s
- `09:46:55` 8 matching lines
- `09:46:55`   12-31 03:55 refreshed 0 of 0 due (0 failed)
- `09:46:55`   12-31 03:55 wrote 27344 bytes, 503 company files in 11.6 s
- `09:46:55`   01-01 03:55 [ERROR] HTTPError: HTTP Error 429: Too Many Requests Traceback (most recent call last): File "/var/task/lambda_function.py", line 210, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 134, in run cons = fmp("sp500-constituent", key) File "/va
- `09:46:55`   01-01 03:56 [ERROR] HTTPError: HTTP Error 429: Too Many Requests Traceback (most recent call last): File "/var/task/lambda_function.py", line 210, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 134, in run cons = fmp("sp500-constituent", key) File "/va
- `09:46:55`   01-01 03:58 [ERROR] HTTPError: HTTP Error 429: Too Many Requests Traceback (most recent call last): File "/var/task/lambda_function.py", line 210, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 134, in run cons = fmp("sp500-constituent", key) File "/va
- `09:46:55`   01-02 03:55 [ERROR] HTTPError: HTTP Error 429: Too Many Requests Traceback (most recent call last): File "/var/task/lambda_function.py", line 211, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 135, in run cons = fmp("sp500-constituent", key) File "/va
- `09:46:55`   01-02 03:56 [ERROR] HTTPError: HTTP Error 429: Too Many Requests Traceback (most recent call last): File "/var/task/lambda_function.py", line 211, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 135, in run cons = fmp("sp500-constituent", key) File "/va
- `09:46:55`   01-02 03:58 [ERROR] HTTPError: HTTP Error 429: Too Many Requests Traceback (most recent call last): File "/var/task/lambda_function.py", line 211, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 135, in run cons = fmp("sp500-constituent", key) File "/va
## justhodl-edgar-full-index

- `09:46:56` 01-01 runs 3 err 3 max 2s  01-02 runs 3 err 3 max 0s  12-30 runs 1 err 0 max 6s  12-31 runs 1 err 0 max 5s
- `09:46:57` 6 matching lines
- `09:46:57`   01-01 05:35 [ERROR] HTTPError: HTTP Error 403: Forbidden Traceback (most recent call last): File "/var/task/lambda_function.py", line 34, in lambda_handler with urllib.request.urlopen(req, timeout=60) as r: File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen return opener
- `09:46:57`   01-01 05:36 [ERROR] HTTPError: HTTP Error 403: Forbidden Traceback (most recent call last): File "/var/task/lambda_function.py", line 34, in lambda_handler with urllib.request.urlopen(req, timeout=60) as r: File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen return opener
- `09:46:57`   01-01 05:38 [ERROR] HTTPError: HTTP Error 403: Forbidden Traceback (most recent call last): File "/var/task/lambda_function.py", line 34, in lambda_handler with urllib.request.urlopen(req, timeout=60) as r: File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen return opener
- `09:46:57`   01-02 05:35 [ERROR] HTTPError: HTTP Error 403: Forbidden Traceback (most recent call last): File "/var/task/lambda_function.py", line 34, in lambda_handler with urllib.request.urlopen(req, timeout=60) as r: File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen return opener
- `09:46:57`   01-02 05:36 [ERROR] HTTPError: HTTP Error 403: Forbidden Traceback (most recent call last): File "/var/task/lambda_function.py", line 34, in lambda_handler with urllib.request.urlopen(req, timeout=60) as r: File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen return opener
- `09:46:57`   01-02 05:38 [ERROR] HTTPError: HTTP Error 403: Forbidden Traceback (most recent call last): File "/var/task/lambda_function.py", line 34, in lambda_handler with urllib.request.urlopen(req, timeout=60) as r: File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen return opener
## justhodl-symdir

- `09:46:58` 01-01 runs 22120 err 0 max 855s  01-02 runs 9387 err 0 max 249s  12-30 runs 37388 err 0 max 855s  12-31 runs 21562 err 0 max 855s
- `09:47:26` 1481 matching lines
- `09:47:26`   01-01 02:23 END RequestId: <x>
- `09:47:26`   01-01 02:23 START RequestId: <x> Version: $LATEST
- `09:47:26`   01-01 02:23 END RequestId: <x>
- `09:47:26`   01-01 02:23 START RequestId: <x> Version: $LATEST
- `09:47:26`   01-01 02:23 END RequestId: <x>
- `09:47:26`   01-01 02:23 START RequestId: <x> Version: $LATEST
- `09:47:26`   01-01 02:23 END RequestId: <x>
- `09:47:26`   01-01 02:23 [asked] /warehouse-ohlc ms=403 ids=1 by=no name
## justhodl-finra-short

- `09:47:26` 01-01 runs 3 err 3 max 0s  01-02 runs 3 err 3 max 1s  12-30 runs 1 err 0 max 154s  12-31 runs 1 err 0 max 157s
- `09:47:27` 6 matching lines
- `09:47:27`   01-01 01:00 [ERROR] ValueError: Requested year absent from source options Traceback (most recent call last): File "/var/task/lambda_function.py", line 47, in lambda_handler result=producer.run(client,BUCKET,event.get('request_id') or event.get('id') or 'scheduled-short-volume:'+datetime.now(
- `09:47:27`   01-01 01:01 [ERROR] ValueError: Request already attempted; inspect retained status instead of recollecting Traceback (most recent call last): File "/var/task/lambda_function.py", line 47, in lambda_handler result=producer.run(client,BUCKET,event.get('request_id') or event.get('id') or 'sched
- `09:47:27`   01-01 01:03 [ERROR] ValueError: Request already attempted; inspect retained status instead of recollecting Traceback (most recent call last): File "/var/task/lambda_function.py", line 47, in lambda_handler result=producer.run(client,BUCKET,event.get('request_id') or event.get('id') or 'sched
- `09:47:27`   01-02 01:00 [ERROR] ValueError: Requested year absent from source options Traceback (most recent call last): File "/var/task/lambda_function.py", line 47, in lambda_handler result=producer.run(client,BUCKET,event.get('request_id') or event.get('id') or 'scheduled-short-volume:'+datetime.now(
- `09:47:27`   01-02 01:01 [ERROR] ValueError: Request already attempted; inspect retained status instead of recollecting Traceback (most recent call last): File "/var/task/lambda_function.py", line 47, in lambda_handler result=producer.run(client,BUCKET,event.get('request_id') or event.get('id') or 'sched
- `09:47:27`   01-02 01:03 [ERROR] ValueError: Request already attempted; inspect retained status instead of recollecting Traceback (most recent call last): File "/var/task/lambda_function.py", line 47, in lambda_handler result=producer.run(client,BUCKET,event.get('request_id') or event.get('id') or 'sched
## justhodl-bis-xru

- `09:47:28` 01-01 runs 1 err 1 max 0s  12-30 runs 1 err 1 max 0s  12-31 runs 1 err 1 max 0s
- `09:47:29` 2 matching lines
- `09:47:29`   12-31 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable Traceback (most recent call last): File "/var/task/lambda_function.py", line 61, in lambda_handler text = ask() File "/var/task/lambda_function.py", line 44, in ask with urllib.request.urlopen(req, timeout=timeout) as resp: F
- `09:47:29`   01-01 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable Traceback (most recent call last): File "/var/task/lambda_function.py", line 61, in lambda_handler text = ask() File "/var/task/lambda_function.py", line 44, in ask with urllib.request.urlopen(req, timeout=timeout) as resp: F
## justhodl-cb-tone

- `09:47:29` 01-01 runs 1 err 0 max 11s  01-02 runs 1 err 0 max 18s  12-30 runs 2 err 1 max 199s  12-31 runs 1 err 0 max 16s
- `09:47:32` 3 matching lines
- `09:47:32`   12-30 21:54 [ERROR] ValueError: Out of range float values are not JSON compliant: nan Traceback (most recent call last): File "/var/task/lambda_function.py", line 175, in lambda_handler return run(event, context) File "/var/task/lambda_function.py", line 166, in run size = put_json(client, D
- `09:47:32`   01-01 07:20 year 2027: HTTP Error 404: Not Found
- `09:47:32`   01-02 07:20 year 2027: HTTP Error 404: Not Found
## justhodl-world-inflation

- `09:47:32` 01-01 runs 1 err 0 max 28s  01-02 runs 1 err 0 max 41s  12-31 runs 3 err 1 max 44s
- `09:47:33` 2 matching lines
- `09:47:33`   12-31 03:37 START RequestId: <x> Version: $LATEST
- `09:47:33`   12-31 03:37 END RequestId: <x>
## outputs

- `09:47:34` data/port-cargo.json 01-01 14:21 15113249 bytes
- `09:47:34` data/fedwatch.json 01-01 23:00 95404 bytes
- `09:47:34` data/boom-signs.json 01-02 04:40 247574 bytes
- `09:47:34` data/index-breadth.json missing (ClientError)
- `09:47:34` data/cb-tone.json 12-30 22:02 31825 bytes
- `09:47:34` data/world-inflation.json 12-31 03:37 146280 bytes
- `09:47:34` data/company-book.json 12-31 03:55 27344 bytes
- `09:47:34` data/finra-short.json 12-31 01:03 536254 bytes
