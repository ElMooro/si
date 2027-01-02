# ops 18410 - portfolio snapshot, risk sizer, KA metrics step times, BIS

**Status:** success  
**Duration:** 23.4s  
**Finished:** 2026-12-27T09:46:53+00:00  

## Data

| arch | error_lines | fn | memory | modified | timeout |
|---|---|---|---|---|---|
| x86_64 |  | justhodl-portfolio-snapshot | 512 | 2026-12-25T22:10:36.000+0000 | 180 |
|  | 3 | justhodl-portfolio-snapshot |  |  |  |
| arm64 |  | justhodl-risk-sizer | 256 | 2026-12-25T22:10:42.000+0000 | 60 |
|  | 3 | justhodl-risk-sizer |  |  |  |

## Log
## justhodl-portfolio-snapshot

- `09:46:31` x3 first 12-26 21:40: [ERROR] SnapshotPublicationUnavailable: Snapshot publication response not accepted | Traceback (most recent call last): |   File "/var/task/previous_close_door.py", line 111, in lambda_handler |     return engine.lambda_handler(event, context) |   File "/var/task/lambda_function.py", line 1005, in lambda_handler |     attempt = None if validation_only else begin_snapshot_publication(publication_s3, validate_snapshot_publication, context) |   File "/var/task/portfolio_snapshot_ordering.py", line 256, in begin_snapshot_publication |     acknowledge(current['raw'],current['identity_bytes'],current['revision'],current['token'],context) |   File "/var/task/portfolio_snapshot_ordering.py", line 23
- `09:46:32` run 12-26 16:32 2s
- `09:46:32` run 12-26 21:40 1s
- `09:46:32` run 12-26 21:41 0s
- `09:46:32` run 12-26 21:43 1s
## justhodl-risk-sizer

- `09:46:33` x3 first 12-26 11:00: [ERROR] HTTPError: HTTP Error 401: Unauthorized | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 396, in lambda_handler |     publish_private("risk-sizer", empty) |   File "/var/task/private_artifact.py", line 91, in publish_private |     with urllib.request.urlopen(request, timeout=25) as response: |   File "/var/lang/lib/python3.12/urllib/request.py", line 215, in urlopen |     return opener.open(url, data, timeout) |   File "/var/lang/lib/python3.12/urllib/request.py", line 521, in open |     response = meth(req, response) |   File "/var/lang/lib/python3.12/urllib/request.py", line 630, in http_response |     response = self.parent.error( |   File "/var/l
- `09:46:33` run 12-26 11:00 2s
- `09:46:33` run 12-26 11:01 2s
- `09:46:33` run 12-26 11:03 2s
## KA metrics step times

- `09:46:34` 12-26 13:48 [ka-metrics] refresh 81s, analysis 0s, metrics 84, errors 0
- `09:46:34` 12-26 13:48 REPORT 82s
## BIS bank

- `09:46:53` 12-26 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 61, in lambda_handler |     text = ask() |   File "/var/task/lambda_function.py", 
- `09:46:53` 12-26 21:37 REPORT RequestId: 276b3033-7cec-483b-85e3-53308fd4ce9b	Duration: 419.31 ms	Billed Duration: 909 ms	Memory Size: 512 MB	Max Memory Used: 93 MB	Init Duration: 489.53 ms	 | XRAY TraceId: 1-6b303388-6c5a255c2a1b6516096620c4	
