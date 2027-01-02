# ops 9991 - Dec 23 failed runs

**Status:** success  
**Duration:** 16.1s  
**Finished:** 2026-12-23T09:46:49+00:00  

## Log
## justhodl-cycle-clock

- `09:46:33` timeout 300 s, memory 512, modified 2026-12-13T19:02:22.000+0000, update Successful
- `09:46:33` Invocations: 12-20=1, 12-21=2, 12-22=2
- `09:46:34` Errors: 12-20=0, 12-21=1, 12-22=1
- `09:46:34` Duration: 12-20=48264, 12-21=7960, 12-22=7994
- `09:46:36` 7 lines
- `09:46:36` 12-20 23:31:19 REPORT RequestId: 90e51b80-f77f-4b4f-b988-6421b60527ad	Duration: 48264.70 ms	Billed Duration: 48724 ms	Memory Size: 512 MB	Max Memory Used: 394 MB	Init Duration: 458.88 ms	
XRAY TraceId: 1-6b286516-6865db35008db920799003bd	SegmentId: ff511890e5ab8f59	Sampled: true
- `09:46:36` 12-21 23:30:38 [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 29, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/cycle_research_store.py", line 203, in run
    raise RuntimeError('Native cycle publication failed; inspect reviewed request evidence') from None
- `09:46:36` 12-21 23:30:39 REPORT RequestId: 7ff52f63-0a06-4828-a60a-8da490aada73	Duration: 7960.24 ms	Billed Duration: 8330 ms	Memory Size: 512 MB	Max Memory Used: 153 MB	Init Duration: 368.96 ms	
XRAY TraceId: 1-6b29b696-6581dc1b5c7e3dc0574add76	SegmentId: 822a8c555a480b25	Sampled: true
- `09:46:36` 12-21 23:31:36 REPORT RequestId: 7ff52f63-0a06-4828-a60a-8da490aada73	Duration: 226.52 ms	Billed Duration: 227 ms	Memory Size: 512 MB	Max Memory Used: 153 MB	
XRAY TraceId: 1-6b29b696-6581dc1b5c7e3dc0574add76	SegmentId: d90ab76292d39d2a	Sampled: true
- `09:46:36` 12-22 23:30:38 [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 29, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/cycle_research_store.py", line 203, in run
    raise RuntimeError('Native cycle publication failed; inspect reviewed request evidence') from None
- `09:46:36` 12-22 23:30:38 REPORT RequestId: 1a81dc12-96cc-424b-84ae-908764151e61	Duration: 7994.11 ms	Billed Duration: 8419 ms	Memory Size: 512 MB	Max Memory Used: 154 MB	Init Duration: 424.83 ms	
XRAY TraceId: 1-6b2b0816-639b03c816bc7e3a0d5634b7	SegmentId: 5a794b4612fabfe6	Sampled: true
- `09:46:36` 12-22 23:31:43 REPORT RequestId: 1a81dc12-96cc-424b-84ae-908764151e61	Duration: 282.99 ms	Billed Duration: 283 ms	Memory Size: 512 MB	Max Memory Used: 154 MB	
XRAY TraceId: 1-6b2b0816-639b03c816bc7e3a0d5634b7	SegmentId: 87d2602fb78247d4	Sampled: true
## justhodl-top-signals

- `09:46:37` timeout 300 s, memory 512, modified 2026-12-22T04:36:06.000+0000, update Successful
- `09:46:37` Invocations: 12-20=3, 12-21=4, 12-22=1
- `09:46:37` Errors: 12-20=2, 12-21=0, 12-22=0
- `09:46:37` Duration: 12-20=300000, 12-21=122827, 12-22=126405
- `09:46:39` 8 lines
- `09:46:39` 12-21 03:15:43 REPORT RequestId: d66b2898-88ef-401d-b26a-85f99088eded	Duration: 300000.00 ms	Billed Duration: 300517 ms	Memory Size: 512 MB	Max Memory Used: 166 MB	Init Duration: 516.43 ms	Status: timeout
XRAY TraceId: 1-6b2898b3-1f1c6b6d19c21cd32839cbba	SegmentId: e74db43974f9565c	Sampled: true
- `09:46:39` 12-21 03:21:46 REPORT RequestId: d66b2898-88ef-401d-b26a-85f99088eded	Duration: 300000.00 ms	Billed Duration: 300000 ms	Memory Size: 512 MB	Max Memory Used: 165 MB	Status: timeout
XRAY TraceId: 1-6b2898b3-1f1c6b6d19c21cd32839cbba	SegmentId: d342d13d48ce33d6	Sampled: true
- `09:46:39` 12-21 03:28:24 REPORT RequestId: d66b2898-88ef-401d-b26a-85f99088eded	Duration: 280372.63 ms	Billed Duration: 280373 ms	Memory Size: 512 MB	Max Memory Used: 166 MB	
XRAY TraceId: 1-6b2898b3-1f1c6b6d19c21cd32839cbba	SegmentId: f47d613692ddb31a	Sampled: true
- `09:46:39` 12-22 02:25:22 REPORT RequestId: c9543893-1ccf-43b2-bcb9-a165abc7d14e	Duration: 121515.16 ms	Billed Duration: 122023 ms	Memory Size: 512 MB	Max Memory Used: 179 MB	Init Duration: 506.85 ms	
XRAY TraceId: 1-6b29df17-503fa966596b012b0c82b288	SegmentId: bb2f21e603bb1057	Sampled: true
- `09:46:39` 12-22 03:12:46 REPORT RequestId: d66b29ea-08ef-401d-b26a-85f99088eded	Duration: 122827.86 ms	Billed Duration: 123419 ms	Memory Size: 512 MB	Max Memory Used: 184 MB	Init Duration: 590.45 ms	
XRAY TraceId: 1-6b29ea33-1087f8c031238cff057bca7f	SegmentId: 3191b4396dfcb48a	Sampled: true
- `09:46:39` 12-22 03:54:08 REPORT RequestId: c7c0017f-3108-42c8-8537-e427f78bc683	Duration: 110556.48 ms	Billed Duration: 111081 ms	Memory Size: 512 MB	Max Memory Used: 184 MB	Init Duration: 524.46 ms	
XRAY TraceId: 1-6b29f3f1-1cf85a3348d3e4a844d480bb	SegmentId: f650c83ceabb1b1f	Sampled: true
- `09:46:39` 12-22 04:37:55 REPORT RequestId: 2e30726f-49ce-479b-8ba4-0e6e7db5ab63	Duration: 105754.00 ms	Billed Duration: 106186 ms	Memory Size: 512 MB	Max Memory Used: 186 MB	Init Duration: 431.95 ms	
XRAY TraceId: 1-6b29fe39-36b270d7526ba54b2d271bbd	SegmentId: 57067ac58004ecbf	Sampled: true
- `09:46:39` 12-23 03:12:50 REPORT RequestId: d66b2b3b-88ef-401d-b26a-85f99088eded	Duration: 126405.22 ms	Billed Duration: 126917 ms	Memory Size: 512 MB	Max Memory Used: 187 MB	Init Duration: 510.99 ms	
XRAY TraceId: 1-6b2b3bb3-6adba0472c4821fa2f52815c	SegmentId: 30d434e1a206a61d	Sampled: true
## justhodl-engine-leaderboard

- `09:46:39` timeout 600 s, memory 1536, modified 2026-12-22T03:20:24.000+0000, update Successful
- `09:46:39` Invocations: 12-20=1, 12-21=6, 12-22=1
- `09:46:39` Errors: 12-20=0, 12-21=3, 12-22=0
- `09:46:40` Duration: 12-20=102391, 12-21=100459, 12-22=77473
- `09:46:41` 11 lines
- `09:46:41` 12-20 23:42:13 REPORT RequestId: 271c5146-64ee-4600-b492-e3a5a988b794	Duration: 102391.27 ms	Billed Duration: 102982 ms	Memory Size: 512 MB	Max Memory Used: 455 MB	Init Duration: 589.85 ms	
XRAY TraceId: 1-6b28676e-6331fd8a3606ffa7075fd56b	SegmentId: 45202e7beb57071a	Sampled: true
- `09:46:41` 12-21 23:42:11 REPORT RequestId: 9011f128-d868-4c51-853f-c4f4eaab391b	Duration: 100459.08 ms	Billed Duration: 100994 ms	Memory Size: 512 MB	Max Memory Used: 467 MB	Init Duration: 534.40 ms	
XRAY TraceId: 1-6b29b8ee-2f7a496d75e6e56b0b7ab06c	SegmentId: da060ab99e27a6b1	Sampled: true
- `09:46:41` 12-22 03:20:32 [ERROR] NoSuchKey: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 85, in lambda_handler
    tbl = __import__("graded_signals").wrap(ddb.Table("justhodl-signals"))
  File "/var/task/graded_signals.py", line 163, in wrap
    return _Table(table, load(s3)) if getattr(table, "name", None) in _NEED else table
  File "/var/task/graded_signals.py", line 64, in load
    r
- `09:46:41` 12-22 03:20:32 REPORT RequestId: 4110e99a-01bc-4165-8f68-8159b6c377de	Duration: 77.42 ms	Billed Duration: 517 ms	Memory Size: 1536 MB	Max Memory Used: 97 MB	Init Duration: 438.80 ms	
XRAY TraceId: 1-6b29ec7f-786105e972b337dc73c60658	SegmentId: 86db18b2dee2f734	Sampled: true
- `09:46:41` 12-22 03:21:31 [ERROR] NoSuchKey: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 85, in lambda_handler
    tbl = __import__("graded_signals").wrap(ddb.Table("justhodl-signals"))
  File "/var/task/graded_signals.py", line 163, in wrap
    return _Table(table, load(s3)) if getattr(table, "name", None) in _NEED else table
  File "/var/task/graded_signals.py", line 64, in load
    r
- `09:46:41` 12-22 03:21:31 REPORT RequestId: 4110e99a-01bc-4165-8f68-8159b6c377de	Duration: 59.24 ms	Billed Duration: 60 ms	Memory Size: 1536 MB	Max Memory Used: 97 MB	
XRAY TraceId: 1-6b29ec7f-786105e972b337dc73c60658	SegmentId: 63ed86b6716f18be	Sampled: true
- `09:46:41` 12-22 03:23:17 [ERROR] NoSuchKey: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 85, in lambda_handler
    tbl = __import__("graded_signals").wrap(ddb.Table("justhodl-signals"))
  File "/var/task/graded_signals.py", line 163, in wrap
    return _Table(table, load(s3)) if getattr(table, "name", None) in _NEED else table
  File "/var/task/graded_signals.py", line 64, in load
    r
- `09:46:41` 12-22 03:23:17 REPORT RequestId: 4110e99a-01bc-4165-8f68-8159b6c377de	Duration: 65.86 ms	Billed Duration: 66 ms	Memory Size: 1536 MB	Max Memory Used: 98 MB	
XRAY TraceId: 1-6b29ec7f-786105e972b337dc73c60658	SegmentId: 523353ea9bf20de2	Sampled: true
- `09:46:41` 12-22 03:47:53 REPORT RequestId: ace76eb3-b3fc-4509-8417-eb075cd16ad0	Duration: 76744.29 ms	Billed Duration: 77300 ms	Memory Size: 1536 MB	Max Memory Used: 824 MB	Init Duration: 555.29 ms	
XRAY TraceId: 1-6b29f29b-0eabd3187c442a6652160145	SegmentId: c32a41621fab7049	Sampled: true
- `09:46:41` 12-22 04:34:24 REPORT RequestId: 27507ce8-6209-4838-ac9a-049bb4173ebe	Duration: 75888.80 ms	Billed Duration: 76438 ms	Memory Size: 1536 MB	Max Memory Used: 827 MB	Init Duration: 549.12 ms	
XRAY TraceId: 1-6b29fd83-56643398309857261b681348	SegmentId: 14ca92f008157926	Sampled: true
- `09:46:41` 12-22 23:41:48 REPORT RequestId: 0a3cd47c-7e0f-4cf9-a0db-6e69fb8fd4db	Duration: 77473.27 ms	Billed Duration: 78006 ms	Memory Size: 1536 MB	Max Memory Used: 825 MB	Init Duration: 532.27 ms	
XRAY TraceId: 1-6b2b0a6e-510963ad31322c81248a6a1c	SegmentId: ca62b959593921c5	Sampled: true
## justhodl-pick-models

- `09:46:42` timeout 600 s, memory 3008, modified 2026-12-23T04:26:57.000+0000, update Successful
- `09:46:42` Invocations: 12-20=1, 12-21=4, 12-22=2
- `09:46:42` Errors: 12-20=0, 12-21=1, 12-22=0
- `09:46:42` Duration: 12-20=81458, 12-21=125151, 12-22=99246
- `09:46:45` 17 lines
- `09:46:45` 12-21 01:27:03 wrote {'doc': 14813, 'record': 60288, 'stocks': 48333}, 499 symbol files in 81.3 s
- `09:46:45` 12-21 01:27:03 REPORT RequestId: 9a6b287f-ec5f-4cf3-9827-e451d821d6cf	Duration: 81458.33 ms	Billed Duration: 81618 ms	Memory Size: 3008 MB	Max Memory Used: 757 MB	Init Duration: 159.50 ms	
XRAY TraceId: 1-6b288016-6b8eb12c15bc30451cb771b5	SegmentId: fc29e04392e9db40	Sampled: true
- `09:46:45` 12-21 22:35:27 wrote {'monthly': 37092, 'doc': 14885, 'record': 60297, 'stocks': 48392}, 497 symbol files in 81.5 s
- `09:46:45` 12-21 22:35:27 REPORT RequestId: d106b0eb-b60d-4910-b4bd-12440c36a673	Duration: 81711.52 ms	Billed Duration: 81891 ms	Memory Size: 3008 MB	Max Memory Used: 759 MB	Init Duration: 179.47 ms	
XRAY TraceId: 1-6b29a95d-4388f667144f890702b78090	SegmentId: 549630c53ef57d52	Sampled: true
- `09:46:45` 12-22 01:10:46 [ERROR] RuntimeError: missing key: FMP False, FRED False
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 261, in lambda_handler
    return run(event, context)
  File "/var/task/lambda_function.py", line 230, in run
    raise RuntimeError("missing key: FMP %s, FRED %s" % (bool(fmp), bool(fkey)))
- `09:46:45` 12-22 01:10:46 REPORT RequestId: fbbf65ff-3a92-4447-885b-f4bc7f4605cc	Duration: 297.77 ms	Billed Duration: 438 ms	Memory Size: 3008 MB	Max Memory Used: 92 MB	Init Duration: 140.17 ms	
XRAY TraceId: 1-6b29ce16-1d7912d22f8758de40149ed7	SegmentId: 6c5ccd0b18248a33	Sampled: true
- `09:46:45` 12-22 01:27:21 wrote {'monthly': 37066, 'doc': 22738, 'record': 91869, 'stocks': 68775}, 497 symbol files in 98.8 s
- `09:46:45` 12-22 01:27:21 REPORT RequestId: 9a6b29d1-6c5f-4cf3-9827-e451d821d6cf	Duration: 99000.87 ms	Billed Duration: 99164 ms	Memory Size: 3008 MB	Max Memory Used: 799 MB	Init Duration: 163.00 ms	
XRAY TraceId: 1-6b29d196-28e28b5260929d7845a5c848	SegmentId: b1f43ea27969bdf2	Sampled: true
- `09:46:45` 12-22 02:23:42 FRED TB3MS: HTTPError
- `09:46:45` 12-22 02:23:52 FRED GS10: HTTPError
- `09:46:45` 12-22 02:24:01 FRED DEXTAUS: HTTPError
- `09:46:45` 12-22 02:25:25 wrote {'monthly': 37044, 'doc': 22923, 'record': 90610, 'stocks': 68775}, 497 symbol files in 125.0 s
- `09:46:45` 12-22 02:25:25 REPORT RequestId: 926ded2a-9608-405b-98b2-502cddbc1971	Duration: 125151.12 ms	Billed Duration: 125318 ms	Memory Size: 3008 MB	Max Memory Used: 802 MB	Init Duration: 166.81 ms	
XRAY TraceId: 1-6b29df17-639ab9f26f88eb6e0578fd34	SegmentId: f9a68f013cadf2f7	Sampled: true
- `09:46:45` 12-23 01:27:21 wrote {'monthly': 37045, 'doc': 22880, 'record': 91637, 'stocks': 68677}, 497 symbol files in 99.1 s
- `09:46:45` 12-23 01:27:21 REPORT RequestId: 9a6b2b22-ec5f-4cf3-9827-e451d821d6cf	Duration: 99246.63 ms	Billed Duration: 99414 ms	Memory Size: 3008 MB	Max Memory Used: 802 MB	Init Duration: 166.70 ms	
XRAY TraceId: 1-6b2b2316-059b39181377afc91343ecb3	SegmentId: 3eda4d91bb02512f	Sampled: true
- `09:46:45` 12-23 04:16:07 wrote {'monthly': 37046, 'doc': 27133, 'record': 95207, 'stocks': 70520}, 497 symbol files in 97.9 s
- `09:46:45` 12-23 04:16:07 REPORT RequestId: 3ef27bd7-5be4-49f2-a0ec-a2612da44ad8	Duration: 98149.09 ms	Billed Duration: 98325 ms	Memory Size: 3008 MB	Max Memory Used: 819 MB	Init Duration: 175.82 ms	
XRAY TraceId: 1-6b2b4aa5-3c3feab52d4c82bb0db11e90	SegmentId: 4263e340a69a908e	Sampled: true
## justhodl-theme-heat

- `09:46:45` timeout 900 s, memory 3008, modified 2026-12-23T04:28:21.000+0000, update Successful
- `09:46:45` Invocations: 12-21=7, 12-22=2
- `09:46:46` Errors: 12-21=0, 12-22=0
- `09:46:46` Duration: 12-21=580906, 12-22=377849
- `09:46:48` 63 lines
- `09:46:48` 12-21 19:19:25 [WARNING]	2026-12-21T19:19:25.122Z	78071e37-6fb7-4881-9828-b26be256d93f	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:22:41 REPORT RequestId: 78071e37-6fb7-4881-9828-b26be256d93f	Duration: 197159.06 ms	Billed Duration: 197295 ms	Memory Size: 3008 MB	Max Memory Used: 1326 MB	Init Duration: 135.82 ms	
XRAY TraceId: 1-6b297bbb-6e5bd0bb34f15bd95d433220	SegmentId: f23e3a2cc75ef866	Sampled: true
- `09:46:48` 12-21 19:22:42 [WARNING]	2026-12-21T19:22:42.101Z	ffaef024-0bdc-4f55-aecc-d482e5485709	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:22:42 [WARNING]	2026-12-21T19:22:42.111Z	ffaef024-0bdc-4f55-aecc-d482e5485709	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:22:42 [WARNING]	2026-12-21T19:22:42.114Z	ffaef024-0bdc-4f55-aecc-d482e5485709	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:22:42 [WARNING]	2026-12-21T19:22:42.119Z	ffaef024-0bdc-4f55-aecc-d482e5485709	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:22:42 [WARNING]	2026-12-21T19:22:42.122Z	ffaef024-0bdc-4f55-aecc-d482e5485709	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:22:42 [WARNING]	2026-12-21T19:22:42.123Z	ffaef024-0bdc-4f55-aecc-d482e5485709	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-21 19:23:54 REPORT RequestId: ffaef024-0bdc-4f55-aecc-d482e5485709	Duration: 73382.24 ms	Billed Duration: 73383 ms	Memory Size: 3008 MB	Max Memory Used: 1417 MB	
XRAY TraceId: 1-6b297c81-1ac3d8f91d6548a360b7b246	SegmentId: 1a4c392285ccab2a	Sampled: true
- `09:46:48` 12-22 02:23:21 [WARNING]	2026-12-22T02:23:21.364Z	221dfd48-5d23-4a3f-bb2e-0acae30e2334	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 02:23:21 [WARNING]	2026-12-22T02:23:21.366Z	221dfd48-5d23-4a3f-bb2e-0acae30e2334	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 02:23:21 [WARNING]	2026-12-22T02:23:21.367Z	221dfd48-5d23-4a3f-bb2e-0acae30e2334	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 02:23:21 [WARNING]	2026-12-22T02:23:21.378Z	221dfd48-5d23-4a3f-bb2e-0acae30e2334	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 02:23:21 [WARNING]	2026-12-22T02:23:21.409Z	221dfd48-5d23-4a3f-bb2e-0acae30e2334	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 02:23:21 [WARNING]	2026-12-22T02:23:21.416Z	221dfd48-5d23-4a3f-bb2e-0acae30e2334	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 02:29:31 REPORT RequestId: 221dfd48-5d23-4a3f-bb2e-0acae30e2334	Duration: 371658.66 ms	Billed Duration: 371814 ms	Memory Size: 3008 MB	Max Memory Used: 1412 MB	Init Duration: 154.98 ms	
XRAY TraceId: 1-6b29df17-5da7a13471630dad571f14b5	SegmentId: ce64d315580b4307	Sampled: true
- `09:46:48` 12-22 12:50:22 [WARNING]	2026-12-22T12:50:22.638Z	6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 12:50:22 [WARNING]	2026-12-22T12:50:22.659Z	6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 12:50:22 [WARNING]	2026-12-22T12:50:22.660Z	6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 12:50:22 [WARNING]	2026-12-22T12:50:22.665Z	6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 12:50:22 [WARNING]	2026-12-22T12:50:22.684Z	6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 12:50:22 [WARNING]	2026-12-22T12:50:22.719Z	6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-22 12:56:29 REPORT RequestId: 6f6b2a71-f8d4-4265-bdae-cad0dd02bfa5	Duration: 368224.25 ms	Billed Duration: 368366 ms	Memory Size: 3008 MB	Max Memory Used: 1408 MB	Init Duration: 141.74 ms	
XRAY TraceId: 1-6b2a720d-6e86e33d180060ce200d5a59	SegmentId: 1b6659ea4c8f1fe6	Sampled: true
- `09:46:48` 12-23 04:14:31 [WARNING]	2026-12-23T04:14:31.255Z	a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-23 04:14:31 [WARNING]	2026-12-23T04:14:31.274Z	a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-23 04:14:31 [WARNING]	2026-12-23T04:14:31.277Z	a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-23 04:14:31 [WARNING]	2026-12-23T04:14:31.285Z	a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-23 04:14:31 [WARNING]	2026-12-23T04:14:31.287Z	a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-23 04:14:31 [WARNING]	2026-12-23T04:14:31.289Z	a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `09:46:48` 12-23 04:20:47 REPORT RequestId: a350e09c-6a01-4fa8-aef2-aaddd998c4e6	Duration: 377849.57 ms	Billed Duration: 378025 ms	Memory Size: 3008 MB	Max Memory Used: 1417 MB	Init Duration: 175.04 ms	
XRAY TraceId: 1-6b2b4aa5-2ec99a8833b1ee8470b0370d	SegmentId: 9cb02b2bd548f5e5	Sampled: true
## fleet monitor health file

- `09:46:48` _health/fleet.json: 12481 bytes, raw key parameters found 0
- `09:46:48` bucket policy public: True
- `09:46:49` _health/fleet_last_alert.json: 109 bytes, raw key parameters found 0
- `09:46:49` bucket policy public: True
- `09:46:49` ✅ probe done
