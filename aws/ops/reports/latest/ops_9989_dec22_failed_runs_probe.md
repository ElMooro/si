# ops 9989 - Dec 22 failed runs

**Status:** success  
**Duration:** 8.5s  
**Finished:** 2026-12-22T09:45:42+00:00  

## Log
## justhodl-opportunity-screener

- `09:45:33` timeout 120 s, memory 1024, modified 2026-12-22T01:58:37.000+0000, update Successful
- `09:45:34` Invocations: 12-19=1, 12-20=1, 12-21=4
- `09:45:34` Errors: 12-19=0, 12-20=0, 12-21=3
- `09:45:34` Duration: 12-19=3207, 12-20=3075, 12-21=120000
- `09:45:35` 4 lines
- `09:45:35` 12-21 14:02:43 REPORT RequestId: f06b2930-e06a-4ef1-98e1-7cd315764e9d	Duration: 120000.00 ms	Billed Duration: 120513 ms	Memory Size: 256 MB	Max Memory Used: 256 MB	Init Duration: 512.27 ms	Status: timeout
XRAY TraceId: 1-6b29310a-45a2149a5a5f5dcc37ea34d8	SegmentId: b22fb5495d7ca87a	Sampled: true
- `09:45:35` 12-21 14:05:38 REPORT RequestId: f06b2930-e06a-4ef1-98e1-7cd315764e9d	Duration: 120000.00 ms	Billed Duration: 120000 ms	Memory Size: 256 MB	Max Memory Used: 255 MB	Status: timeout
XRAY TraceId: 1-6b29310a-45a2149a5a5f5dcc37ea34d8	SegmentId: 8c6eb49af276f0bc	Sampled: true
- `09:45:35` 12-21 14:09:34 REPORT RequestId: f06b2930-e06a-4ef1-98e1-7cd315764e9d	Duration: 120000.00 ms	Billed Duration: 120000 ms	Memory Size: 256 MB	Max Memory Used: 255 MB	Status: timeout
XRAY TraceId: 1-6b29310a-45a2149a5a5f5dcc37ea34d8	SegmentId: 21a93d9419dc13b0	Sampled: true
- `09:45:35` 12-22 02:23:24 REPORT RequestId: e47488f8-a271-4dfa-ba25-a48338fd5ffa	Duration: 3588.68 ms	Billed Duration: 3998 ms	Memory Size: 1024 MB	Max Memory Used: 333 MB	Init Duration: 409.16 ms	
XRAY TraceId: 1-6b29df17-6609fff74f36fbc52bbb1d08	SegmentId: 8c5013a64db6ead1	Sampled: true
## justhodl-pick-models

- `09:45:35` timeout 600 s, memory 3008, modified 2026-12-22T01:59:06.000+0000, update Successful
- `09:45:36` Invocations: 12-19=1, 12-20=1, 12-21=4
- `09:45:36` Errors: 12-19=0, 12-20=0, 12-21=1
- `09:45:36` Duration: 12-19=78448, 12-20=81458, 12-21=125151
- `09:45:38` 13 lines
- `09:45:38` 12-21 01:27:03 wrote {'doc': 14813, 'record': 60288, 'stocks': 48333}, 499 symbol files in 81.3 s
- `09:45:38` 12-21 01:27:03 REPORT RequestId: 9a6b287f-ec5f-4cf3-9827-e451d821d6cf	Duration: 81458.33 ms	Billed Duration: 81618 ms	Memory Size: 3008 MB	Max Memory Used: 757 MB	Init Duration: 159.50 ms	
XRAY TraceId: 1-6b288016-6b8eb12c15bc30451cb771b5	SegmentId: fc29e04392e9db40	Sampled: true
- `09:45:38` 12-21 22:35:27 wrote {'monthly': 37092, 'doc': 14885, 'record': 60297, 'stocks': 48392}, 497 symbol files in 81.5 s
- `09:45:38` 12-21 22:35:27 REPORT RequestId: d106b0eb-b60d-4910-b4bd-12440c36a673	Duration: 81711.52 ms	Billed Duration: 81891 ms	Memory Size: 3008 MB	Max Memory Used: 759 MB	Init Duration: 179.47 ms	
XRAY TraceId: 1-6b29a95d-4388f667144f890702b78090	SegmentId: 549630c53ef57d52	Sampled: true
- `09:45:38` 12-22 01:10:46 [ERROR] RuntimeError: missing key: FMP False, FRED False
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 261, in lambda_handler
    return run(event, context)
  File "/var/task/lambda_function.py", line 230, in run
    raise RuntimeError("missing key: FMP %s, FRED %s" % (bool(fmp), bool(fkey)))
- `09:45:38` 12-22 01:10:46 REPORT RequestId: fbbf65ff-3a92-4447-885b-f4bc7f4605cc	Duration: 297.77 ms	Billed Duration: 438 ms	Memory Size: 3008 MB	Max Memory Used: 92 MB	Init Duration: 140.17 ms	
XRAY TraceId: 1-6b29ce16-1d7912d22f8758de40149ed7	SegmentId: 6c5ccd0b18248a33	Sampled: true
- `09:45:38` 12-22 01:27:21 wrote {'monthly': 37066, 'doc': 22738, 'record': 91869, 'stocks': 68775}, 497 symbol files in 98.8 s
- `09:45:38` 12-22 01:27:21 REPORT RequestId: 9a6b29d1-6c5f-4cf3-9827-e451d821d6cf	Duration: 99000.87 ms	Billed Duration: 99164 ms	Memory Size: 3008 MB	Max Memory Used: 799 MB	Init Duration: 163.00 ms	
XRAY TraceId: 1-6b29d196-28e28b5260929d7845a5c848	SegmentId: b1f43ea27969bdf2	Sampled: true
- `09:45:38` 12-22 02:23:42 FRED TB3MS: HTTPError
- `09:45:38` 12-22 02:23:52 FRED GS10: HTTPError
- `09:45:38` 12-22 02:24:01 FRED DEXTAUS: HTTPError
- `09:45:38` 12-22 02:25:25 wrote {'monthly': 37044, 'doc': 22923, 'record': 90610, 'stocks': 68775}, 497 symbol files in 125.0 s
- `09:45:38` 12-22 02:25:25 REPORT RequestId: 926ded2a-9608-405b-98b2-502cddbc1971	Duration: 125151.12 ms	Billed Duration: 125318 ms	Memory Size: 3008 MB	Max Memory Used: 802 MB	Init Duration: 166.81 ms	
XRAY TraceId: 1-6b29df17-639ab9f26f88eb6e0578fd34	SegmentId: f9a68f013cadf2f7	Sampled: true
## cftc-futures-positioning-agent

- `09:45:38` timeout 120 s, memory 512, modified 2026-12-11T14:01:19.000+0000, update Successful
- `09:45:38` Invocations: 12-19=7, 12-20=20, 12-21=18
- `09:45:39` Errors: 12-19=0, 12-20=0, 12-21=0
- `09:45:39` Duration: 12-19=4979, 12-20=4763, 12-21=4922
- `09:45:42` 115 lines
- `09:45:42` 12-22 01:31:51 REPORT RequestId: a0e4b416-d660-41a9-8b8a-b9ea4fc81044	Duration: 4865.53 ms	Billed Duration: 5421 ms	Memory Size: 512 MB	Max Memory Used: 114 MB	Init Duration: 554.87 ms	
XRAY TraceId: 1-6b29d302-0fe381922351c097436810b3	SegmentId: f9fe4bcd85424134	Sampled: true
- `09:45:42` 12-22 01:56:11 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:CLUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:11 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:GCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:11 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:SIUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:11 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:NGUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:CLUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:GCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:SIUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:NGUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:13 REPORT RequestId: 0729d80b-badb-421c-9578-48c9e42cd0b2	Duration: 2552.08 ms	Billed Duration: 3135 ms	Memory Size: 512 MB	Max Memory Used: 112 MB	Init Duration: 582.91 ms	
XRAY TraceId: 1-6b29d8ba-478527f83d9b7add7eccf379	SegmentId: 7a51c09a40c5ad25	Sampled: true
- `09:45:42` 12-22 01:56:14 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:14 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 01:56:14 REPORT RequestId: 75b0c97f-c845-4b13-8034-d56b162adf29	Duration: 4052.36 ms	Billed Duration: 4497 ms	Memory Size: 512 MB	Max Memory Used: 114 MB	Init Duration: 444.30 ms	
XRAY TraceId: 1-6b29d8ba-7ab0f3674696153b282e3c49	SegmentId: 32259055636a5b8f	Sampled: true
- `09:45:42` 12-22 02:41:01 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:CLUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:01 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:GCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:01 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:SIUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:01 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:NGUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:02 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:02 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:02 REPORT RequestId: b615c0c1-20fe-43f7-813b-7799625331ae	Duration: 2509.92 ms	Billed Duration: 3092 ms	Memory Size: 512 MB	Max Memory Used: 112 MB	Init Duration: 581.35 ms	
XRAY TraceId: 1-6b29e33b-1eb898e85ced1ed32c4026aa	SegmentId: 6b74d187c39034e5	Sampled: true
- `09:45:42` 12-22 02:41:03 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:CLUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:03 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:GCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:03 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:SIUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:03 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:NGUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:04 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:04 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 02:41:04 REPORT RequestId: 04edfb09-a67b-4c9b-b73e-303dfbc29904	Duration: 4370.33 ms	Billed Duration: 4953 ms	Memory Size: 512 MB	Max Memory Used: 114 MB	Init Duration: 581.93 ms	
XRAY TraceId: 1-6b29e33b-050da3582023e3b941d32697	SegmentId: ff156f79a4817c2f	Sampled: true
- `09:45:42` 12-22 03:05:21 REPORT RequestId: 3d057941-8e3d-4832-8da3-d7600f1da203	Duration: 149.97 ms	Billed Duration: 726 ms	Memory Size: 512 MB	Max Memory Used: 96 MB	Init Duration: 575.20 ms	
XRAY TraceId: 1-6b29e8f0-5006343b0c778f892498f559	SegmentId: 7f948215a692bd09	Sampled: true
- `09:45:42` 12-22 03:05:23 REPORT RequestId: d2bf40e9-0f2d-4019-a127-d52f99ba103e	Duration: 28.75 ms	Billed Duration: 29 ms	Memory Size: 512 MB	Max Memory Used: 96 MB	
XRAY TraceId: 1-6b29e8f3-221b005a2404c10f19622a97	SegmentId: 4836e39b3560bc28	Sampled: true
- `09:45:42` 12-22 03:05:24 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:CLUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:24 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:GCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:24 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:SIUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:24 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:NGUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:25 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:25 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:25 REPORT RequestId: 7eb1c5c4-5216-4f8f-a86b-6fc1379a70af	Duration: 4592.63 ms	Billed Duration: 5134 ms	Memory Size: 512 MB	Max Memory Used: 114 MB	Init Duration: 540.51 ms	
XRAY TraceId: 1-6b29e8f0-2189b96253263f895e98c0ff	SegmentId: d4f44e15dee97e39	Sampled: true
- `09:45:42` 12-22 03:05:26 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:CLUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:26 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:GCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:26 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:SIUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:26 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/C:NGUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:27 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:27 [ERROR] Fetch https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev?adjusted=true&apiKey=REDACTED HTTP Error 404: Not Found
- `09:45:42` 12-22 03:05:27 REPORT RequestId: 2046d18f-b426-40af-ba4a-54a32b040f7c	Duration: 4026.73 ms	Billed Duration: 4027 ms	Memory Size: 512 MB	Max Memory Used: 114 MB	
XRAY TraceId: 1-6b29e8f3-731334b655eb5bbb361776bd	SegmentId: b444bc4d5c7c1e3c	Sampled: true
## fleet monitor health file

- `09:45:42` _health/fleet.json: 13163 bytes, raw key parameters found 0
- `09:45:42` bucket policy public: True
- `09:45:42` _health/fleet_last_alert.json: 109 bytes, raw key parameters found 0
- `09:45:42` bucket policy public: True
- `09:45:42` ✅ probe done
