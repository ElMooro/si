# ops 7959 - Tuesday freshness triage

**Status:** success  
**Duration:** 22.6s  
**Finished:** 2026-12-15T09:42:56+00:00  

## Data

| peeked | recent |
|---|---|
| 400 | 6 |

## Log
## justhodl-signal-halflife

- `09:42:34` Invocations by day: 12-13=3
- `09:42:35` Errors by day: 12-13=3
- `09:42:36` last stream $LATEST]e5fe57ed7b0a4ae49cbc90c26fecd64c
- `09:42:36`   12-14 06:00:06 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:36`   12-14 06:00:06 [INFO]	2026-12-14T06:00:06.775Z		Found credentials in environment variables.
- `09:42:36`   12-14 06:00:06 START RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a Version: $LATEST
- `09:42:36`   12-14 06:00:06 [INFO]	2026-12-14T06:00:06.978Z	24f40d64-06ee-4535-8332-8a3895516d8a	signal-halflife starting at 2026-12-14T06:00:06.978902+00:00
- `09:42:36`   12-14 06:10:07 END RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a
- `09:42:36`   12-14 06:10:07 REPORT RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a	Duration: 600000.00 ms	Billed Duration: 600588 ms	Memory Size: 1024 MB	Max Memory Used: 1024 MB	Init Duration: 587.09 ms	Status: timeout
XRAY TraceId: 1-6b1f85e6-5694fa272f4301ca27c60016	SegmentId: 644df2ea016e1f31	Sampled: t
- `09:42:36`   12-14 06:11:01 [INFO]	2026-12-14T06:11:01.445Z		Found credentials in environment variables.
- `09:42:36`   12-14 06:11:01 START RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a Version: $LATEST
- `09:42:36`   12-14 06:11:01 [INFO]	2026-12-14T06:11:01.612Z	24f40d64-06ee-4535-8332-8a3895516d8a	signal-halflife starting at 2026-12-14T06:11:01.612239+00:00
- `09:42:36`   12-14 06:21:01 END RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a
- `09:42:36`   12-14 06:21:01 REPORT RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a	Duration: 600000.00 ms	Billed Duration: 600000 ms	Memory Size: 1024 MB	Max Memory Used: 1024 MB	Status: timeout
XRAY TraceId: 1-6b1f85e6-5694fa272f4301ca27c60016	SegmentId: c23150796d76b3dc	Sampled: true
- `09:42:36`   12-14 06:22:55 [INFO]	2026-12-14T06:22:55.636Z		Found credentials in environment variables.
- `09:42:36`   12-14 06:22:55 START RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a Version: $LATEST
- `09:42:36`   12-14 06:22:55 [INFO]	2026-12-14T06:22:55.804Z	24f40d64-06ee-4535-8332-8a3895516d8a	signal-halflife starting at 2026-12-14T06:22:55.804454+00:00
- `09:42:36`   12-14 06:32:55 END RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a
- `09:42:36`   12-14 06:32:55 REPORT RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a	Duration: 600000.00 ms	Billed Duration: 600000 ms	Memory Size: 1024 MB	Max Memory Used: 1024 MB	Status: timeout
XRAY TraceId: 1-6b1f85e6-5694fa272f4301ca27c60016	SegmentId: e40073958e105619	Sampled: true
## justhodl-imf-full

- `09:42:36` schedule justhodl-imf-full-weekly ENABLED rate(7 days) UTC input={"redrain": true}
- `09:42:36` schedule justhodl-imf-full-6h DISABLED rate(24 hours) UTC input={}
- `09:42:36` Invocations by day: 12-14=3
- `09:42:37` Errors by day: 12-14=3
- `09:42:38` last stream $LATEST]3e4271b0eaf2469f8999232da5c8e435
- `09:42:38`   12-14 11:25:19 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:38`   12-14 11:25:19 START RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde Version: $LATEST
- `09:42:38`   12-14 11:39:29 END RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde
- `09:42:38`   12-14 11:39:29 REPORT RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde	Duration: 850000.00 ms	Billed Duration: 850530 ms	Memory Size: 1024 MB	Max Memory Used: 553 MB	Init Duration: 529.68 ms	Status: timeout
XRAY TraceId: 1-6b1fd21e-5a9725851efe01b7477a9986	SegmentId: db9efa80df9b3c65	Sampled: tr
- `09:42:38`   12-14 11:40:24 START RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde Version: $LATEST
- `09:42:38`   12-14 11:54:33 END RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde
- `09:42:38`   12-14 11:54:33 REPORT RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde	Duration: 850000.00 ms	Billed Duration: 850000 ms	Memory Size: 1024 MB	Max Memory Used: 627 MB	Status: timeout
XRAY TraceId: 1-6b1fd21e-5a9725851efe01b7477a9986	SegmentId: 0b1f735cad5f39e4	Sampled: true
- `09:42:38`   12-14 11:56:47 START RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde Version: $LATEST
- `09:42:38`   12-14 12:10:57 END RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde
- `09:42:38`   12-14 12:10:57 REPORT RequestId: 776b1fd1-f393-4d6c-9014-8ba6df683dde	Duration: 850000.00 ms	Billed Duration: 850000 ms	Memory Size: 1024 MB	Max Memory Used: 627 MB	Status: timeout
XRAY TraceId: 1-6b1fd21e-5a9725851efe01b7477a9986	SegmentId: 6cd4c19b63703c14	Sampled: true
## justhodl-eia-series

- `09:42:39` schedule justhodl-eia-series-daily ENABLED cron(15 23 * * ? *) UTC input={}
- `09:42:39` Invocations by day: 12-12=6, 12-13=2, 12-14=2
- `09:42:39` Errors by day: 12-12=2, 12-13=1, 12-14=1
- `09:42:39` ERR 12-12 23:40:55 REPORT RequestId: eac0230e-2417-4283-a91b-7f7cb1f1ab2c	Duration: 234960.79 ms	Billed Duration: 235492 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 530.50 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1dda9c-48f67054650e25ab5a32d30a	SegmentId: b0cc7a324adb1fb1
- `09:42:39` ERR 12-13 02:08:26 REPORT RequestId: 090b6973-2fc9-47b2-afa1-b9c8a20649cf	Duration: 21169.79 ms	Billed Duration: 21699 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 529.06 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1dfe04-71eab0514c95b00913c539c1	SegmentId: c6fe974976fa122a	Sa
- `09:42:40` ERR 12-13 23:16:23 REPORT RequestId: a76b1f26-f4e8-4370-9481-40539355424a	Duration: 52020.68 ms	Billed Duration: 52433 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 411.71 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f2713-3446ef1742cbdd3e0f2fb7fe	SegmentId: 5203c5d3138df1b4	Sa
- `09:42:40` ERR 12-14 23:16:19 REPORT RequestId: a76b2078-74e8-4370-9481-40539355424a	Duration: 47655.17 ms	Billed Duration: 48171 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 514.94 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b207893-595b76eb152ebc846b5a3844	SegmentId: 81a764d3c38b99a9	Sa
- `09:42:41` last stream $LATEST]6a1c63017ce04a39a277f65d82229bcc
- `09:42:41`   12-14 23:15:31 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:41`   12-14 23:15:32 START RequestId: a76b2078-74e8-4370-9481-40539355424a Version: $LATEST
- `09:42:41`   12-14 23:16:19 END RequestId: a76b2078-74e8-4370-9481-40539355424a
- `09:42:41`   12-14 23:16:19 REPORT RequestId: a76b2078-74e8-4370-9481-40539355424a	Duration: 47655.17 ms	Billed Duration: 48171 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 514.94 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b207893-595b76eb152ebc846b5a3844	SegmentId:
- `09:42:41`   12-14 23:17:23 START RequestId: a76b2078-74e8-4370-9481-40539355424a Version: $LATEST
- `09:42:41`   12-14 23:17:23 END RequestId: a76b2078-74e8-4370-9481-40539355424a
- `09:42:41`   12-14 23:17:23 REPORT RequestId: a76b2078-74e8-4370-9481-40539355424a	Duration: 671.00 ms	Billed Duration: 671 ms	Memory Size: 3008 MB	Max Memory Used: 93 MB	
XRAY TraceId: 1-6b207893-595b76eb152ebc846b5a3844	SegmentId: 2845f875e4d4e66b	Sampled: true
## justhodl-port-cargo

- `09:42:41` schedule justhodl-port-cargo-daily ENABLED cron(40 12 * * ? *) UTC input=
- `09:42:41` Invocations by day: 12-11=1, 12-12=1, 12-13=1, 12-14=3
- `09:42:41` Errors by day: 12-11=0, 12-12=0, 12-13=0, 12-14=3
- `09:42:43` ERR 12-14 12:40:40 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:42:43` ERR 12-14 12:41:43 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:42:43` ERR 12-14 12:43:39 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(m
- `09:42:44` last stream $LATEST]716c16ed4b394b76abae760ebff2b045
- `09:42:44`   12-14 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:44`   12-14 12:40:38 START RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:42:44`   12-14 12:40:40 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
- `09:42:44`   12-14 12:40:40 END RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274
- `09:42:44`   12-14 12:40:40 REPORT RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274	Duration: 2947.60 ms	Billed Duration: 3471 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 522.75 ms	
XRAY TraceId: 1-6b1fe3c5-3abdc7de2ab2b755412ccdd1	SegmentId: 84ef6826317d3aae	Sampled: true
- `09:42:44`   12-14 12:41:40 START RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:42:44`   12-14 12:41:43 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
- `09:42:44`   12-14 12:41:43 END RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274
- `09:42:44`   12-14 12:41:43 REPORT RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274	Duration: 2958.53 ms	Billed Duration: 2959 ms	Memory Size: 1536 MB	Max Memory Used: 217 MB	
XRAY TraceId: 1-6b1fe3c5-3abdc7de2ab2b755412ccdd1	SegmentId: 3f554525ccc99136	Sampled: true
- `09:42:44`   12-14 12:43:36 START RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:42:44`   12-14 12:43:39 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
- `09:42:44`   12-14 12:43:39 END RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274
- `09:42:44`   12-14 12:43:39 REPORT RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274	Duration: 3255.53 ms	Billed Duration: 3256 ms	Memory Size: 1536 MB	Max Memory Used: 246 MB	
XRAY TraceId: 1-6b1fe3c5-3abdc7de2ab2b755412ccdd1	SegmentId: 8500b0b6b5581c36	Sampled: true
## justhodl-market-interpreter

- `09:42:44` Invocations by day: 12-11=1, 12-12=1, 12-13=1, 12-14=1
- `09:42:44` Errors by day: 12-11=0, 12-12=0, 12-13=0, 12-14=0
- `09:42:46` ERR 12-13 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-13 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-13 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-13 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-13 17:00:42 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-13 17:00:42 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-13 17:00:42 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:46` ERR 12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47` last stream $LATEST]615d38d549f84450a119c6e3fd9a830e
- `09:42:47`   12-14 17:00:40 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:47`   12-14 17:00:40 START RequestId: 8aa4c353-7db8-4028-b1ad-f6121958ea9a Version: $LATEST
- `09:42:47`   12-14 17:00:40 [interpreter] start contexts=7
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] yield-curve: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] vix-curve: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] credit-spreads: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] dollar: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] eurodollar: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] systemic-stress: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 [jhcore.claude] err: HTTP Error 401: Unauthorized
- `09:42:47`   12-14 17:00:41 [interpreter] real-rates: ERR claude returned no parseable JSON
- `09:42:47`   12-14 17:00:41 END RequestId: 8aa4c353-7db8-4028-b1ad-f6121958ea9a
- `09:42:47`   12-14 17:00:41 REPORT RequestId: 8aa4c353-7db8-4028-b1ad-f6121958ea9a	Duration: 1192.45 ms	Billed Duration: 1902 ms	Memory Size: 1024 MB	Max Memory Used: 103 MB	Init Duration: 708.90 ms	
XRAY TraceId: 1-6b2020b7-7a0552df3b3620510c1be6bf	SegmentId: 9869e81eb9020265	Sampled: true
## justhodl-insider-history

- `09:42:47` schedule justhodl-insider-history-daily ENABLED cron(25 23 * * ? *) UTC input={}
- `09:42:47` Invocations by day: 12-13=13, 12-14=1
- `09:42:47` Errors by day: 12-13=9, 12-14=0
- `09:42:48` ERR 12-14 06:06:51 REPORT RequestId: 19328d01-b78b-405a-9ec1-949e75619b3e	Duration: 38005.05 ms	Billed Duration: 38141 ms	Memory Size: 2048 MB	Max Memory Used: 2048 MB	Init Duration: 135.64 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f8396-7f8adbc9632b09d847dd8a37	SegmentId: bdf50443f607c4b5	Sa
- `09:42:50` last stream $LATEST]1407db07d12f4f5baaea90e30e987843
- `09:42:50`   12-14 23:25:09 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:50`   12-14 23:25:09 START RequestId: 886b207a-cc24-4d8c-b29c-998e3655f9ac Version: $LATEST
- `09:42:50`   12-14 23:25:33 END RequestId: 886b207a-cc24-4d8c-b29c-998e3655f9ac
- `09:42:50`   12-14 23:25:33 REPORT RequestId: 886b207a-cc24-4d8c-b29c-998e3655f9ac	Duration: 24105.14 ms	Billed Duration: 24235 ms	Memory Size: 2048 MB	Max Memory Used: 443 MB	Init Duration: 129.65 ms	
XRAY TraceId: 1-6b207ad5-5dfc43b976d1bd382383d2c9	SegmentId: 09ad7fc50a1a1c8f	Sampled: true
## justhodl-provider-series

- `09:42:50` schedule justhodl-provider-series-daily ENABLED cron(45 23 * * ? *) UTC input={}
- `09:42:50` Invocations by day: 12-12=13, 12-13=1, 12-14=3
- `09:42:50` Errors by day: 12-12=0, 12-13=0, 12-14=3
- `09:42:54` last stream $LATEST]39e82dfb19684c3d8f4acf9564ed888c
- `09:42:54`   12-14 23:45:34 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:42:54`   12-14 23:45:34 START RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7 Version: $LATEST
- `09:42:54`   12-15 00:00:35 END RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7
- `09:42:54`   12-15 00:00:35 REPORT RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7	Duration: 900000.00 ms	Billed Duration: 900558 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 557.77 ms	Status: timeout
XRAY TraceId: 1-6b207f9e-58747ba061fac4894d75a9a1	SegmentId: c067dd5bb9b596c1	Sampled: t
- `09:42:54`   12-15 00:01:38 START RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7 Version: $LATEST
- `09:42:54`   12-15 00:16:38 END RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7
- `09:42:54`   12-15 00:16:38 REPORT RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7	Duration: 900000.00 ms	Billed Duration: 900000 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Status: timeout
XRAY TraceId: 1-6b207f9e-58747ba061fac4894d75a9a1	SegmentId: 73e67d158a14f99b	Sampled: true
- `09:42:54`   12-15 00:18:37 START RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7 Version: $LATEST
- `09:42:54`   12-15 00:33:37 END RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7
- `09:42:54`   12-15 00:33:37 REPORT RequestId: b96b207f-7cf4-4032-a57a-6f2f12686fe7	Duration: 900000.00 ms	Billed Duration: 900000 ms	Memory Size: 3008 MB	Max Memory Used: 3007 MB	Status: timeout
XRAY TraceId: 1-6b207f9e-58747ba061fac4894d75a9a1	SegmentId: eecf9addbf216632	Sampled: true
## documents

- `09:42:54` data/signal-halflife.json written 2026-12-07 06:00:34+00:00 size 348392 {}
- `09:42:54` data/warm/imf-full/manifest.json written 2026-12-07 11:25:21+00:00 size 462 {"as_of": "2026-12-07T11:25:20+00:00"}
- `09:42:54` data/warm/imf-full/_state/state.json written 2026-12-14 11:56:48+00:00 size 47363 {"as_of": "2026-12-07T11:25:20+00:00"}
- `09:42:54` data/library/eia/leaves.json written 2026-12-12 23:26:48+00:00 size 86305 {"updated_at": "2026-12-12T23:26:47.590140+00:00"}
- `09:42:54` data/warm/eia-series/_state.json written 2026-12-14 23:15:33+00:00 size 117025 {"updated_at": "2026-12-12T23:26:53.833807+00:00"}
- `09:42:55` data/port-cargo.json written 2026-12-13 12:41:48+00:00 size 15119951 {"generated_at": "2026-12-13T12:40:37.685707+00:00"}
- `09:42:55` data/interpretations/vix-curve.json written 2026-12-12 17:01:01+00:00 size 3136 {"generated_at": "2026-12-12T17:01:00.445561+00:00"}
- `09:42:55` data/central-banks.json written 2026-12-15 07:12:43+00:00 size 35949 {"as_of": "2026-12-10"}
## dead letters since Dec 12 (peek)

- `09:42:56` 12-13 11:02:11 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "5040cdea-12e5-448b-a9f4-43fe784f9737"} 0f75219f body={"version":"0","id":"86353d7b-bbc9-687a-ab66-64e73b51ada7","detail-type":"forward_orders.high_conviction","source":"justhodl.forward-orders","account":"85768795
- `09:42:56` 12-13 13:48:47 {"ErrorCode": "200", "ErrorMessage": "complete_artifact_exceeds_budget", "RequestID": "388652a7-b1e8-43cc-9b7a-13281c1984e3"} 56d1f538 body={}
- `09:42:56` 12-13 17:02:16 {"ErrorCode": "200", "ErrorMessage": "RequestId: 20b03539-3551-4e85-b823-a35a04727317 Error: Task timed out after 300.00 seconds", "RequestID": "20b03539-3551-4e85-b823-a35a04727317"} d67ccb8f body={"version":"0","id":"2301e2fc-e75d-6e99-8982-8df2800d88a6","detail-type":"Scheduled Event","source":"aws.events","account":"857687956942","time":"2026-12-13T16:
- `09:42:56` 12-13 19:18:23 {"ErrorCode": "200", "ErrorMessage": "complete_original_archive_required", "RequestID": "13d9b4a0-5554-442d-9b89-72160cf1304d"} bd40f24a body={}
- `09:42:56` 12-13 20:01:08 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a6c13959-6cf3-4020-a3d0-fe5bd1ef8517"} ad5c4271 body={"version":"0","id":"2dcf21a5-3b65-41f9-245b-25da6ba30130","detail-type":"rotation.next_up","source":"justhodl.rotation-chain","account":"857687956942","time":"
- `09:42:56` 12-14 03:28:18 {"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "212929b3-86a8-484d-b9ec-f69b25614f49"} e9b4dfb2 body={"version":"0","id":"77aae6a7-ce4d-587b-eeb1-d086194ae868","detail-type":"jhsignal.published","source":"justhodl.jhsignal-bridge","account":"857687956942","time
