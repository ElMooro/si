- `01:31:56` INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `01:31:56` START RequestId: fbbf65ff-3a92-4447-885b-f4bc7f4605cc Version: $LATEST
**Status:** success  
**Duration:** 1.1s  
**Finished:** 2026-12-22T01:31:56+00:00  

## Data

| events | memory | modified | sha | state | timeout | update |
|---|---|---|---|---|---|---|
|  | 3008 | 2026-12-22T01:24:30.000+0000 | 5VEacauYmmdKj7j3vBIzP7sqgzrlScSA8Up5/9VreVI= | Active | 600 | Successful |
| 14 |  |  |  |  |  |  |

## Log
- `01:31:56` [ERROR] RuntimeError: missing key: FMP False, FRED False
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 261, in lambda_handler
    return run(event, context)
  File "/var/task/lambda_function.py", line 230, in run
    raise RuntimeError("missing key: FMP %s, FRED %s" % (bool(fmp), bool(fkey)))
- `01:31:56` END RequestId: fbbf65ff-3a92-4447-885b-f4bc7f4605cc
- `01:31:56` REPORT RequestId: fbbf65ff-3a92-4447-885b-f4bc7f4605cc	Duration: 297.77 ms	Billed Duration: 438 ms	Memory Size: 3008 MB	Max Memory Used: 92 MB	Init Duration: 140.17 ms	
XRAY TraceId: 1-6b29ce16-1d7912d22f8758de40149ed7	SegmentId: 6c5ccd0b18248a33	Sampled: true
- `01:31:56` INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `01:31:56` START RequestId: 9a6b29d1-6c5f-4cf3-9827-e451d821d6cf Version: $LATEST
- `01:31:56` stocks: 943 of 1182 members since 1996 read from the asset picker's bank; report dates for 1012
- `01:31:56` inputs: 14 funds, 46 markets, 42 FRED series; latest close 2026-12-21, last finished month 2026-11-30
- `01:31:56` stocks: 371 months, 501 members scored today (2026-12-31)
- `01:31:56` assets: sectors 11, countries 17, commodities 18, bonds 20, dual momentum holds us
- `01:31:56` wrote {'monthly': 37066, 'doc': 22738, 'record': 91869, 'stocks': 68775}, 497 symbol files in 98.8 s
- `01:31:56` END RequestId: 9a6b29d1-6c5f-4cf3-9827-e451d821d6cf
- `01:31:56` REPORT RequestId: 9a6b29d1-6c5f-4cf3-9827-e451d821d6cf	Duration: 99000.87 ms	Billed Duration: 99164 ms	Memory Size: 3008 MB	Max Memory Used: 799 MB	Init Duration: 163.00 ms	
XRAY TraceId: 1-6b29d196-28e28b5260929d7845a5c848	SegmentId: b1f43ea27969bdf2	Sampled: true
- `01:31:56` ✅ read 14 log lines
