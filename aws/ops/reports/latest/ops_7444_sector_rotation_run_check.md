# 7444 - sector rotation run check (read-only), 2026-12-11T18:45:21+00:00

**Status:** success  
**Duration:** 3.0s  
**Finished:** 2026-12-11T18:45:24+00:00  

## Log
## justhodl-sector-rotation

- `18:45:21` settings: timeout 300s, memory 1024 MB, last modified 2026-12-11T15:25:59.000+0000, state Successful
- `18:45:22` output data/sector-rotation.json: 2026-12-07T18:38+00:00 (4.0 days old), 3432244 bytes
- `18:45:22` output data/report.json: 2026-12-11T16:59+00:00 (0.1 days old), 10532480 bytes
- `18:45:24` runs started in 30 hours: 9
- `18:45:24`   12-10 13:31 REPORT Duration: 227.30 ms	Billed Duration: 228 ms	Memory Size: 1024 MB	Max Memory Used: 245 MB	
XRAY TraceId: 1-6b1aa97e-1c88a6cf32981d4f01fd242e	SegmentId: 645c80d7ef9186b8	Sampled: true
- `18:45:24`   12-10 18:38 REPORT Duration: 5922.14 ms	Billed Duration: 6436 ms	Memory Size: 1024 MB	Max Memory Used: 244 MB	Init Duration: 512.97 ms	
XRAY TraceId: 1-6b1af198-1253b56c77b89cb95be947aa	SegmentId: 597631bf9cf76b2f	Sampled: true
- `18:45:24`   12-10 18:39 REPORT Duration: 274.31 ms	Billed Duration: 275 ms	Memory Size: 1024 MB	Max Memory Used: 244 MB	
XRAY TraceId: 1-6b1af198-1253b56c77b89cb95be947aa	SegmentId: d0d4d57653f46875	Sampled: true
- `18:45:24`   12-11 13:31 REPORT Duration: 5334.32 ms	Billed Duration: 5649 ms	Memory Size: 1024 MB	Max Memory Used: 242 MB	Init Duration: 314.57 ms	
XRAY TraceId: 1-6b1bfafe-215f1c0778e0d4dd7655941b	SegmentId: 8700e84251ca7ccd	Sampled: true
- `18:45:24`   12-11 13:32 REPORT Duration: 243.29 ms	Billed Duration: 244 ms	Memory Size: 1024 MB	Max Memory Used: 242 MB	
XRAY TraceId: 1-6b1bfafe-215f1c0778e0d4dd7655941b	SegmentId: caab685efc32464a	Sampled: true
- `18:45:24`   12-11 15:04 REPORT Duration: 5767.75 ms	Billed Duration: 6153 ms	Memory Size: 1024 MB	Max Memory Used: 242 MB	Init Duration: 385.09 ms	
XRAY TraceId: 1-6b1c1109-78162d834d5e8dbe520d2e8b	SegmentId: 00d45f6a0f2e1d62	Sampled: true
- `18:45:24`   12-11 18:38 REPORT Duration: 5892.32 ms	Billed Duration: 6301 ms	Memory Size: 1024 MB	Max Memory Used: 273 MB	Init Duration: 408.27 ms	
XRAY TraceId: 1-6b1c4318-1e5abbb7369c96d10fc2cba8	SegmentId: 5a6f88caa19e01ab	Sampled: true
- `18:45:24`   12-11 18:39 REPORT Duration: 276.57 ms	Billed Duration: 277 ms	Memory Size: 1024 MB	Max Memory Used: 273 MB	
XRAY TraceId: 1-6b1c4318-1e5abbb7369c96d10fc2cba8	SegmentId: eae2930c0aeef1fd	Sampled: true
- `18:45:24`   12-10 13:30 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `18:45:24`   12-10 13:31 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_research_store.py", line 202, in run
    raise RuntimeError('Native sector publication failed; inspect r
- `18:45:24` ✅ read-only probe finished
