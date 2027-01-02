# 7441 - industry desk failures, why (read-only), 2026-12-11T17:04:53+00:00

**Status:** success  
**Duration:** 12.6s  
**Finished:** 2026-12-11T17:05:06+00:00  

## Log
## justhodl-port-cargo

- `17:04:53` settings: timeout 780s, memory 1536 MB, last modified 2026-09-27T07:10:45.000+0000, state Successful
- `17:04:53` schedule justhodl-port-cargo-daily: cron(40 12 * * ? *) ENABLED
- `17:04:53` output data/port-cargo.json: 2026-12-11T12:41+00:00 (0.2 days old), 15119949 bytes
- `17:04:53` output data/portwatch.json: 2026-12-11T11:21+00:00 (0.2 days old), 9217036 bytes
- `17:04:57` runs started in 7 days: 11
- `17:04:57`   12-06 12:41 REPORT Duration: 70367.99 ms	Billed Duration: 70921 ms	Memory Size: 1536 MB	Max Memory Used: 353 MB	Init Duration: 552.64 ms	
XRAY TraceId: 1-6b1557c5-7a71cd9965f1545f3b5eac40	SegmentId: 120bdb6101c0a8ed	Sampled: true
- `17:04:57`   12-07 12:41 REPORT Duration: 69614.82 ms	Billed Duration: 70147 ms	Memory Size: 1536 MB	Max Memory Used: 353 MB	Init Duration: 532.03 ms	
XRAY TraceId: 1-6b16a945-7bd2296a245bce6a4ffcea3c	SegmentId: ad7ee11189b096b4	Sampled: true
- `17:04:57`   12-08 12:40 REPORT Duration: 17160.67 ms	Billed Duration: 17661 ms	Memory Size: 1536 MB	Max Memory Used: 182 MB	Init Duration: 499.43 ms	
XRAY TraceId: 1-6b17fac5-5e97331b3e7f9bec124b54f3	SegmentId: 513a851d6bc131fe	Sampled: true
- `17:04:57`   12-08 12:42 REPORT Duration: 6079.98 ms	Billed Duration: 6080 ms	Memory Size: 1536 MB	Max Memory Used: 239 MB	
XRAY TraceId: 1-6b17fac5-5e97331b3e7f9bec124b54f3	SegmentId: b7b2875b9bd4614f	Sampled: true
- `17:04:57`   12-08 12:44 REPORT Duration: 27018.08 ms	Billed Duration: 27019 ms	Memory Size: 1536 MB	Max Memory Used: 321 MB	
XRAY TraceId: 1-6b17fac5-5e97331b3e7f9bec124b54f3	SegmentId: a1cb9f5f1509c829	Sampled: true
- `17:04:57`   12-09 12:41 REPORT Duration: 62954.17 ms	Billed Duration: 63374 ms	Memory Size: 1536 MB	Max Memory Used: 350 MB	Init Duration: 419.25 ms	
XRAY TraceId: 1-6b194c45-196b6634066854111f344bb2	SegmentId: 3e557188ed7a4c5b	Sampled: true
- `17:04:57`   12-10 12:41 REPORT Duration: 70591.30 ms	Billed Duration: 71139 ms	Memory Size: 1536 MB	Max Memory Used: 344 MB	Init Duration: 547.50 ms	
XRAY TraceId: 1-6b1a9dc5-4c8a7d0e2e88239d243947f1	SegmentId: 71156bfaca6458fa	Sampled: true
- `17:04:57`   12-11 12:41 REPORT Duration: 68632.12 ms	Billed Duration: 69155 ms	Memory Size: 1536 MB	Max Memory Used: 344 MB	Init Duration: 522.23 ms	
XRAY TraceId: 1-6b1bef45-37f0b74c3f1e34672188c43f	SegmentId: 9e7a4377eda2a4a6	Sampled: true
- `17:04:57`   12-05 12:40 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `17:04:57`   12-05 12:41 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py", line 222, in calculate
    result = module._nativ
- `17:04:57`   12-08 12:40 [ERROR] ValueError: Complete provider query failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py", line 222, in calculate
    result = module._native_cal
## justhodl-esma-ratings

- `17:04:57` settings: timeout 600s, memory 1024 MB, last modified 2026-11-25T20:32:41.000+0000, state Successful
- `17:04:57` schedule justhodl-esma-ratings-daily: cron(30 3 * * ? *) ENABLED
- `17:04:57` output data/esma-ratings.json: 2026-12-11T03:33+00:00 (0.6 days old), 346216 bytes
- `17:05:01` runs started in 7 days: 11
- `17:05:01`   12-06 03:33 REPORT Duration: 215139.93 ms	Billed Duration: 215306 ms	Memory Size: 1024 MB	Max Memory Used: 112 MB	Init Duration: 165.16 ms	
XRAY TraceId: 1-6b14d6bc-5d8fd46a225f65ee68f13eeb	SegmentId: 5c20a68f3a5d0194	Sampled: true
- `17:05:01`   12-07 03:34 REPORT Duration: 239545.56 ms	Billed Duration: 239695 ms	Memory Size: 1024 MB	Max Memory Used: 110 MB	Init Duration: 148.78 ms	
XRAY TraceId: 1-6b16283c-4e90df0f10d440f506ca1c89	SegmentId: a3ec96d7c7ad8638	Sampled: true
- `17:05:01`   12-08 03:32 REPORT Duration: 167071.99 ms	Billed Duration: 167261 ms	Memory Size: 1024 MB	Max Memory Used: 110 MB	Init Duration: 188.24 ms	
XRAY TraceId: 1-6b1779bc-465e38022d440b1f49886230	SegmentId: 9d4ca764dd99621f	Sampled: true
- `17:05:01`   12-09 03:30 REPORT Duration: 9924.43 ms	Billed Duration: 10107 ms	Memory Size: 1024 MB	Max Memory Used: 52 MB	Init Duration: 182.53 ms	
XRAY TraceId: 1-6b18cb3c-037fd8be12ec4a047973c156	SegmentId: 430eb36387d9db53	Sampled: true
- `17:05:01`   12-09 03:31 REPORT Duration: 9864.07 ms	Billed Duration: 9865 ms	Memory Size: 1024 MB	Max Memory Used: 52 MB	
XRAY TraceId: 1-6b18cb3c-037fd8be12ec4a047973c156	SegmentId: 59b43adc24df75f5	Sampled: true
- `17:05:01`   12-09 03:33 REPORT Duration: 9781.20 ms	Billed Duration: 9782 ms	Memory Size: 1024 MB	Max Memory Used: 52 MB	
XRAY TraceId: 1-6b18cb3c-037fd8be12ec4a047973c156	SegmentId: bcf02d5524d88919	Sampled: true
- `17:05:01`   12-10 03:35 REPORT Duration: 300320.79 ms	Billed Duration: 300503 ms	Memory Size: 1024 MB	Max Memory Used: 110 MB	Init Duration: 181.86 ms	
XRAY TraceId: 1-6b1a1cbc-23805be74e48d2cc5907a36d	SegmentId: f81bd37a7d6978e0	Sampled: true
- `17:05:01`   12-11 03:33 REPORT Duration: 181991.62 ms	Billed Duration: 182164 ms	Memory Size: 1024 MB	Max Memory Used: 110 MB	Init Duration: 172.29 ms	
XRAY TraceId: 1-6b1b6e3c-34e1c8686574fd8c5303ae05	SegmentId: 042e2d9e0ffc17f7	Sampled: true
- `17:05:01`   12-05 03:30 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `17:05:01`   12-05 03:30 [ERROR] RuntimeError: GET https://registers.esma.europa.eu/solr/esma_registers_radar/select?q=entity_type%3Aradar+AND+ratingTypeSubtype%3A%2ASovereign%2A+AND+ratedObjectCode%3AISR+AND+timeHorizonDescr%3ALong%2A&fl=id%2CcraName%2CrespCraLeiName%2CissuerName%2CratingValueLabel%2ClastActionTypeLabel%2CratingStatusLabel%2ClocalForeignCurrencyCode%2CcountryCode%2CcountryName%2Ctimestamp%2CratingTypeSub
## justhodl-freight-pulse

- `17:05:02` settings: timeout 300s, memory 512 MB, last modified 2026-10-25T15:43:27.000+0000, state Successful
- `17:05:02` schedule justhodl-freight-pulse-daily: cron(2 14 * * ? *) ENABLED
- `17:05:02` output data/freight-pulse.json: 2026-12-11T14:02+00:00 (0.1 days old), 111735 bytes
- `17:05:05` runs started in 7 days: 7
- `17:05:05`   12-05 14:02 REPORT Duration: 8050.56 ms	Billed Duration: 8568 ms	Memory Size: 512 MB	Max Memory Used: 103 MB	Init Duration: 517.37 ms	
XRAY TraceId: 1-6b141969-1d525d3a3dd0fbb44e2bce52	SegmentId: fb7d55c3714daf2a	Sampled: true
- `17:05:05`   12-06 14:02 REPORT Duration: 8123.51 ms	Billed Duration: 8655 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 530.61 ms	
XRAY TraceId: 1-6b156ae9-0786a1dc3c7e12775537ffa1	SegmentId: d4fa078e56419c4c	Sampled: true
- `17:05:05`   12-07 14:02 REPORT Duration: 17577.85 ms	Billed Duration: 18113 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 535.12 ms	
XRAY TraceId: 1-6b16bc69-1c2f99f2152521e86b922b57	SegmentId: 739047588fce00ec	Sampled: true
- `17:05:05`   12-08 14:02 REPORT Duration: 12964.32 ms	Billed Duration: 13549 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 583.96 ms	
XRAY TraceId: 1-6b180de9-44b54bcc425c065a2ad56057	SegmentId: f96a7591ffd1c4f4	Sampled: true
- `17:05:05`   12-09 14:02 REPORT Duration: 8801.93 ms	Billed Duration: 9402 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 599.47 ms	
XRAY TraceId: 1-6b195f69-5d8eee4b280d655844ef37ba	SegmentId: 31c6fba3986d961a	Sampled: true
- `17:05:05`   12-10 14:02 REPORT Duration: 11686.03 ms	Billed Duration: 12219 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 532.87 ms	
XRAY TraceId: 1-6b1ab0e9-34afc56404e524326d0a8552	SegmentId: 89d3698302585afd	Sampled: true
- `17:05:05`   12-11 14:02 REPORT Duration: 10794.28 ms	Billed Duration: 11320 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 525.68 ms	
XRAY TraceId: 1-6b1c0269-2f9b16dc3ab2de8043e299b5	SegmentId: d47257e650ef1a6c	Sampled: true
- `17:05:05`   12-05 14:02 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
## justhodl-industry-case

- `17:05:05` settings: timeout 300s, memory 512 MB, last modified 2026-10-01T20:58:50.000+0000, state Successful
- `17:05:05` output data/industry-case.json: 2026-08-18T03:56+00:00 (115.5 days old), 345721 bytes
- `17:05:06` runs started in 7 days: 0
- `17:05:06` ✅ read-only probe finished
