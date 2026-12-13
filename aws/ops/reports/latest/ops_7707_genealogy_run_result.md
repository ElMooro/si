# ops 7707 - signal genealogy run on the new cache (read only)

**Status:** success  
**Duration:** 62.3s  
**Finished:** 2026-12-13T19:23:29+00:00  

## Log
- `19:22:27` 19:16:46 INIT_START Runtime Version: python:3.12.mainlinev2.v86 Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `19:22:27` 19:16:46 START RequestId: d5cbd694-da48-436c-811b-623b9c62980b Version: $LATEST
- `19:22:27` 19:18:23 [ERROR] ValueError: complete_original_archive_required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 108, in run
    ref=publication.retain(storage,root/'calculated',proof,inventories,original_ref)
  File "/var/task/genealogy_n
- `19:22:27` 19:18:23 END RequestId: 13d9b4a0-5554-442d-9b89-72160cf1304d
- `19:22:27` 19:18:23 REPORT RequestId: 13d9b4a0-5554-442d-9b89-72160cf1304d Duration: 358915.49 ms Billed Duration: 358916 ms Memory Size: 2048 MB Max Memory Used: 616 MB 
XRAY TraceId: 1-6b1eeaa3-47b733955f2656ca38161c99 SegmentId: 5c7fdbb5bab71041 Sampled: true
- `19:23:28` 19:23:17 END RequestId: d5cbd694-da48-436c-811b-623b9c62980b
- `19:23:28` 19:23:17 REPORT RequestId: d5cbd694-da48-436c-811b-623b9c62980b Duration: 390747.33 ms Billed Duration: 390965 ms Memory Size: 2048 MB Max Memory Used: 735 MB Init Duration: 217.65 ms 
XRAY TraceId: 1-6b1eef1e-753113873647a0265c57ccb2 SegmentId: 1ddfaba10f165117 Sampled: true
- `19:23:28` ✅ run finished
- `19:23:29` data/signal-genealogy-research/artifacts/b9b622809036e9c81322dea2ea92a50b5c2ddc1c04d25c96634d03b7b9aa0a03.json 154634 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/artifacts/cebb75f93c44a6ea0164dc4bbda04cafbb8149d29a5f54d0a298038d0e3bfe6f.json 23881637 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/compilers/0b6ba9f843994346b9698c92ab131ed045512bcd5e2a0e15a415724da8c5bd67.py 10290 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/compilers/3b67f154a3cdb5d793fa2590df46325adb260d0d28b5e8ee46d575f8a564b992.py 13576 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/compilers/a556a7400c42ad2d878287b01ed4959f6d46f228f84e71de2e580e5a9d5f4f52.py 10229 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/compilers/d1f112c087a517c5da948d20620c892510e519ff4fe64b4df186fd12d7377f15.py 11784 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/runs/681da5b84427b4ef6fe8d1b55a00b084e2b553fa1e6c5016e06ea1c3527ead9a.json 1586284 bytes 0.04 h old
- `19:23:29` data/signal-genealogy-research/current.json 154851 bytes 0.00 h old
