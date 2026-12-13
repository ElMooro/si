# ops 7706 - signal genealogy live run after the cache fix

**Status:** success  
**Duration:** 447.0s  
**Finished:** 2026-12-13T19:18:49+00:00  

## Log
## portfolio snapshot run of 18:57 UTC

- `19:11:23` INIT_START Runtime Version: python:3.12.mainlinev2.v86 Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `19:11:23` START RequestId: f27e43a9-2873-4a4c-9fd4-3f394d2ef172 Version: 21
- `19:11:23` === PORTFOLIO SNAPSHOT · 2026-12-13T18:57:39.932977+00:00 ===
- `19:11:23` loaded: alpha=500 conf_S=0 conf_A=1 regime=0 sentiment=500
- `19:11:23` watchlist sync: +0 S +0 A -0 stale
- `19:11:23` positions=0 watchlist=1
- `19:11:23` prices fetched: 1/1
- `19:11:23` ✓ snapshot written · 1.49s
- `19:11:23` END RequestId: f27e43a9-2873-4a4c-9fd4-3f394d2ef172
- `19:11:23` REPORT RequestId: f27e43a9-2873-4a4c-9fd4-3f394d2ef172 Duration: 2282.44 ms Billed Duration: 2854 ms Memory Size: 512 MB Max Memory Used: 112 MB Init Duration: 571.05 ms 
XRAY TraceId: 1-6b1eeaa3-69ce76f9449e243f2bdc37a0 SegmentId: d9f89e62
## genealogy

- `19:11:23` deployed 2026-12-13T18:53:54.000+0000, /tmp 512 MB, memory 2048 MB
- `19:16:46` invoked at 2026-12-13T19:16:46
- `19:18:49` [ERROR] ValueError: complete_original_archive_required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 108, in run
    ref=publication.retain(storage,root/'calculated',proof,inventories,original_ref)
  File "/var/task/genealogy_n
- `19:18:49` REPORT RequestId: 13d9b4a0-5554-442d-9b89-72160cf1304d Duration: 358915.49 ms Billed Duration: 358916 ms Memory Size: 2048 MB Max Memory Used: 616 MB 
XRAY TraceId: 1-6b1eeaa3-47b733955f2656ca38161c99 SegmentId: 5c7fdbb5bab71041 Sampled: true
- `19:18:49` ✅ run finished
- `19:18:49` data/signal-genealogy-research/cache/chunks/9635157ced02fe782f271712af8fc1b43aa5e4c1f6b32d6a98e4223ceb2d234a.json 252202 bytes 0.27 h old
- `19:18:49` data/signal-genealogy-research/cache/chunks/a94141ab80ec4f11395cfb8dfc49df3c5872ad3406a0be213512817232bdd6c4.json 341423 bytes 0.27 h old
- `19:18:49` data/signal-genealogy-research/cache/chunks/d7dde2cd0011cc14dfc2923f9dfc5bb204cb6d1f275c7d3e4645494dac72aee3.json 72960 bytes 0.27 h old
- `19:18:49` data/signal-genealogy-research/cache/snapshots/b87b472bd74f44fa88d4f3ab9a3fed81e1b9b83d8629066f097f875cdfbe7ed4.json 2072370 bytes 0.27 h old
- `19:18:49` data/signal-genealogy-research/cache/snapshots/b8e13e994fe83269da1ed72bd9e3935a693b44dcf797cf24daa84221c9ae466d.json 2072370 bytes 0.15 h old
- `19:18:49` data/signal-genealogy-research/cache/snapshots/4f7611942c61e8751b7b3c257ce8614496a489f1d81b22e64feb2ee1b3cf413b.json 2072370 bytes 0.01 h old
