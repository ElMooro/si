# ops 9976 - paged logs, concurrency and run counts

**Status:** success  
**Duration:** 11.1s  
**Finished:** 2026-12-18T09:45:30+00:00  

## Log
## justhodl-global-flow-desk

- `09:45:19` reserved concurrency None
- `09:45:19` Invocations by day: 12-14=1, 12-15=1, 12-16=1, 12-17=1
- `09:45:20` Throttles by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:20` Errors by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:21` 14 matching lines over 3 pages
- `09:45:21` 12-16 23:38:11 [flow-map] by-date months 3, funds 5905, 1.5 s
- `09:45:21` 12-16 23:39:00 [flow-map] fund histories 5920, 50.2 s
- `09:45:21` 12-16 23:39:47 [flow-map] profiles 5830, 97.0 s
- `09:45:21` 12-16 23:39:48 [flow-map] issuer files 98, 98.2 s
- `09:45:21` 12-16 23:39:49 [flow-map] split record: 105 of 105 months read, 591 funds with a split
- `09:45:21` 12-16 23:40:06 [flow-map] {"version": "3.0.0", "as_of": "2026-12-09", "funds_current": 5785, "funds_late": 129, "assets_current_usd": 15884155690554.04, "segments": 23, "sectors": 12, "splits_taken_out": 83, "round_trips": 584, "provider_rows_differing": 537, "issuer_check": {"funds": 98, "same_day": 7, "next_day": 72, "no_match": 12, "too_few_days": 7}, "refused": ["newest reporting day 2026-12-09 is 7 days old
- `09:45:21` 12-16 23:40:06 REPORT RequestId: 5af8b382-3dc0-4c56-b244-c0b9a8666aa1	Duration: 152713.15 ms	Billed Duration: 153198 ms	Memory Size: 3008 MB	Max Memory Used: 1162 MB	Init Duration: 484.44 ms	 | XRAY TraceId: 1-6b2320bd-521ebadb70cbfd947ddfeb24	SegmentId: 3475ee463658b32c	Sampled: true
- `09:45:21` 12-17 23:38:10 [flow-map] by-date months 3, funds 5905, 1.5 s
- `09:45:21` 12-17 23:38:59 [flow-map] fund histories 5920, 50.4 s
- `09:45:21` 12-17 23:39:47 [flow-map] profiles 5830, 99.0 s
- `09:45:21` 12-17 23:39:48 [flow-map] issuer files 98, 100.0 s
- `09:45:21` 12-17 23:39:49 [flow-map] split record: 105 of 105 months read, 591 funds with a split
- `09:45:21` 12-17 23:40:07 [flow-map] {"version": "3.0.0", "as_of": "2026-12-09", "funds_current": 5785, "funds_late": 129, "assets_current_usd": 15884155690554.04, "segments": 23, "sectors": 12, "splits_taken_out": 83, "round_trips": 584, "provider_rows_differing": 537, "issuer_check": {"funds": 98, "same_day": 7, "next_day": 72, "no_match": 12, "too_few_days": 7}, "refused": ["newest reporting day 2026-12-09 is 8 days old
- `09:45:21` 12-17 23:40:07 REPORT RequestId: 41085074-8a0d-43b5-afd3-626a5a33ab77	Duration: 153976.95 ms	Billed Duration: 154486 ms	Memory Size: 3008 MB	Max Memory Used: 1206 MB	Init Duration: 508.99 ms	 | XRAY TraceId: 1-6b24723d-51e9038564ef10073b4f193b	SegmentId: 8b86ed7d98f8efda	Sampled: true
## justhodl-capital-inflows-countries

- `09:45:21` reserved concurrency None
- `09:45:21` Invocations by day: 12-14=1, 12-15=1, 12-16=1, 12-17=1
- `09:45:22` Throttles by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:22` Errors by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:23` 4 matching lines over 3 pages
- `09:45:23` 12-16 23:41:49 UNCHANGED {"changed": false, "as_of": "2026-10-01", "countries": 81, "sha256": "766bb4922cc03a37", "seconds": 0.2}
- `09:45:23` 12-16 23:41:49 REPORT RequestId: ec6b2321-8c32-4f6b-ad12-079227a4abc0	Duration: 224.94 ms	Billed Duration: 740 ms	Memory Size: 1024 MB	Max Memory Used: 94 MB	Init Duration: 514.14 ms	 | XRAY TraceId: 1-6b2321bc-1539afcf43e43f4c37cdb0d2	SegmentId: 3566c30f7fc3d140	Sampled: true
- `09:45:23` 12-17 23:41:48 UNCHANGED {"changed": false, "as_of": "2026-10-01", "countries": 81, "sha256": "766bb4922cc03a37", "seconds": 0.2}
- `09:45:23` 12-17 23:41:48 REPORT RequestId: ec6b2473-0c32-4f6b-ad12-079227a4abc0	Duration: 221.06 ms	Billed Duration: 629 ms	Memory Size: 1024 MB	Max Memory Used: 94 MB	Init Duration: 407.68 ms	 | XRAY TraceId: 1-6b24733c-4d38f8f20b92c71e6321dada	SegmentId: 898f175c824a6a7f	Sampled: true
## justhodl-capital-inflows

- `09:45:23` reserved concurrency None
- `09:45:23` Invocations by day: 12-14=1, 12-15=1, 12-16=1, 12-17=1
- `09:45:23` Throttles by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:24` Errors by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:25` 2 matching lines over 3 pages
- `09:45:25` 12-16 23:21:23 REPORT RequestId: 405ed7ab-7731-4900-8053-9eaaf9f1a59b	Duration: 33504.34 ms	Billed Duration: 34023 ms	Memory Size: 1536 MB	Max Memory Used: 613 MB	Init Duration: 518.03 ms	 | XRAY TraceId: 1-6b231cd1-511b0659568452dc577d0a44	SegmentId: 76f72546e4a10415	Sampled: true
- `09:45:25` 12-17 23:21:23 REPORT RequestId: 7c948466-0be5-4045-9dc7-101e9cd7737c	Duration: 33748.89 ms	Billed Duration: 34267 ms	Memory Size: 1536 MB	Max Memory Used: 615 MB	Init Duration: 517.59 ms	 | XRAY TraceId: 1-6b246e51-7c5105c374fe7d773d21f52b	SegmentId: 59c9a90eed8d0dd3	Sampled: true
## justhodl-early-warning

- `09:45:25` reserved concurrency None
- `09:45:25` Invocations by day: 12-14=1, 12-15=1, 12-16=1, 12-17=1
- `09:45:25` Throttles by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:25` Errors by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:27` 8 matching lines over 3 pages
- `09:45:27` 12-17 04:30:59 [early-warning] china-fx: China's banks, 2026-11: bought $288.1bn of FX from clients and sold $234.9bn (net 53.2)
- `09:45:27` 12-17 04:30:59 [early-warning] reserves: Dollar share of allocated world FX reserves: 56.7% (2026-Q2), -0.24 points on the year
- `09:45:27` 12-17 04:31:03 [early-warning] machinery-orders: Japan machinery orders, 2026-10: core private 13.71% on the year (3 months), overseas 44.29%
- `09:45:27` 12-17 04:31:47 REPORT RequestId: 986b2365-4882-4af6-8f18-79fce1337efa	Duration: 62262.95 ms	Billed Duration: 62466 ms	Memory Size: 1024 MB	Max Memory Used: 150 MB	Init Duration: 202.30 ms	 | XRAY TraceId: 1-6b236575-408fcfb52595745b6d5ec7c3	SegmentId: dce29efa1f76db03	Sampled: true
- `09:45:27` 12-18 04:30:58 [early-warning] china-fx: China's banks, 2026-11: bought $288.1bn of FX from clients and sold $234.9bn (net 53.2)
- `09:45:27` 12-18 04:30:59 [early-warning] reserves: Dollar share of allocated world FX reserves: 56.7% (2026-Q2), -0.24 points on the year
- `09:45:27` 12-18 04:31:03 [early-warning] machinery-orders: Japan machinery orders, 2026-10: core private 13.71% on the year (3 months), overseas 44.29%
- `09:45:27` 12-18 04:31:22 REPORT RequestId: 986b24b6-c882-4af6-8f18-79fce1337efa	Duration: 36561.68 ms	Billed Duration: 36734 ms	Memory Size: 1024 MB	Max Memory Used: 150 MB	Init Duration: 172.18 ms	 | XRAY TraceId: 1-6b24b6f5-5e5eb9fe676e59c8267078fc	SegmentId: 08469da066fea504	Sampled: true
## justhodl-world-data

- `09:45:27` reserved concurrency None
- `09:45:27` Invocations by day: 12-14=1, 12-15=1, 12-16=1, 12-17=1
- `09:45:27` Throttles by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:28` Errors by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:29` 4 matching lines over 3 pages
- `09:45:29` 12-17 04:40:43 UNCHANGED {"version": "1.0.0", "bank_indicators": 29468, "waiting": 0, "converted": 0, "left": 0, "empty": 0, "errors": 0, "to_try_again": 0, "imf": {"read": false}, "indexed": 28041, "wb_indexed": 27997, "imf_indexed": 44, "bytes_written": 0, "changed": false, "seconds": 0.6}
- `09:45:29` 12-17 04:40:43 REPORT RequestId: 296b2367-a0d8-4e47-988b-0d777a954b2a	Duration: 604.59 ms	Billed Duration: 1000 ms	Memory Size: 3008 MB	Max Memory Used: 153 MB	Init Duration: 394.98 ms	 | XRAY TraceId: 1-6b2367ca-2c2eaf770932e19c3f3cd5e1	SegmentId: 79bb4fb7bdff9889	Sampled: true
- `09:45:29` 12-18 04:40:43 UNCHANGED {"version": "1.0.0", "bank_indicators": 29468, "waiting": 0, "converted": 0, "left": 0, "empty": 0, "errors": 0, "to_try_again": 0, "imf": {"read": false}, "indexed": 28041, "wb_indexed": 27997, "imf_indexed": 44, "bytes_written": 0, "changed": false, "seconds": 0.6}
- `09:45:29` 12-18 04:40:43 REPORT RequestId: 296b24b9-20d8-4e47-988b-0d777a954b2a	Duration: 602.82 ms	Billed Duration: 1011 ms	Memory Size: 3008 MB	Max Memory Used: 153 MB	Init Duration: 407.74 ms	 | XRAY TraceId: 1-6b24b94a-3c24ad75674f334f1722a110	SegmentId: a37a1e460d1f73bf	Sampled: true
## justhodl-finra-agg

- `09:45:29` reserved concurrency None
- `09:45:29` Invocations by day: 12-14=1, 12-15=1, 12-16=1, 12-17=1
- `09:45:29` Throttles by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:29` Errors by day: 12-14=0, 12-15=0, 12-16=0, 12-17=0
- `09:45:30` 2 matching lines over 3 pages
- `09:45:30` 12-16 13:33:27 REPORT RequestId: 496b2291-2ce2-424b-8d76-7d4ea2570be3	Duration: 468841.62 ms	Billed Duration: 469178 ms	Memory Size: 3008 MB	Max Memory Used: 103 MB	Init Duration: 335.63 ms	 | XRAY TraceId: 1-6b229152-1abef6773834fd5d128d9571	SegmentId: 4a6c85a68e660ed1	Sampled: true
- `09:45:30` 12-17 13:25:39 REPORT RequestId: 496b23e2-ace2-424b-8d76-7d4ea2570be3	Duration: 600.33 ms	Billed Duration: 965 ms	Memory Size: 3008 MB	Max Memory Used: 93 MB	Init Duration: 363.87 ms	 | XRAY TraceId: 1-6b23e2d2-252e0d7541b78f71564b2cbb	SegmentId: 94ae87907f0b1a0f	Sampled: true
