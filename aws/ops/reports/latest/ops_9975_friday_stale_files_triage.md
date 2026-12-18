# ops 9975 - engines that ran clean but left files unwritten

**Status:** success  
**Duration:** 6.5s  
**Finished:** 2026-12-18T09:43:44+00:00  

## Log
## justhodl-global-flow-desk

- `09:43:38` timeout 900 memory 3008 last modified 2026-11-26T04:47:12.000+0000
- `09:43:38` data/global-flow-map.json written 2026-12-15 23:40:13+00:00 size 189989 own {"as_of": "2026-12-09", "generated_at": "2026-12-15T23:38:10.178675+00:00", "version": "3.0.0"}
- `09:43:38` data/global-flow-map-funds.json written 2026-12-15 23:40:13+00:00 size 484567 own {"as_of": "2026-12-09", "generated_at": "2026-12-15T23:38:10.178675+00:00", "version": "3.0.0"}
- `09:43:39` data/global-flow-desk.json written 2026-12-17 23:38:09+00:00 size 464114 own {"generated_at": "2026-12-17T23:37:35.075792+00:00", "version": "2.0.0"}
- `09:43:39` 12-15 23:38:11 [flow-map] by-date months 3, funds 5905, 1.5 s
- `09:43:39` 12-15 23:39:02 [flow-map] fund histories 5920, 52.4 s
- `09:43:39` 12-15 23:39:50 [flow-map] profiles 5830, 100.6 s
- `09:43:39` 12-15 23:39:51 [flow-map] issuer files 98, 101.6 s
- `09:43:39` 12-15 23:39:52 [flow-map] split record: 105 of 105 months read, 591 funds with a split
- `09:43:39` 12-15 23:40:12 [flow-map] {"version": "3.0.0", "as_of": "2026-12-09", "funds_current": 5785, "funds_late": 129, "assets_current_usd": 15884155690554.04, "segments": 23, "sectors": 12, "splits_taken_out": 83, "round_trips": 584, "provider_rows_differing": 537, "issuer_check": {"funds": 98, "same_day": 7, "next_day": 72, "no_match": 12, "too_few_days": 7}, "refused": [], "dry_run": false, "seconds": 122.7, "publis
- `09:43:39` 12-15 23:40:13 REPORT RequestId: 8460cd32-16b3-4ce8-a7cd-5ed2d82859c8	Duration: 159174.21 ms	Billed Duration: 159680 ms	Memory Size: 3008 MB	Max Memory Used: 1129 MB	Init Duration: 505.17 ms	
XRAY TraceId: 1-6b21cf3d-6beca8256235392c7ca37404	SegmentId: 2c3b77edd36ac0da	Sampled: true
## justhodl-capital-inflows-countries

- `09:43:39` timeout 180 memory 1024 last modified 2026-11-29T20:35:24.000+0000
- `09:43:39` data/capital-inflows-countries.json written 2026-12-15 23:41:54+00:00 size 338301 own {"as_of": "2026-10-01", "generated_at": "2026-12-15T23:41:48+00:00", "version": "1.0.0"}
- `09:43:40` 12-15 23:41:53 DONE {"version": "1.0.0", "as_of": "2026-10-01", "countries": 81, "current": 81, "late": 0, "groups": 36, "unmapped": [], "series_in_file": 4260, "series_read": 1609, "grand_total": -29078.0, "matches_research": true, "changed": true, "seconds": 4.8, "bytes": 338301}
- `09:43:40` 12-15 23:41:53 REPORT RequestId: ec6b21d0-0c32-4f6b-ad12-079227a4abc0	Duration: 4909.72 ms	Billed Duration: 5389 ms	Memory Size: 1024 MB	Max Memory Used: 350 MB	Init Duration: 478.94 ms	
XRAY TraceId: 1-6b21d03c-289293e507cc4ae62c9fba81	SegmentId: d8f9100baefb97e6	Sampled: true
## justhodl-capital-inflows

- `09:43:40` timeout 300 memory 1536 last modified 2026-09-29T03:41:02.000+0000
- `09:43:41` 12-15 23:21:23 REPORT RequestId: d882da14-31a5-49e3-ac62-2973555e1d59	Duration: 33646.12 ms	Billed Duration: 34289 ms	Memory Size: 1536 MB	Max Memory Used: 615 MB	Init Duration: 642.75 ms	
XRAY TraceId: 1-6b21cb51-60cc84386eca6d4962346a64	SegmentId: cac217bb3e0e93bf	Sampled: true
## justhodl-early-warning

- `09:43:41` timeout 900 memory 1024 last modified 2026-12-14T00:25:13.000+0000
- `09:43:41` data/early-warning/china-fx.json written 2026-12-16 04:31:20+00:00 size 3467 own {"as_of": "2026-11", "generated_at": "2026-12-16T04:30:46Z", "version": "1.2.0"}
- `09:43:41` data/early-warning/reserves.json written 2026-12-16 04:31:20+00:00 size 2185 own {"as_of": "2026-Q2", "generated_at": "2026-12-16T04:30:46Z", "version": "1.2.0"}
- `09:43:41` data/early-warning/machinery-orders.json written 2026-12-16 04:31:30+00:00 size 6089 own {"as_of": "2026-10", "generated_at": "2026-12-16T04:30:46Z", "version": "1.2.0"}
- `09:43:41` data/early-warning.json written 2026-12-18 04:31:23+00:00 size 8136 own {"generated_at": "2026-12-18T04:30:46Z", "version": "1.2.0"}
- `09:43:42` 12-16 04:31:19 [early-warning] china-fx: China's banks, 2026-11: bought $288.1bn of FX from clients and sold $234.9bn (net 53.2)
- `09:43:42` 12-16 04:31:19 [early-warning] reserves: Dollar share of allocated world FX reserves: 56.7% (2026-Q2), -0.24 points on the year
- `09:43:42` 12-16 04:31:29 [early-warning] machinery-orders: Japan machinery orders, 2026-10: core private 13.71% on the year (3 months), overseas 44.29%
- `09:43:42` 12-16 04:32:10 REPORT RequestId: 986b2213-c882-4af6-8f18-79fce1337efa	Duration: 85387.75 ms	Billed Duration: 85565 ms	Memory Size: 1024 MB	Max Memory Used: 151 MB	Init Duration: 177.19 ms	
XRAY TraceId: 1-6b2213f5-6bc92118598d65263bbf5175	SegmentId: 13f8ce1e821eb099	Sampled: true
## justhodl-world-data

- `09:43:42` timeout 900 memory 3008 last modified 2026-11-29T21:30:42.000+0000
- `09:43:42` data/world-data/index.json written 2026-12-16 04:40:48+00:00 size 5163 own {"generated_at": "2026-12-16T04:40:42+00:00", "version": "1.0.0"}
- `09:43:42` data/world-data/list.json written 2026-12-16 04:40:48+00:00 size 443347 own {"generated_at": "2026-12-16T04:40:42+00:00"}
- `09:43:43` 12-16 04:40:48 DONE {"version": "1.0.0", "bank_indicators": 29468, "waiting": 0, "converted": 0, "left": 0, "empty": 0, "errors": 0, "to_try_again": 0, "imf": {"read": true, "indicators": 44, "skipped": 101, "published": "2026-10-13", "flow": "IMF.RES:WEO(9.0.0)"}, "indexed": 28041, "wb_indexed": 27997, "imf_indexed": 44, "bytes_written": 1776937, "changed": true, "seconds": 4.6}
- `09:43:43` 12-16 04:40:48 REPORT RequestId: 296b2216-20d8-4e47-988b-0d777a954b2a	Duration: 5196.68 ms	Billed Duration: 5718 ms	Memory Size: 3008 MB	Max Memory Used: 237 MB	Init Duration: 520.90 ms	
XRAY TraceId: 1-6b22164a-59f0f45c3c11a82f77e4398a	SegmentId: 56594d97e18b48cd	Sampled: true
## justhodl-finra-agg

- `09:43:43` timeout 900 memory 3008 last modified 2026-12-13T03:48:13.000+0000
- `09:43:43` data/finra-agg.json written 2026-12-16 13:33:28+00:00 size 3355 own {"version": "1.0.1"}
- `09:43:44` 12-16 13:33:27 REPORT RequestId: 496b2291-2ce2-424b-8d76-7d4ea2570be3	Duration: 468841.62 ms	Billed Duration: 469178 ms	Memory Size: 3008 MB	Max Memory Used: 103 MB	Init Duration: 335.63 ms	
XRAY TraceId: 1-6b229152-1abef6773834fd5d128d9571	SegmentId: 4a6c85a68e660ed1	Sampled: true
