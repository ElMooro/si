# ops 7761 - bank funding and earnings calendar, live runs

**Status:** success  
**Duration:** 14.8s  
**Finished:** 2026-12-14T00:27:09+00:00  

## Data

| bank_funding_ok | beat_league | bf_as_of | early_warning_seconds | earnings_seconds | function_error | generated | n_sp500 | n_upcoming | overview_generated | problem | reporters | v | window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 6.5 |  | None |  |  |  |  |  |  |  |  |
| True |  | 2026-Q3 |  |  |  |  |  |  | 2026-12-14T00:26:56Z | None |  |  |  |
|  |  |  |  | 7.4 | None |  |  |  |  |  |  |  |  |
|  | 250 |  |  |  |  | 2026-12-14T00:27:02.931815+00:00 | 0 | 316 |  |  | 2427 | 1.3.0 | 2026-12-14..2026-12-27 |

## Log
- `00:26:55` ✅ justhodl-early-warning carries VERSION = "1.2.0"
- `00:26:55` ✅ justhodl-earnings carries VERSION = "1.3.0"
- `00:27:02` START RequestId: 9b6db14e-0404-4d20-bdfb-b009cff1a411 Version: $LATEST
- `00:27:02` [early-warning] bank-funding: US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)
- `00:27:02` [early-warning] {"waiting": [], "ok": true, "engine": "justhodl-early-warning", "version": "1.2.0", "dry_run": false, "at": "2026-12-14T00:26:56Z", "sections_ok": 1, "sections": 1, "flags": {"alert": 0, "warn": 2, "boom": 5}, "problems": [], "requests": 4, "written": 2, "seconds": 5.6}
- `00:27:02` END RequestId: 9b6db14e-0404-4d20-bdfb-b009cff1a411
- `00:27:02` REPORT RequestId: 9b6db14e-0404-4d20-bdfb-b009cff1a411	Duration: 6173.99 ms	Billed Duration: 6349 ms	Memory Size: 1024 MB	Max Memory Used: 94 MB	Init Duration: 174.58 ms	
- `00:27:02` XRAY TraceId: 1-6b1f37cf-6004ea2e679f47a353e66b17	SegmentId: 83f9fe35e9e591e1	Sampled: true	
- `00:27:02` headline: US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)
- `00:27:02` ✅ bank-funding section read fresh
- `00:27:09` START RequestId: 5af73b30-68e7-41b9-bc94-e6c1bc8a0bb6 Version: $LATEST
- `00:27:09` [fmp-bankfirst] earning-call-transcript: 25 consecutive misses - live for the rest of this invocation
- `00:27:09` END RequestId: 5af73b30-68e7-41b9-bc94-e6c1bc8a0bb6
- `00:27:09` REPORT RequestId: 5af73b30-68e7-41b9-bc94-e6c1bc8a0bb6	Duration: 6616.57 ms	Billed Duration: 7165 ms	Memory Size: 512 MB	Max Memory Used: 105 MB	Init Duration: 547.59 ms	
- `00:27:09` XRAY TraceId: 1-6b1f37d6-3b648b29517aef9653e16f78	SegmentId: e63a5277af208736	Sampled: true	
- `00:27:09` 2026-12-17 MU AMC sp500=False mcap_b=858.86 eps_e=38.29
- `00:27:09` 2026-12-14 ORCL AMC sp500=False mcap_b=302.22 eps_e=1.89
- `00:27:09` 2026-12-17 ACN BMO sp500=False mcap_b=141.14 eps_e=3.94
- `00:27:09` 2026-12-17 CTAS BMO sp500=False mcap_b=88.58 eps_e=1.37
- `00:27:09` 2026-12-17 NKE AMC sp500=False mcap_b=50.74 eps_e=0.3854
- `00:27:09` 2026-12-15 HEI AMC sp500=False mcap_b=50.7 eps_e=1.65
- `00:27:09` 2026-12-18 CCL BMO sp500=False mcap_b=39.61 eps_e=0.2214
- `00:27:09` 2026-12-22 PAYX BMO sp500=False mcap_b=39.38 eps_e=1.27
- `00:27:09` 2026-12-18 DRI BMO sp500=False mcap_b=26.24 eps_e=2.26
- `00:27:09` 2026-12-16 JBL BMO sp500=False mcap_b=23.99 eps_e=4.05
- `00:27:09` 2026-12-15 NDSN AMC sp500=False mcap_b=18.16 eps_e=3.46
- `00:27:09` 2026-12-16 LEN AMC sp500=False mcap_b=18.06 eps_e=1.42
- `00:27:09` 2026-12-17 GIS BMO sp500=False mcap_b=16.86 eps_e=0.936
- `00:27:09` 2026-12-17 FDS BMO sp500=False mcap_b=10.86 eps_e=5.01
- `00:27:09` 2026-12-16 TTC BMO sp500=False mcap_b=9.65 eps_e=0.977
- `00:27:09` by day: {"2026-12-14": 144, "2026-12-15": 19, "2026-12-16": 28, "2026-12-17": 52, "2026-12-18": 19, "2026-12-21": 15, "2026-12-22": 20, "2026-12-23": 13, "2026-12-24": 3, "2026-12-25": 3}
- `00:27:09` ✅ earnings.json lists 316 upcoming reporters
