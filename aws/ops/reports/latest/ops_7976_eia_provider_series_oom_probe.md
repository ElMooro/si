# ops 7976 - eia-series and provider-series memory probe

**Status:** success  
**Duration:** 33.2s  
**Finished:** 2026-12-15T09:50:14+00:00  

## Log
- `09:49:41` account settings: {"TotalCodeSize": 322122547200, "CodeSizeUnzipped": 262144000, "CodeSizeZipped": 52428800, "ConcurrentExecutions": 1000, "UnreservedConcurrentExecutions": 654}
- `09:49:41` justhodl-eia-series memory=3008 timeout=900 ephemeral=512 modified=2026-12-13T01:11:18.000+0000
- `09:49:41` 12-12 23:24 Duration: 680481.91 ms | Max Memory Used: 768 MB
- `09:49:41` 12-12 23:26 Duration: 682093.60 ms | Max Memory Used: 972 MB
- `09:49:41` 12-12 23:40 Duration: 234960.79 ms | Max Memory Used: 3008 MB | Status: error | Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1dda9c-48f67054650e25ab5a32d30a
- `09:49:41` 12-12 23:41 Duration: 644.76 ms | Max Memory Used: 93 MB
- `09:49:41` 12-13 02:08 Duration: 21169.79 ms | Max Memory Used: 3008 MB | Status: error | Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1dfe04-71eab0514c95b00913c539c1
- `09:49:41` 12-13 02:09 Duration: 689.72 ms | Max Memory Used: 93 MB
- `09:49:42` 12-13 23:16 Duration: 52020.68 ms | Max Memory Used: 3008 MB | Status: error | Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1f2713-3446ef1742cbdd3e0f2fb7fe
- `09:49:42` 12-13 23:17 Duration: 809.99 ms | Max Memory Used: 93 MB
- `09:49:42` 12-14 23:16 Duration: 47655.17 ms | Max Memory Used: 3008 MB | Status: error | Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b207893-595b76eb152ebc846b5a3844
- `09:49:42` 12-14 23:17 Duration: 671.00 ms | Max Memory Used: 93 MB
- `09:49:43` ERR 12-12 23:40:55 REPORT RequestId: eac0230e-2417-4283-a91b-7f7cb1f1ab2c	Duration: 234960.79 ms	Billed Duration: 235492 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 530.50 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1dda9c-48f67054650e25ab5a32d30a	SegmentId: b0cc7a324adb1fb1	Sampled: true
- `09:49:43` ERR 12-13 02:08:26 REPORT RequestId: 090b6973-2fc9-47b2-afa1-b9c8a20649cf	Duration: 21169.79 ms	Billed Duration: 21699 ms	Memory Size: 3008 MB	Max Memory Used: 3008 MB	Init Duration: 529.06 ms	Status: error	Error Type: Runtime.OutOfMemory
XRAY TraceId: 1-6b1dfe04-71eab0514c95b00913c539c1	SegmentId: c6fe974976fa122a	Sampled: true
- `09:49:43` justhodl-provider-series memory=3008 timeout=900 ephemeral=512 modified=2026-12-13T05:10:28.000+0000
- `09:49:44` 12-12 23:32 Duration: 19794.76 ms | Max Memory Used: 335 MB
- `09:49:44` 12-12 23:45 Duration: 658.08 ms | Max Memory Used: 93 MB
- `09:49:44` 12-13 02:12 Duration: 264350.84 ms | Max Memory Used: 996 MB
- `09:49:44` 12-13 02:34 Duration: 12015.31 ms | Max Memory Used: 417 MB
- `09:49:44` 12-13 03:03 Duration: 4617.02 ms | Max Memory Used: 371 MB
- `09:49:44` 12-13 03:21 Duration: 4087.17 ms | Max Memory Used: 360 MB
- `09:49:44` 12-13 03:31 Duration: 5232.30 ms | Max Memory Used: 354 MB
- `09:49:44` 12-13 04:23 Duration: 134230.93 ms | Max Memory Used: 927 MB
- `09:49:44` 12-13 04:40 Duration: 28394.86 ms | Max Memory Used: 579 MB
- `09:49:44` 12-13 04:54 Duration: 92188.70 ms | Max Memory Used: 951 MB
- `09:49:45` 12-13 05:13 Duration: 64498.96 ms | Max Memory Used: 1243 MB
- `09:49:45` 12-13 05:29 Duration: 67399.02 ms | Max Memory Used: 1973 MB
- `09:49:46` 12-13 06:20 Duration: 68591.68 ms | Max Memory Used: 1975 MB
- `09:49:46` 12-13 23:49 Duration: 255304.83 ms | Max Memory Used: 2737 MB
- `09:49:46` 12-15 00:00 Duration: 900000.00 ms | Max Memory Used: 3008 MB | Status: timeout
XRAY TraceId: 1-6b207f9e-58747ba061fac4894d75a9a1
- `09:49:46` 12-15 00:16 Duration: 900000.00 ms | Max Memory Used: 3008 MB | Status: timeout
XRAY TraceId: 1-6b207f9e-58747ba061fac4894d75a9a1
- `09:49:46` 12-15 00:33 Duration: 900000.00 ms | Max Memory Used: 3007 MB | Status: timeout
XRAY TraceId: 1-6b207f9e-58747ba061fac4894d75a9a1
## eia-series state and outputs

- `09:49:47` state updated_at=2026-12-12T23:26:53.833807+00:00 lease_until=1797291092.3722544 search_due=None routes=232
- `09:49:47` by status: {'built': 209, 'building': 2, 'downloading': 17, 'files only': 4}
- `09:49:47`   /coal/shipments/by-mine-by-plant status=built series=133145 n=2 k=1 passes=[0] last_pass_s=7.9 built_at=2026-12-12T23:24:36.027430+00:00
- `09:49:47`   /coal/shipments/receipts status=built series=131036 n=2 k=1 passes=[0] last_pass_s=10.5 built_at=2026-12-12T23:23:41.862502+00:00
- `09:49:47`   /coal/mine-production status=built series=43618 n=2 k=1 passes=[0] last_pass_s=4.2 built_at=2026-12-12T23:24:01.062814+00:00
- `09:49:47`   /ieo/2023 status=built series=24841 n=4 k=1 passes=[0] last_pass_s=11.8 built_at=2026-12-12T23:38:09.397912+00:00
- `09:49:47`   /aeo/2014-er status=built series=23714 n=3 k=1 passes=[0] last_pass_s=10.8 built_at=2026-12-12T23:37:57.232092+00:00
- `09:49:47`   /petroleum/move/expcp status=built series=20085 n=4 k=1 passes=[0] last_pass_s=13.2 built_at=2026-12-12T23:39:21.360550+00:00
- `09:49:47`   /crude-oil-imports status=built series=16550 n=3 k=1 passes=[0] last_pass_s=9.0 built_at=2026-12-12T23:37:29.812993+00:00
- `09:49:47`   /coal/shipments/plant-aggregates status=built series=15543 n=1 k=1 passes=[0] last_pass_s=1.2 built_at=2026-12-12T23:20:23.240077+00:00
- `09:49:47`   /petroleum/move/impcp status=built series=10827 n=4 k=1 passes=[0] last_pass_s=11.6 built_at=2026-12-12T23:38:57.997867+00:00
- `09:49:47`   /coal/shipments/mine-aggregates status=built series=10504 n=1 k=1 passes=[0] last_pass_s=0.7 built_at=2026-12-12T23:19:14.009395+00:00
- `09:49:47`   /petroleum/move/expc status=built series=9911 n=4 k=1 passes=[0] last_pass_s=11.3 built_at=2026-12-12T23:38:38.370928+00:00
- `09:49:47`   /ieo/2021 status=built series=9710 n=2 k=1 passes=[0] last_pass_s=5.6 built_at=2026-12-12T23:25:08.301120+00:00
- `09:49:47`   /coal/exports-imports-quantity-price status=built series=7087 n=1 k=1 passes=[0] last_pass_s=0.8 built_at=2026-12-12T23:18:49.043378+00:00
- `09:49:47`   /petroleum/move/neti status=built series=5433 n=2 k=1 passes=[0] last_pass_s=6.4 built_at=2026-12-12T23:25:59.064139+00:00
- `09:49:47`   /petroleum/move/impcus status=built series=4999 n=2 k=1 passes=[0] last_pass_s=5.7 built_at=2026-12-12T23:25:23.209781+00:00
- `09:49:47`   /ieo/2019 status=built series=3931 n=1 k=1 passes=[0] last_pass_s=2.4 built_at=2026-12-12T23:21:26.108750+00:00
- `09:49:47`   /co2-emissions/co2-emissions-and-carbon-coefficients status=built series=3672 n=1 k=1 passes=[0] last_pass_s=1.5 built_at=2026-12-12T23:21:03.520645+00:00
- `09:49:47`   /petroleum/pri/allmg status=built series=3670 n=8 k=1 passes=[0] last_pass_s=19.0 built_at=2026-12-12T23:40:14.530300+00:00
- `09:49:47`   /ieo/2017 status=built series=2909 n=1 k=1 passes=[0] last_pass_s=1.7 built_at=2026-12-12T23:20:43.164185+00:00
- `09:49:47`   /electricity/state-electricity-profiles/capability status=built series=2679 n=1 k=1 passes=[0] last_pass_s=0.9 built_at=2026-12-12T23:18:57.496966+00:00
- `09:49:47`   in work: /aeo/2015 {'status': 'building', 'reason': 'pass 0 of 1', 'n': 10, 'k': 1, 'passes_done': [], 'work_sig': '486:"e5492fc953474767a4b2f41c856dba9c"', 'sig': None}
- `09:49:47`   in work: /seds {'status': 'building', 'reason': 'pass 0 of 1', 'n': 11, 'k': 1, 'passes_done': [], 'work_sig': '515:"4231371fda321ba1f32d7db024e8e1b9"', 'sig': None}
- `09:49:47` leaves.json updated_at=2026-12-12T23:26:47.590140+00:00 version=1.0.0 series=433072 routes_built=191
- `09:49:47` list files=209 total=6.2 MB gz; biggest: coal_shipments_receipts.json.gz 1.8MB, coal_shipments_by-mine-by-plant.json.gz 1.5MB, coal_mine-production.json.gz 0.5MB, petroleum_move_expcp.json.gz 0.2MB, crude-oil-imports.json.gz 0.2MB, aeo_2014-er.json.gz 0.2MB, ieo_2023.json.gz 0.2MB, coal_shipments_plant-aggregates.json.gz 0.1MB, petroleum_move_impcp.json.gz 0.1MB, petroleum_move_expc.json.gz 0.1MB
- `09:49:48` data/library/eia/codes/ files=256 total=0.5 MB
- `09:49:48` data/library/eia/search.json.gz files=1 total=0.9 MB
- `09:49:48` data/library/eia/_work/ files=0 total=0.0 MB
- `09:49:48` bank biggest routes: /electricity/rto/fuel-type-data=28377994(dl), /electricity/rto/interchange-data=23594002(dl), /electricity/rto/region-data=19951227(dl), /aeo/2018=15055880(dl), /aeo/2014=11173950(dl), /aeo/2020=9896992(dl), /electricity/facility-fuel=9150269(dl), /aeo/2016=7045542(dl), /aeo/2023=6697025(dl), /electricity/rto/daily-fuel-type-data=5864246(dl), /electricity/rto/region-sub-ba-data=5713757(dl), /aeo/2022=5154600(dl)
- `09:50:11` holding every list at once: rows=553432 rss 61 MB -> 521 MB (24 s)
## provider-series state and inputs

- `09:50:12` state updated_at=2026-12-13T23:49:50.040877+00:00 lease_until=1797294877.8682315
- `09:50:12`   fed-board status=built series=53673 shards=99 seconds=151.0 built_at=2026-12-13T02:12:10.737528+00:00 reason=
- `09:50:12`   boe status=built series=1517 shards=19 seconds=117.5 built_at=2026-12-14T23:48:06.811930+00:00 reason=
- `09:50:12`   snb status=built series=136121 shards=60 seconds=93.3 built_at=2026-12-13T23:49:42.295025+00:00 reason=
- `09:50:12`   cftc status=built series=51559 shards=104 seconds=87.5 built_at=2026-12-13T04:54:08.944110+00:00 reason=
- `09:50:12`   coinmetrics status=built series=11382 shards=65 seconds=52.9 built_at=2026-12-14T23:49:41.099802+00:00 reason=
- `09:50:12`   census-us status=built series=123277 shards=12 seconds=25.7 built_at=2026-12-14T23:48:33.607277+00:00 reason=
- `09:50:12`   bea status=built series=5772 shards=9 seconds=20.3 built_at=2026-12-13T02:08:26.688695+00:00 reason=
- `09:50:12`   eiopa status=built series=796 shards=1 seconds=18.5 built_at=2026-12-13T02:09:39.670749+00:00 reason=
- `09:50:12`   atlantafed status=built series=95 shards=1 seconds=17.9 built_at=2026-12-14T23:45:53.025935+00:00 reason=
- `09:50:12`   bcb status=built series=3538 shards=4 seconds=15.5 built_at=2026-12-14T23:46:09.124528+00:00 reason=
- `09:50:12`   cl-datos status=built series=95 shards=1 seconds=14.8 built_at=2026-12-13T02:09:09.385403+00:00 reason=
- `09:50:12`   cmc status=built series=25 shards=1 seconds=13.0 built_at=2026-12-14T23:48:47.877993+00:00 reason=
- `09:50:12`   nyfed-research status=built series=2643 shards=2 seconds=10.4 built_at=2026-12-14T23:50:08.000372+00:00 reason=
- `09:50:12`   dol status=built series=477 shards=7 seconds=8.7 built_at=2026-12-13T02:09:19.836909+00:00 reason=
- `09:50:12`   sec-midas status=built series=491 shards=10 seconds=8.1 built_at=2026-12-13T05:12:55.815100+00:00 reason=
- `09:50:12` not built: {"sentiment-surveys": "the stored files hold no series this reader could open"}
- `09:50:12` coinmetrics index: {"engine": "justhodl-coinmetrics", "version": "1.0.0", "provider": "coinmetrics", "generated_at": "2026-12-14T12:30:32+00:00", "source": "Coin Metrics community API (community-api.coinmetrics.io)", "link": "https://coinmetrics.io/community-network-data/", "license": "CC BY-NC 4.0 (Coin Metrics community data)", "coins": 1900, "series": 11382, "points": 9636835, "metrics": {"AdrActCnt": {"name": "Addresses, active, count", "unit": "Addresses", "category": "Addresses", "description": "The sum count of unique addresses that were active in the network (either as a recipient or originator of a ledg
- `09:50:12` coinmetrics files=1909 total=147.2 MB gz; _state.json 0.0MB 12-14 12:30, 0g.json.gz 0.0MB 12-14 12:27, 1000sats.json.gz 0.0MB 12-14 12:28, 1inch.json.gz 0.2MB 12-14 12:26, 2z.json.gz 0.0MB 12-14 12:27, 4.json.gz 0.0MB 12-14 12:28, 4stock.json.gz 0.0MB 12-14 12:28, a.json.gz 0.0MB 12-14 12:27, a2z.json.gz 0.0MB 12-14 12:27, a8.json.gz 0.0MB 12-14 12:27, aalon.json.gz 0.0MB 12-14 12:28, aaplon.json.gz 0.0MB 12-14 12:28, aaplx.json.gz 0.0MB 12-14 12:27, aaplx_eth.json.gz 0.0MB 12-14 12:28, aaplx_sol.json.gz 0.0MB 12-14 12:28, aave.json.gz 0.2MB 12-14 12:26, ab.json.gz 0.0MB 12-14 12:27, abbvx.json.gz 0.0MB 12-14 12:28, abbvx_eth.json.gz 0.0MB 12-14 12:28, abnbon.json.gz 0.0MB 12-14 12:28, abt.json.gz 0.0MB 12-14 12:27, abton.json.gz 0.0MB 12-14 12:28, abtx.json.gz 0.0MB 12-14 12:28, abtx_eth.json.gz 0.0MB 12-14 12:28, abtx_sol.json.gz 0.0MB 12-14 12:28, aca.json.gz 0.0MB 12-14 12:26, ace_fusionist.json.gz 0.0MB 12-14 12:27, ach.json.gz 0.1MB 12-14 12:26, achron.json.gz 0.0MB 12-14 12:28, acm.json.gz 0.0MB 12-14 12:27, acn.json.gz 0.0MB 12-14 12:28, acnon.json.gz 0.0MB 12-14 12:28, acnx.json.gz 0.0MB 12-14 12:28, acnx_eth.json.gz 0.0MB 12-14 12:28, acs.json.gz 0.0MB 12-14 12:27, act.json.gz 0.0MB 12-14 12:27, acu.json.gz 0.0MB 12-14 12:28, acx.json.gz 0.0MB 12-14 12:27, ada.json.gz 0.4MB 12-14 12:25, adbeon.json.gz 0.0MB 12-14 12:28
- `09:50:12` occ files=3 total=4.2 MB
- `09:50:12` library/x biggest: cftc files=105 83.0MB last=12-13 04:54, coinmetrics files=66 74.1MB last=12-14 23:49, snb files=61 67.7MB last=12-13 23:49, fed-board files=100 64.5MB last=12-13 02:12, boe files=20 33.0MB last=12-14 23:48, sec-midas files=11 10.5MB last=12-13 05:12, census-us files=13 9.3MB last=12-14 23:48, bea files=10 6.8MB last=12-13 02:08, risk files=6 5.9MB last=12-14 23:50, dol files=8 4.7MB last=12-13 02:09, nyfed files=7 4.0MB last=12-14 23:49, search.json.gz files=1 3.7MB last=12-13 23:49, occ files=5 3.2MB last=12-14 23:50, bcb files=5 2.8MB last=12-14 23:46, taiwan-revenue files=3 1.8MB last=12-13 02:12
- `09:50:13` part 0: gz 11.3 MB, series=483 points=1530498, rss 521 -> 521 MB
- `09:50:14` part 0 obs as JSON text: 39.7 MB
