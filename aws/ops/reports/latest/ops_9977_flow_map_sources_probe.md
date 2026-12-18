# ops 9977 - money map sources

**Status:** success  
**Duration:** 18.2s  
**Finished:** 2026-12-18T09:48:55+00:00  

## Log
## ETF Global by-date bank

- `09:48:37` 2026-10.json.gz 2026-11-26 03:58 1220440 B
- `09:48:37` 2026-11.json.gz 2026-12-01 19:59 1137839 B
- `09:48:37` 2026-12.json.gz 2026-12-10 21:27 405245 B
- `09:48:37` newest month rows 40202; by day (last 8): [('2026-12-01', 5735), ('2026-12-02', 5754), ('2026-12-03', 5758), ('2026-12-04', 5727), ('2026-12-07', 5712), ('2026-12-08', 5756), ('2026-12-09', 5760)]
- `09:48:37` row fields: ['composite_ticker', 'effective_date', 'fund_flow', 'nav', 'processed_date', 'shares_outstanding']
## Polygon bank state for the ETF Global datasets

- `09:48:37` etf-global-constituents: {"objects": 16853, "bytes": 10698184114, "cursor": 111, "lap": 3, "ok": 16966, "empty": 662, "fail": 120, "universe_size": 1139, "entities_last_run": 12, "entities_by_day": {"2026-11-29": 492, "2026-11-30": 468, "2026-12-01": 384, "2026-12-02": 84, "2026-12-03": 504, "2026-12-04": 360, "2026-12-05": 336, "2026-12-06": 444, "2026-12-07": 480, "2026-12-08": 540, "2026-12-09": 384, "2026-12-10": 408,
- `09:48:37` etf-global-fund-flows: {"objects": 26109, "bytes": 1365365783, "cursor": 793, "lap": 3, "ok": 51875, "empty": 264, "fail": 552, "universe_size": 1139, "entities_last_run": 0, "entities_by_day": {"2026-12-05": 0, "2026-12-06": 1032, "2026-12-07": 1440, "2026-12-08": 1956, "2026-12-09": 0, "2026-12-10": 360, "2026-12-11": 0, "2026-12-12": 0, "2026-12-13": 0, "2026-12-14": 0, "2026-12-15": 0, "2026-12-16": 0, "2026-12-17":
- `09:48:37` etf-global-fund-flows-by-date: {"objects": 25, "bytes": 14058255, "cursor": 0, "lap": 0, "ok": 223, "empty": 0, "fail": 0, "cursor_month": "2026-12"}
- `09:48:37` etf-global-profiles: {"objects": 56067, "bytes": 571379824, "cursor": 83, "lap": 7, "ok": 56095, "empty": 137, "fail": 72, "universe_size": 3517, "entities_last_run": 12, "entities_by_day": {"2026-11-29": 1680, "2026-11-30": 1332, "2026-12-01": 1116, "2026-12-02": 204, "2026-12-03": 1416, "2026-12-04": 948, "2026-12-05": 936, "2026-12-06": 1560, "2026-12-07": 1812, "2026-12-08": 1884, "2026-12-09": 1260, "2026-12-10":
- `09:48:37` state updated: 2026-12-18T09:48:13.773613+00:00
## Polygon bank logs about ETF Global since Dec 8

- `09:48:54` 480 lines
- `09:48:54` 12-16 17:36 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-16 17:36 START RequestId: b25e712a-907d-42d1-95f3-d213c9cd044f Version: $LATEST
- `09:48:54` 12-16 17:48 END RequestId: b25e712a-907d-42d1-95f3-d213c9cd044f
- `09:48:54` 12-16 17:48 REPORT RequestId: b25e712a-907d-42d1-95f3-d213c9cd044f	Duration: 765713.97 ms	Billed Duration: 766251 ms	Memory Size: 1536 MB	Max Memory Used: 165 MB	Init Duration: 536.55 ms	
XRAY TraceId: 1-6b22cc07-772fcba67439166a06147607	SegmentId: 8fcab6e9f9cc0077	Sampled: true
- `09:48:54` 12-16 18:02 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-16 18:02 START RequestId: eb4641f5-99a4-43d4-bfdf-929eaea380ee Version: $LATEST
- `09:48:54` 12-16 18:14 END RequestId: eb4641f5-99a4-43d4-bfdf-929eaea380ee
- `09:48:54` 12-16 18:14 REPORT RequestId: eb4641f5-99a4-43d4-bfdf-929eaea380ee	Duration: 767246.17 ms	Billed Duration: 767783 ms	Memory Size: 1536 MB	Max Memory Used: 165 MB	Init Duration: 536.01 ms	
XRAY TraceId: 1-6b22d21e-5e2fdfbc47f70cb32f4268f8	SegmentId: 6b72c3787ab9ac42	Sampled: true
- `09:48:54` 12-16 18:28 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-16 18:28 START RequestId: 73470e9a-0b9c-4906-a679-2536ce77f5ad Version: $LATEST
- `09:48:54` 12-16 18:41 END RequestId: 73470e9a-0b9c-4906-a679-2536ce77f5ad
- `09:48:54` 12-16 18:41 REPORT RequestId: 73470e9a-0b9c-4906-a679-2536ce77f5ad	Duration: 766841.94 ms	Billed Duration: 767557 ms	Memory Size: 1536 MB	Max Memory Used: 164 MB	Init Duration: 714.13 ms	
XRAY TraceId: 1-6b22d849-0d12f7c063b02408380db6c1	SegmentId: cddc3e6484ddc37f	Sampled: true
- `09:48:54` 12-16 22:41 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-16 22:41 START RequestId: 4c6b2313-7cd4-4408-81e7-46a84859716a Version: $LATEST
- `09:48:54` 12-16 22:54 END RequestId: 4c6b2313-7cd4-4408-81e7-46a84859716a
- `09:48:54` 12-16 22:54 REPORT RequestId: 4c6b2313-7cd4-4408-81e7-46a84859716a	Duration: 765008.04 ms	Billed Duration: 765504 ms	Memory Size: 1536 MB	Max Memory Used: 165 MB	Init Duration: 495.35 ms	
XRAY TraceId: 1-6b2313a9-12b580f075c5da865415c943	SegmentId: 8aba3b050c5fd9ae	Sampled: true
- `09:48:54` 12-17 08:49 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-17 08:49 START RequestId: d3bcd6eb-4fc1-4852-bdb2-322b99263402 Version: $LATEST
- `09:48:54` 12-17 09:02 END RequestId: d3bcd6eb-4fc1-4852-bdb2-322b99263402
- `09:48:54` 12-17 09:02 REPORT RequestId: d3bcd6eb-4fc1-4852-bdb2-322b99263402	Duration: 762596.87 ms	Billed Duration: 763090 ms	Memory Size: 1536 MB	Max Memory Used: 165 MB	Init Duration: 492.22 ms	
XRAY TraceId: 1-6b23a220-7002f7e10ec2e3a17f3cd8b1	SegmentId: 44a78520910ac0f1	Sampled: true
- `09:48:54` 12-17 09:15 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-17 09:15 START RequestId: bb9e8039-5d77-4cdf-9dc9-d7c6834c841d Version: $LATEST
- `09:48:54` 12-17 09:28 END RequestId: bb9e8039-5d77-4cdf-9dc9-d7c6834c841d
- `09:48:54` 12-17 09:28 REPORT RequestId: bb9e8039-5d77-4cdf-9dc9-d7c6834c841d	Duration: 764932.47 ms	Billed Duration: 765463 ms	Memory Size: 1536 MB	Max Memory Used: 165 MB	Init Duration: 530.14 ms	
XRAY TraceId: 1-6b23a83f-4907b0de303ebb153167733a	SegmentId: cf7f3f5e00bfd508	Sampled: true
- `09:48:54` 12-17 09:41 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-17 09:41 START RequestId: 3a345381-940b-4f23-92b2-03d1c2a04618 Version: $LATEST
- `09:48:54` 12-17 09:54 END RequestId: 3a345381-940b-4f23-92b2-03d1c2a04618
- `09:48:54` 12-17 09:54 REPORT RequestId: 3a345381-940b-4f23-92b2-03d1c2a04618	Duration: 763129.26 ms	Billed Duration: 763698 ms	Memory Size: 1536 MB	Max Memory Used: 166 MB	Init Duration: 568.38 ms	
XRAY TraceId: 1-6b23ae49-4fcf721878105d1b2e694c64	SegmentId: 7bb6aeaba09d10a5	Sampled: true
- `09:48:54` 12-17 10:07 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:48:54` 12-17 10:07 START RequestId: f9017455-7bc0-4d9a-8870-a7c8aeb5108a Version: $LATEST
## ETF universe and its ledgers

- `09:48:54` data/etf-universe.json: 2026-12-17 21:15 451283 B
- `09:48:54` data/etf-universe/funds.json: 2026-12-17 12:14 1452169 B
- `09:48:54` data/warm/etf-assets/ledger.json.gz: 2026-12-17 12:00 1026301 B
- `09:48:54` data/warm/etf-bank/ledger/ishares.json.gz: 2026-12-17 11:47 3009571 B
- `09:48:54` data/warm/etf-bank/ledger/ssga.json.gz: 2026-12-17 11:40 1168843 B
- `09:48:54` data/warm/etf-bank/ledger/invesco.json.gz: 2026-12-17 11:41 1543772 B
- `09:48:54` data/warm/etf-bank/ledger/proshares.json.gz: 2026-12-17 11:40 1073839 B
- `09:48:54` data/warm/etf-bank/ledger/direxion.json.gz: 2026-12-17 11:41 21151 B
- `09:48:54` data/warm/etf-bank/ledger/fmp.json.gz: 2026-12-17 11:41 691410 B
- `09:48:54` head: as_of 2026-12-16 generated 2026-12-17T21:12:31+00:00 version 1.3.1
- `09:48:54` sources: {"funds": {"copy": 3419, "etfg": 1274, "issuer": 1254, "fmp": 69}, "aum_usd": {"copy": 2914942743297, "issuer": 7450421671841, "fmp": 7682900599}, "holdings": {"FMP holdings file": 3989, "none": 133, "Direxion daily file": 138, "Innovator holdings file": 179, "iShares fund download": 482, "Global X full holdings file": 116, "ProShares daily holdings file": 160, "First Trust holdings page": 331, "VanEck holdings workbook": 92, "KraneShares holdings file": 26, "YieldMax holdings file": 62, "State 
- `09:48:55` funds doc keys ['as_of', 'columns', 'generated_at', 'rows', 'schema'], columns ['t', 'name', 'issuer', 'cls', 'cat', 'focus', 'region', 'lev', 'active', 'aum', 'nav', 'shares', 'as_of', 'src', 'current', 'w1', 'w5', 'w20', 'w60', 'p5', 'p20', 'run', 'days', 'n_hold', 'inception', 'fee', 'note'], rows 6016
- `09:48:55` as_of (top 8): [('2026-12-16', 4355), ('2026-12-09', 1143), ('2026-12-17', 138), ('2026-12-15', 100), ('2026-12-14', 54), ('2026-11-29', 47), ('2026-10-22', 26), ('2026-12-08', 22)]
- `09:48:55` source: [('copy', 3419), ('etfg', 1274), ('issuer', 1254), ('fmp', 69)]
- `09:48:55` current: Counter({True: 4664, False: 1352})
- `09:48:55` SPY as_of 2026-12-16 src issuer days 130 last rows [['2026-12-09', -1666680756, 1059032116, 724.643807, 'issuer'], ['2026-12-10', -3342162220, 1054282116, 703.613099, 'issuer'], ['2026-12-11', -5362584008, 1046682116, 705.603159, 'issuer'], ['2026-12-14', -2720254415, 1042782116, 697.501132, 'issuer'], ['2026-12-15', 29975316, 1042825652, 688.51, 'issuer'], ['2026-12-16', -1944443018, 1040034239, 696.58, 'issuer']]
- `09:48:55` IVV as_of 2026-12-16 src issuer days 130 last rows [['2026-12-09', -5386279936, 1141500000, 727.875667, 'issuer'], ['2026-12-10', -3674816522, 1136300000, 706.695485, 'issuer'], ['2026-12-11', -5811368708, 1128100000, 708.703501, 'issuer'], ['2026-12-14', -8476569392, 1116000000, 700.542925, 'issuer'], ['2026-12-15', -2444967143, 1112450000, 688.723139, 'issuer'], ['2026-12-16', 10278174635, 1127200000, 696.825399, 'issuer']]
- `09:48:55` VOO as_of 2026-12-09 src etfg days 49 last rows [['2026-12-02', 7373785845, 1584334769, 679.01, 'etfg'], ['2026-12-03', -293409048, 1583902656, 679.49, 'etfg'], ['2026-12-04', 1153282069, 1585599932, 669.6, 'etfg'], ['2026-12-07', 2905265167, 1589938739, 662.82, 'etfg'], ['2026-12-08', 4280718244, 1596397081, 666.0, 'etfg'], ['2026-12-09', 9136758762, 1610115938, 666.1, 'etfg']]
- `09:48:55` QQQ as_of 2026-12-16 src issuer days 130 last rows [['2026-12-09', 2059337930, 700800000, 653.758073, 'issuer'], ['2026-12-10', -1644550076, 698200000, 632.51926, 'issuer'], ['2026-12-11', 128137120, 698400000, 640.685598, 'issuer'], ['2026-12-14', -979446353, 696850000, 631.900873, 'issuer'], ['2026-12-15', 751795529, 698050000, 626.496274, 'issuer'], ['2026-12-16', 1086732420, 699750000, 639.254365, 'issuer']]
- `09:48:55` TLT as_of 2026-12-16 src issuer days 130 last rows [['2026-12-09', 178269043, 615900000, 81.031383, 'issuer'], ['2026-12-10', -57059379, 615200000, 81.513399, 'issuer'], ['2026-12-11', 669962878, 623400000, 81.70279, 'issuer'], ['2026-12-14', 213983086, 626000000, 82.301187, 'issuer'], ['2026-12-15', 32915492, 626400000, 82.288731, 'issuer'], ['2026-12-16', 383490766, 631100000, 81.59378, 'issuer']]
- `09:48:55` GLD as_of 2026-12-16 src issuer days 130 last rows [['2026-12-09', 173657323, 362900000, 347.314646, 'issuer'], ['2026-12-10', 0, 362900000, 342.898169, 'issuer'], ['2026-12-11', -67630364, 362700000, 338.151821, 'issuer'], ['2026-12-14', -607044910, 360900000, 337.247172, 'issuer'], ['2026-12-15', 691999, 360902044, 338.52, 'issuer'], ['2026-12-16', 665570, 360904044, 332.86, 'issuer']]
- `09:48:55` HYG as_of 2026-12-16 src issuer days 130 last rows [['2026-12-09', -91424471, 226100000, 76.187059, 'issuer'], ['2026-12-10', 266086551, 229600000, 76.024729, 'issuer'], ['2026-12-11', 243306371, 232800000, 76.033241, 'issuer'], ['2026-12-14', -53220295, 232100000, 76.028993, 'issuer'], ['2026-12-15', 250704980, 235400000, 75.971206, 'issuer'], ['2026-12-16', 212563392, 238200000, 75.915497, 'issuer']]
- `09:48:55` VTI as_of 2026-12-09 src etfg days 49 last rows [['2026-12-02', 311494715, 1876398701, 364.43, 'etfg'], ['2026-12-03', 502987379, 1877778904, 364.87, 'etfg'], ['2026-12-04', 386004730, 1878836828, 360.06, 'etfg'], ['2026-12-07', 414963749, 1879989313, 356.12, 'etfg'], ['2026-12-08', 177811784, 1880488616, 357.76, 'etfg'], ['2026-12-09', 366371641, 1881512687, 357.98, 'etfg']]
- `09:48:55` ✅ probe done
