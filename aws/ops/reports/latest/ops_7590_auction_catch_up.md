# ops 7590 - auction results catch up after TreasuryDirect renamed its fields

**Status:** success  
**Duration:** 360.1s  
**Finished:** 2026-12-12T16:04:07+00:00  

## Log
## justhodl-auction-desk

- `16:03:12` ✅ justhodl-auction-desk deployed (2026-12-12T16:03:04)
- `16:04:01` ran in 47 s
- `16:04:01`   log: START RequestId: 03c74592-f4ea-43de-8fb0-f2c7c6dfe757 Version: $LATEST
- `16:04:01`   log: END RequestId: 03c74592-f4ea-43de-8fb0-f2c7c6dfe757
- `16:04:01`   log: REPORT RequestId: 03c74592-f4ea-43de-8fb0-f2c7c6dfe757	Duration: 46588.36 ms	Billed Duration: 47173 ms	Memory Size: 1024 MB	Max Memory Used: 439 MB	Init Duration: 583.86 ms	
- `16:04:01`   log: XRAY TraceId: 1-6b1d7042-46dd71954e28161e4e8fc4e0	SegmentId: b7b082555e7d5237	Sampled: true	
- `16:04:02` notes: ["buybacks 239 retained operations; source population coverage unverified"]
- `16:04:02` freshness: {"newest_auction": "2026-12-10", "newest_buyback": "2026-12-08", "par_curve_last": "2026-12-11", "td_rows": 73, "bank_records": 1433}
- `16:04:02` ✅ data/auction-desk.json newest auction: 2026-12-23 (was 2026-10-22)
## justhodl-treasury-buyers

- `16:04:02` ✅ justhodl-treasury-buyers deployed (2026-12-12T16:03:45)
- `16:04:07` ran in 4 s
- `16:04:07`   log: START RequestId: ecc38762-5365-4a08-b2c0-2eabe06afffa Version: $LATEST
- `16:04:07`   log: [fiscaldata] 6 auctions with results since 2026-10-12, newest 2026-10-15
- `16:04:07`   log: [treasurydirect] 70 auctions with results in the last 66 days, newest 2026-12-10
- `16:04:07`   log: [gcf] 250 days in DTCC's file, 250 banked
- `16:04:07`   log: [investor class] bills: 4226 auctions
- `16:04:07`   log: [investor class] coupons: 1677 auctions
- `16:04:07`   log: [treasury-buyers] wrote data/treasury-buyers.json (176271 bytes), SOMA week 2026-12-09
- `16:04:07`   log: END RequestId: ecc38762-5365-4a08-b2c0-2eabe06afffa
- `16:04:07`   log: REPORT RequestId: ecc38762-5365-4a08-b2c0-2eabe06afffa	Duration: 3916.13 ms	Billed Duration: 4072 ms	Memory Size: 1024 MB	Max Memory Used: 204 MB	Init Duration: 154.91 ms	
- `16:04:07`   log: XRAY TraceId: 1-6b1d7072-4839960d061346ca111c4ab0	SegmentId: c2613370bf70408f	Sampled: true	
- `16:04:07` freshness: {"soma_week": "2026-12-09", "newest_operation": "2026-12-07", "newest_auction": "2026-12-10", "gcf_day": "2026-12-11", "operations_banked": 1915, "auctions_banked": 8610, "auctions_topped_up": 76, "soma_weeks": 1223}
- `16:04:07` ✅ data/treasury-buyers.json newest auction: 2026-12-10 (was 2026-10-15)
