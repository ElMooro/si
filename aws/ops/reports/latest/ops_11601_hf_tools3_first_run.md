## 1. deploy

**Status:** success  
**Duration:** 524.2s  
**Finished:** 2026-12-19T13:32:11+00:00  

## Log
- `13:30:30` deployed 2026-12-19T13:30:21.000+0000, 1536 MB, 600 s
- `13:30:30` ✅ the engine 1.2.0 is deployed
## 2. run

- `13:32:11` log: [WARNING]	2026-12-19T13:30:32.899Z	0e6f2f5f-26f8-43cf-a0ef-0698118251ea	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `13:32:11` log: [WARNING]	2026-12-19T13:30:32.930Z	0e6f2f5f-26f8-43cf-a0ef-0698118251ea	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `13:32:11` log: inputs: 41 stocks for the absorption ratio
- `13:32:11` log: timing inputs: {'SPY': 8531, 'XLY': 7041, 'XLP': 7041, '^GSPC': 9310, '^RUT': 9311, 'HGUSD': 9446, 'GCUSD': 9444, 'VXVCLS': 4790, 'WALCL': 1253, 'WTREGEN': 1253, 'RRPONTSYD': 3391}, skew 9294, shiller 1872, fomc 271
- `13:32:11` log: inputs: 46 price series, 14 currencies, 25 rate tables, FRED {'DTB3': 9246, 'DGS3MO': 9246, 'DGS5': 9246, 'DGS10': 9246, 'DGS30': 9246, 'VIXCLS': 9341, 'BAA10Y': 9240}
- `13:32:11` log: wrote {'doc': 15477, 'hist': 60248, 'regime': 31668, 'carry': 25357, 'market': 122079, 'spx': 50647, 'timing': 118440} in 77.2 s
- `13:32:11` log: REPORT RequestId: 0e6f2f5f-26f8-43cf-a0ef-0698118251ea	Duration: 77332.65 ms	Billed Duration: 77529 ms	Memory Size: 1536 MB	Max Memory Used: 367 MB	Init Duration: 196.02 ms	
XRAY TraceId: 1-6b2686f6-5cc18a626aa8468e5b6b8290	SegmentId: 879bd0956ebdcf20	Sampled: true
- `13:32:11` ✅ the engine wrote data/quant-tools.json
- `13:32:11` ✅ version 1.2.0
- `13:32:11` as of 2026-12-18, 75.9 s, board 43
- `13:32:11` input notes {}
- `13:32:11` timing now: {"as_of": "2026-12-18", "vts": {"d": "2026-12-18", "vix": 20.38, "vix3m": 22.01, "ratio": 0.926, "backwardation": false, "year_ago": 0.877}, "skew": {"d": "2026-12-18", "level": 147.39, "pct": 0.948, "year_ago": 153.49}, "rai": {"d": "2026-12-18", "value": -0.79, "year_ago": 0.03, "parts": [{"id": "stocks_bonds", "n": "Stocks vs Treasuries", "z": -1.68}, {"id": "small_large", "n": "Small vs large caps", "z": 0.02}, {"id": "copper_gold", "n": "Copper vs gold", "z": -0.22}, {"id": "aud_jpy", "n": "Australian dollar vs yen", "z": -1.55}, {"id": "cyc_def", "n": "Cyclicals vs defensives", "z": -0.43}, {"id": "credit", "n": "Credit (Baa spread falling)", "z": -1.06}, {"id": "vix", "n": "Low VIX", "z": -0.59}]}, "val": {"m": "2026-12", "cape": 38.33, "ecy": 0.96, "real10": 1.65, "f10_real": 4.25, "cape_pct": 0.978, "ecy_pct": 0.183, "since": "1871-01"}, "liq": {"d": "2026-12-16", "level_t": 5.89, "ch4_b": 65.6, "rising": true, "year_ago_t": 5.713}, "calendar": {"tom": {"start": "2026-12-31", "end": "2027-01-06"}, "pre_holiday": {"day": "2026-12-24", "closed": "2026-12-25"}, "fomc": "2027-01-27", "today": {"tom": false, "pre": false, "fomc": false, "feve": false, "hall": true, "santa": false}}}
- `13:32:11` ✅ VIX term structure read: {'d': '2026-12-18', 'vix': 20.38, 'vix3m': 22.01, 'ratio': 0.926, 'backwardation': False, 'year_ago': 0.877}
- `13:32:11` ✅ SKEW read: {'d': '2026-12-18', 'level': 147.39, 'pct': 0.948, 'year_ago': 153.49}
- `13:32:11` ✅ risk appetite read: -0.79
- `13:32:11` ✅ CAPE read: {'m': '2026-12', 'cape': 38.33, 'ecy': 0.96, 'real10': 1.65, 'f10_real': 4.25, 'cape_pct': 0.978, 'ecy_pct': 0.183, 'since': '1871-01'}
- `13:32:11` ✅ net liquidity read: {'d': '2026-12-16', 'level_t': 5.89, 'ch4_b': 65.6, 'rising': True, 'year_ago_t': 5.713}
- `13:32:11` ✅ calendar: {'tom': {'start': '2026-12-31', 'end': '2027-01-06'}, 'pre_holiday': {'day': '2026-12-24', 'closed': '2026-12-25'}, 'fomc': '2027-01-27', 'today': {'tom': False, 'pre': False, 'fomc': False, 'feve': False, 'hall': True, 'santa': False}}
- `13:32:11` ✅ timing.json 7793 days 1996-01-02..2026-12-18, 372 months, 271 FOMC days
- `13:32:11` ✅ risk appetite has 7793 days
- `13:32:11` state: {"version": "1.2.0", "at": "2026-12-19T13:30:39+00:00", "as_of": "2026-12-18", "bytes": {"doc": 15477, "hist": 60248, "regime": 31668, "carry": 25357, "market": 122079, "spx": 50647, "timing": 118440}, "elapsed_seconds": 77.2}
