## 1. deploy

**Status:** success  
**Duration:** 491.5s  
**Finished:** 2026-12-19T05:32:48+00:00  

## Log
- `05:31:09` deployed 2026-12-19T05:31:00.000+0000, 1536 MB, 600 s
- `05:31:09` ✅ the engine 1.1.0 is deployed
## 2. run

- `05:32:48` log: [WARNING]	2026-12-19T05:31:11.002Z	a649c7e7-e28e-4849-9cb3-a2397d6b8398	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `05:32:48` log: [WARNING]	2026-12-19T05:31:11.027Z	a649c7e7-e28e-4849-9cb3-a2397d6b8398	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `05:32:48` log: inputs: 41 stocks for the absorption ratio
- `05:32:48` log: inputs: 46 price series, 14 currencies, 25 rate tables, FRED {'DTB3': 9246, 'DGS3MO': 9246, 'DGS5': 9246, 'DGS10': 9246, 'DGS30': 9246, 'VIXCLS': 9341, 'BAA10Y': 9240}
- `05:32:48` log: wrote {'doc': 15228, 'hist': 60248, 'regime': 31668, 'carry': 25464, 'market': 122079, 'spx': 50647} in 76.8 s
- `05:32:48` log: REPORT RequestId: a649c7e7-e28e-4849-9cb3-a2397d6b8398	Duration: 76905.62 ms	Billed Duration: 77079 ms	Memory Size: 1536 MB	Max Memory Used: 352 MB	Init Duration: 172.97 ms	
XRAY TraceId: 1-6b26169d-7bfba97372dd7b4b172232c8	SegmentId: a562e9559481c113	Sampled: true
- `05:32:48` ✅ the engine wrote data/quant-tools.json
- `05:32:48` ✅ version 1.1.0
- `05:32:48` as of 2026-12-18, 76.3 s, board 43 of 43
- `05:32:48` notes {}
- `05:32:48` input notes {"stock:AAPL": "first read", "stock:MSFT": "first read", "stock:AMD": "first read", "stock:INTC": "first read", "stock:CSCO": "first read", "stock:ORCL": "first read", "stock:IBM": "first read", "stock:ADBE": "first read", "stock:QCOM": "first read", "stock:TXN": "first read", "stock:MU": "first read", "stock:JPM": "first read", "stock:BAC": "first read", "stock:WFC": "first read", "stock:C": "first read", "stock:CVX": "first read", "stock:COP": "first read", "stock:SLB": "first read", "stock:OXY": "first read", "stock:JNJ": "first read", "stock:PFE": "first read", "stock:MRK": "first read", "stock:UNH": "first read", "stock:LLY": "first read", "stock:KO": "first read", "stock:PEP": "first read", "stock:WMT": "first read", "stock:COST": "first read", "stock:HD": "first read", "stock:LOW": "first read", "stock:MCD": "first read", "stock:NKE": "first read", "stock:SBUX": "first read", "stock:DIS": "first read", "stock:BA": "first read", "stock:CAT": "first read", "stock:DE": "first read", "stock:GE": "first read", "stock:F": "first read", "stock:T": "first read", "stock:VZ": "first read"}
- `05:32:48` market now: {"vrp": {"vrp": -231.3, "vix": 20.38, "garch21": 25.43, "pct": 2.1, "hold": false}, "credit": {"spread": 1.59, "vs_1y": -0.023, "widening": false, "pct": 10.7}, "fragility": {"ar": 0.6804, "ar_shift": 2.92, "turb_pct": 57.8, "markets": 41}}
- `05:32:48` ✅ volatility risk premium read
- `05:32:48` ✅ credit spread trend read
- `05:32:48` ✅ fragility: absorption over 41 stocks, shift 2.92, turbulence 57.8
- `05:32:48` ✅ S&P 500 first with pain, correlation and CUSUM: {"id": "SPY", "pain": {"dd": -0.0633, "high_d": "2026-10-06", "mdd": -0.5518, "ulcer": 0.0325, "ret3": 0.1716, "martin": 4.9, "sortino": 1.54, "calmar": 0.92, "mdd3": -0.1876}, "corr": {"forecast": 0.999, "last_year": 0.998, "capture": 1.01, "dbeta": 1.01, "beta": 1.01, "tail": 1.0}, "cusum": {"state": -1, "up": 3.97, "down": -1.07, "h": 12.0, "days": 20, "since": "2026-11-19"}}
- `05:32:48` ✅ 43 board rows carry the second batch
- `05:32:48` ✅ market.json 7793 days 1996-01-02..2026-12-18
- `05:32:48` ✅ spx.json 9310 closes from 1990-01-02 to 2026-12-18
- `05:32:48` state: {"version": "1.1.0", "at": "2026-12-19T05:31:17+00:00", "as_of": "2026-12-18", "bytes": {"doc": 15228, "hist": 60248, "regime": 31668, "carry": 25464, "market": 122079, "spx": 50647}, "elapsed_seconds": 76.7}
- `05:32:48` ✅ private stock bank holds 41 files
