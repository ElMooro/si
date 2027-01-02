## 1. code

**Status:** success  
**Duration:** 470.8s  
**Finished:** 2026-12-17T08:54:49+00:00  

## Log
- `08:47:05` ✅ justhodl-bank-factors code 1331659 bytes, modified 2026-12-17T08:47:00.000+0000
- `08:47:11` ✅ justhodl-smart-money-footprints code 1331538 bytes, modified 2026-12-17T08:47:06.000+0000
## 2. factor book run

- `08:54:10` answer in 418 s: {"ok": true, "version": "1.0.10", "symbols": 27152, "written": 27152, "unchanged": 0, "failed": 0, "coverage": {"profile": 27152, "scores": 16024, "rating": 13764, "dcf": 9081, "price_target": 4232, "consensus": 6893, "key_metrics_ttm": 16590, "ratios_ttm": 16590, "peers": 23547, "etf_holders": 9011, "growth": 13958, "cf_growth": 13666, "surprises": 8287, "float": 27022, "short": 12510, "short_volume": 12593, "finra_short": 19230, "returns": 12150}, "returns": {"sessions": 253, "last_session": "2026-12-16", "symbols": 12713, "seconds": 35.0, "thin_floor": 3170.5, "thin_skipped": [{"day": "2026-11-07", "rows": 271}]}, "seconds": 417.1, "notes": []}
- `08:54:10` ✅ factor book run ok
- `08:54:10` AAPL source finra, 164838306.0 shares on 2026-11-30 vs 143471087.0 before (14.893%), % float 1.1357
- `08:54:10` ✅ AAPL carries the newest settlement with a change
- `08:54:10` NVDA source finra, 333748482.0 shares on 2026-11-30 vs 305326286.0 before (9.3088%), % float 1.4393
- `08:54:10` TSLA source finra, 63279086.0 shares on 2026-11-30 vs 63648572.0 before (-0.5805%), % float 2.2406
- `08:54:10` GME source finra, 43516112.0 shares on 2026-11-30 vs 41054446.0 before (5.9961%), % float 10.3265
- `08:54:10` PLTR source finra, 52661487.0 shares on 2026-11-30 vs 53902634.0 before (-2.3026%), % float 2.3769
- `08:54:10` ✅ matrix column si_prev_shares: 19338 of 27152 filled
## 3. smart money run

- `08:54:49` answer in 39 s: {"statusCode": 200, "key": "data/smart-money-footprints.json", "as_of": "2026-12-16", "stocks": 4241, "etfs": 4228, "signals": 30, "asset_signals": 17, "bytes": 170266, "stock_files": 8469}
- `08:54:49` ✅ smart money run ok
- `08:54:49` version None, 4241 stocks, generated 2026-12-17T08:54:11+00:00
- `08:54:49` ✅ 4239 of 4241 stocks show a short change; 4239 score the short leg
- `08:54:49` AAPL score -22.0, short change 14.9%, short leg -0.282
- `08:54:49` NVDA score -27.0, short change 9.3%, short leg -0.223
- `08:54:49` TSLA score 10.1, short change -0.6%, short leg 0.019
- `08:54:49` AAPL file short block: {"shares": 164838306.0, "before": 143471087.0, "settlement": "2026-11-30", "pct_float": 1.1357, "days_to_cover": 3.48}
- `08:54:49` checked at 2026-12-17T08:54:49+00:00
