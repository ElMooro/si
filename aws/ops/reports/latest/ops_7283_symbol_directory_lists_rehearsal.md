# ops 7283 - the symbol directory's lists from the warehouse, Massive off for this process (read only), 2026-12-07 02:21 UTC

**Status:** success  
**Duration:** 2.3s  
**Finished:** 2026-12-07T02:21:33+00:00  

## Data

| failed_checks |
|---|
| 0 |

## Log
- `02:21:30` ✅ the entry module of the checkout carries the two settings
- `02:21:30` the directory's last own build (12-06 05:44 UTC, version 1.10.0) counted: {"crypto": 625, "finviz-only": 54, "fx": 1207, "indices": 13492, "otc": 18030, "stocks": 13277, "tv-dictionary": 9620}
- `02:21:30` ✅ this process runs with Massive off (off)
## the five lists, read as the engine reads them

- `02:21:31` stocks   13277 rows in 14 pages (0.6 s); from {"source": "shelf tickers-stocks-active/latest", "as_of": "2026-12-06", "listed": 13277}; unique 13277; without a name 0; types {'ETF': 5630, 'CS': 5289, 'PFD': 424, 'WARRANT': 411, 'ADRC': 379}; rows carrying an identifier field (of the first 2,000): 0 | the last build counted 13277
- `02:21:31` ✅ stocks: the whole list is read, every name once
- `02:21:31` ✅ stocks: 13277 names, the last build counted 13277
- `02:21:32` otc      18050 rows in 19 pages (0.7 s); from {"source": "polygon-bank tickers-otc/latest", "as_of": "2026-12-05", "listed": 18050}; unique 18050; without a name 0; types {'OS': 8259, 'CS': 4556, 'ADRC': 2090, 'OTHER': 1431, 'ETF': 764}; rows carrying an identifier field (of the first 2,000): 1353 | the last build counted 18030
- `02:21:32` ✅ otc: the whole list is read, every name once
- `02:21:32` ✅ otc: 18050 names, the last build counted 18030
- `02:21:32` indices  13492 rows in 14 pages (0.5 s); from {"source": "polygon-bank tickers-indices/latest", "as_of": "2026-12-06", "listed": 13492}; unique 13492; without a name 396; types {'None': 13492}; rows carrying an identifier field (of the first 2,000): 0 | the last build counted 13492
- `02:21:32` ✅ indices: the whole list is read, every name once
- `02:21:32` ✅ indices: 13492 names, the last build counted 13492
- `02:21:32` crypto   625 rows in 1 pages (0.1 s); from {"source": "polygon-bank tickers-crypto/latest", "as_of": "2026-10-26", "listed": 625}; unique 625; without a name 0; types {'None': 625}; rows carrying an identifier field (of the first 2,000): 0 | the last build counted 625
- `02:21:32` ✅ crypto: the whole list is read, every name once
- `02:21:32` ✅ crypto: 625 names, the last build counted 625
- `02:21:33` fx       1207 rows in 2 pages (0.1 s); from {"source": "polygon-bank tickers-fx/latest", "as_of": "2026-12-05", "listed": 1207}; unique 1207; without a name 0; types {'None': 1207}; rows carrying an identifier field (of the first 2,000): 0 | the last build counted 1207
- `02:21:33` ✅ fx: the whole list is read, every name once
- `02:21:33` ✅ fx: 1207 names, the last build counted 1207
- `02:21:33` ✅ nothing reached Massive: no request
- `02:21:33` 46651 names in all; the engine's own build then adds finviz's names and the TradingView dictionary as it does today
## what the directory does NOT get from the warehouse

- `02:21:33` the warehouse's stock list carries no identifier (by rule): the lane that compares Massive's identifier with its own spine will read 'issuer_identity_unverified' for stocks from the day Massive refuses. Names, types and exchanges are unchanged.
