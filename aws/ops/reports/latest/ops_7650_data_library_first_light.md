# ops 7650 - data library: deployed, first run, files read back

**Status:** success  
**Duration:** 247.3s  
**Finished:** 2026-12-12T21:54:58+00:00  

## Data

| datasets | in_datasets | pages | providers | reviewed | series | status | symbols |
|---|---|---|---|---|---|---|---|
| 48182 | 576244600 | 24 | 115 | {"imf": {"rows": 10113, "total": 10113}, "census": {"rows": 13858, "total": 13858}, "oecd": {"rows": 3849, "total": 3849}, "bis": {"rows": 1332, "total": 1332}, "regionalfed": {"rows": 658, "total": 658}, "defillama": {"rows": 469, "total": 469}, "cboe": {"rows": 77, "total": 77}, "cftc": {"rows": 346, "total": 346}} | 1294405 |  | 18083 |
|  |  |  |  |  |  | GREEN |  |

## Log
## A. what is deployed

- `21:53:53` justhodl-data-library: code of 2026-12-12T21:53:30; 3008 MB, 900 s
- `21:53:53` ✅ deployed code is the repository's
- `21:53:53` ✅ schedule justhodl-data-library-daily: cron(30 6 * * ? *) ENABLED
## B. one run by hand

- `21:54:33` ran in 40 s
- `21:54:33`   log: START RequestId: a648a7de-7dd3-4921-879a-964f7fbb277c Version: $LATEST
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.821Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.822Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.823Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.823Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.823Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.824Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.825Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.825Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.827Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.827Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.828Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.828Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.828Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: [WARNING]	2026-12-12T21:54:32.835Z	a648a7de-7dd3-4921-879a-964f7fbb277c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `21:54:33`   log: {"engine": "justhodl-data-library", "version": "1.0.0", "generated_at": "2026-12-12T21:53:54+00:00", "providers": 115, "totals": {"providers": 115, "series": 1294405, "datasets": 48182, "symbols": 18083, "series_in_datasets": 576244600, "with_series_pages": 24}, "files": 1675, "written": 1675, "seco
- `21:54:33`   log: END RequestId: a648a7de-7dd3-4921-879a-964f7fbb277c
- `21:54:33`   log: REPORT RequestId: a648a7de-7dd3-4921-879a-964f7fbb277c	Duration: 39139.01 ms	Billed Duration: 39303 ms	Memory Size: 3008 MB	Max Memory Used: 1537 MB	Init Duration: 163.18 ms	
- `21:54:33`   log: XRAY TraceId: 1-6b1dc271-0c271e3c2224627440a7458e	SegmentId: b595dae04a10dd8c	Sampled: true	
- `21:54:33` answer: {"engine": "justhodl-data-library", "version": "1.0.0", "generated_at": "2026-12-12T21:53:54+00:00", "providers": 115, "totals": {"providers": 115, "series": 1294405, "datasets": 48182, "symbols": 18083, "series_in_datasets": 576244600, "with_series_pages": 24}, "files": 1675, "written": 1675, "seconds": 38.6, "reviewed": {"imf": {"rows": 10113, "total": 10113}, "census": {"rows": 13858, "total": 13858}, "oecd": {"rows": 3849, "total": 3849}, "bis": {"rows": 1332, "total": 1332}, "regionalfed": {"rows": 658, "total": 658}, "defillama": {"rows": 469, "total": 469}, "cboe": {"rows": 77, "total": 77}, "cftc": {"rows": 346, "total": 346}}}
## C. the files

- `21:54:33` ✅ providers: 115
- `21:54:33` ✅ series listed one by one: 1294405
- `21:54:34` ✅ index.json is public on S3
- `21:54:34` ✅ index.json through justhodl.ai: 200
- `21:54:34` eurostat       datasets series 0         datasets 8232   symbols 0      categories 12
- `21:54:36` worldbank      datasets series 0         datasets 29490  symbols 0      categories 30
- `21:54:38` ecb            datasets series 0         datasets 318    symbols 0      categories 14
- `21:54:40` fred           series   series 747543    datasets 0      symbols 0      categories 11
- `21:54:41` bls            series   series 443357    datasets 0      symbols 0      categories 24
- `21:54:43` boj            series   series 70660     datasets 21     symbols 0      categories 21
- `21:54:46` census         series   series 14280     datasets 21     symbols 0      categories 23
- `21:54:46` imf            series   series 10113     datasets 233    symbols 0      categories 5
- `21:54:46` tv             symbols  series 0         datasets 0      symbols 9620   categories 7
- `21:54:46` instrument     symbols  series 0         datasets 0      symbols 8463   categories 19
- `21:54:48` oecd           series   series 3849      datasets 1557   symbols 0      categories 20
- `21:54:48` bis            series   series 1332      datasets 29     symbols 0      categories 3
- `21:54:48` regionalfed    series   series 658       datasets 0      symbols 0      categories 15
- `21:54:48` ofr-bsrm       series   series 497       datasets 0      symbols 0      categories 1
- `21:54:48` ofr-hfm        series   series 497       datasets 0      symbols 0      categories 1
- `21:54:49` defillama      series   series 469       datasets 0      symbols 0      categories 1
- `21:54:49` ofr            series   series 400       datasets 3      symbols 0      categories 4
- `21:54:49` cftc           series   series 346       datasets 0      symbols 0      categories 5
- `21:54:49` treasury       series   series 273       datasets 0      symbols 0      categories 6
- `21:54:49` cboe           series   series 77        datasets 1      symbols 0      categories 2
- `21:54:49` boe            series   series 35        datasets 0      symbols 0      categories 1
- `21:54:49` nyfed          series   series 10        datasets 0      symbols 0      categories 1
- `21:54:49` ofr-fsi        series   series 9         datasets 0      symbols 0      categories 1
- `21:54:56` statcan        datasets series 0         datasets 8277   symbols 0      categories 31
- `21:54:57` ✅ every provider has its page file (0 missing: )
- `21:54:57` ✅ every category adds up and every first page exists (136 checked): 
- `21:54:58` ✅ FRED starts with the S&P 500
- `21:54:58` ✅ stocks and funds start with SPY, then AAPL,MSFT,GOOGL,GOOG,NVDA
- `21:54:58` imf: 10113 series, categories [('IMF MFS_IR', 3395), ('IMF LS', 2978), ('IMF PI', 2832), ('IMF PPI', 908), ('Datasets', 233)]
- `21:54:58` census: 14280 series, categories [('Quarterly Financial Report', 4784), ('Quarterly Services Survey', 2144), ('Business Formation Statistics', 1680), ('Quarterly Summary of State & Local Taxes', 1480), ('Manufacturers Shipments, Inventories, and Orders', 1454), ('Monthly Retail Trade and Food Services', 568)]
- `21:54:58` oecd: 3849 series, categories [('Industry, services and construction', 1511), ('Business surveys', 1050), ('Financial markets', 875), ('Leading indicators', 413), ('Statistics and data', 325), ('Tax', 213)]
- `21:54:58` bis: 1332 series, categories [('Exchange rates against the dollar', 1234), ('Central bank policy rates', 98), ('Datasets', 29)]
- `21:54:58` cftc: 346 series, categories [('Financial, futures only', 169), ('Legacy, futures only', 72), ('Financial, futures and options', 60), ('Legacy, futures and options', 39), ('Disaggregated, futures only', 6)]
- `21:54:58` eurostat: 8232 datasets, 12 categories, 0 under Other
