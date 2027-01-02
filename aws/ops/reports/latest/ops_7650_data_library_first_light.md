# ops 7650 - data library: deployed, first run, files read back

**Status:** success  
**Duration:** 38.5s  
**Finished:** 2026-12-12T22:10:07+00:00  

## Data

| datasets | in_datasets | pages | providers | reviewed | series | status | symbols |
|---|---|---|---|---|---|---|---|
| 48182 | 576244600 | 24 | 115 | {"imf": {"rows": 10113, "total": 10113}, "census": {"rows": 13858, "total": 13858}, "oecd": {"rows": 3849, "total": 3849}, "bis": {"rows": 1332, "total": 1332}, "regionalfed": {"rows": 658, "total": 658}, "defillama": {"rows": 469, "total": 469}, "cboe": {"rows": 77, "total": 77}, "cftc": {"rows": 346, "total": 346}} | 1294405 |  | 18083 |
|  |  |  |  |  |  | GREEN |  |

## Log
## A. what is deployed

- `22:09:28` justhodl-data-library: code of 2026-12-12T22:07:04; 3008 MB, 900 s
- `22:09:28` ✅ deployed code is the repository's
- `22:09:28` ✅ schedule justhodl-data-library-daily: cron(30 6 * * ? *) ENABLED
## B. one run by hand

- `22:09:57` ran in 28 s
- `22:09:57`   log: START RequestId: 6e0cd98b-a9de-4590-9f46-20d9e8ad9ce7 Version: $LATEST
- `22:09:57`   log: {"engine": "justhodl-data-library", "version": "1.0.1", "generated_at": "2026-12-12T22:09:29+00:00", "providers": 115, "totals": {"providers": 115, "series": 1294405, "datasets": 48182, "symbols": 18083, "series_in_datasets": 576244600, "with_series_pages": 24}, "files": 1675, "written": 2, "seconds
- `22:09:57`   log: END RequestId: 6e0cd98b-a9de-4590-9f46-20d9e8ad9ce7
- `22:09:57`   log: REPORT RequestId: 6e0cd98b-a9de-4590-9f46-20d9e8ad9ce7	Duration: 27947.57 ms	Billed Duration: 28114 ms	Memory Size: 3008 MB	Max Memory Used: 1537 MB	Init Duration: 166.41 ms	
- `22:09:57`   log: XRAY TraceId: 1-6b1dc618-3de900195c96c8a60c97706a	SegmentId: 9c8edb73c911169c	Sampled: true	
- `22:09:57` answer: {"engine": "justhodl-data-library", "version": "1.0.1", "generated_at": "2026-12-12T22:09:29+00:00", "providers": 115, "totals": {"providers": 115, "series": 1294405, "datasets": 48182, "symbols": 18083, "series_in_datasets": 576244600, "with_series_pages": 24}, "files": 1675, "written": 2, "seconds": 27.4, "reviewed": {"imf": {"rows": 10113, "total": 10113}, "census": {"rows": 13858, "total": 13858}, "oecd": {"rows": 3849, "total": 3849}, "bis": {"rows": 1332, "total": 1332}, "regionalfed": {"rows": 658, "total": 658}, "defillama": {"rows": 469, "total": 469}, "cboe": {"rows": 77, "total": 77}, "cftc": {"rows": 346, "total": 346}}}
## C. the files

- `22:09:57` ✅ providers: 115
- `22:09:57` ✅ series listed one by one: 1294405
- `22:09:57` ✅ index.json is public on S3
- `22:09:57` ✅ index.json through justhodl.ai: 200
- `22:09:57` eurostat       datasets series 0         datasets 8232   symbols 0      categories 12
- `22:09:58` worldbank      datasets series 0         datasets 29490  symbols 0      categories 30
- `22:09:59` ecb            datasets series 0         datasets 318    symbols 0      categories 14
- `22:09:59` fred           series   series 747543    datasets 0      symbols 0      categories 11
- `22:10:00` bls            series   series 443357    datasets 0      symbols 0      categories 24
- `22:10:01` boj            series   series 70660     datasets 21     symbols 0      categories 21
- `22:10:02` census         series   series 14280     datasets 21     symbols 0      categories 23
- `22:10:02` imf            series   series 10113     datasets 233    symbols 0      categories 5
- `22:10:03` tv             symbols  series 0         datasets 0      symbols 9620   categories 7
- `22:10:03` instrument     symbols  series 0         datasets 0      symbols 8463   categories 19
- `22:10:04` oecd           series   series 3849      datasets 1557   symbols 0      categories 20
- `22:10:04` bis            series   series 1332      datasets 29     symbols 0      categories 3
- `22:10:04` regionalfed    series   series 658       datasets 0      symbols 0      categories 15
- `22:10:04` ofr-bsrm       series   series 497       datasets 0      symbols 0      categories 1
- `22:10:04` ofr-hfm        series   series 497       datasets 0      symbols 0      categories 1
- `22:10:04` defillama      series   series 469       datasets 0      symbols 0      categories 1
- `22:10:04` ofr            series   series 400       datasets 3      symbols 0      categories 4
- `22:10:04` cftc           series   series 346       datasets 0      symbols 0      categories 5
- `22:10:04` treasury       series   series 273       datasets 0      symbols 0      categories 6
- `22:10:04` cboe           series   series 77        datasets 1      symbols 0      categories 2
- `22:10:04` boe            series   series 35        datasets 0      symbols 0      categories 1
- `22:10:04` nyfed          series   series 10        datasets 0      symbols 0      categories 1
- `22:10:04` ofr-fsi        series   series 9         datasets 0      symbols 0      categories 1
- `22:10:06` statcan        datasets series 0         datasets 8277   symbols 0      categories 31
- `22:10:06` ✅ every provider has its page file (0 missing: )
- `22:10:06` ✅ every category adds up and every first page exists (136 checked): 
- `22:10:06` ✅ FRED starts with the S&P 500
- `22:10:06` ✅ stocks and funds start with SPY, then AAPL,MSFT,GOOGL,GOOG,NVDA
- `22:10:06` imf: 10113 series, categories [('Interest rates (monetary and financial statistics)', 3395), ('Labour statistics', 2978), ('Production indexes', 2832), ('Producer prices', 908), ('Datasets', 233)]
- `22:10:06` census: 14280 series, categories [('Quarterly Financial Report', 4784), ('Quarterly Services Survey', 2144), ('Business Formation Statistics', 1680), ('Quarterly Summary of State & Local Taxes', 1480), ('Manufacturers Shipments, Inventories, and Orders', 1454), ('Monthly Retail Trade and Food Services', 568)]
- `22:10:06` oecd: 3849 series, categories [('Industry, services and construction', 1511), ('Business surveys', 1050), ('Financial markets', 875), ('Leading indicators', 413), ('Statistics and data', 325), ('Tax', 213)]
- `22:10:07` bis: 1332 series, categories [('Exchange rates against the dollar', 1234), ('Central bank policy rates', 98), ('Datasets', 29)]
- `22:10:07` cftc: 346 series, categories [('Financial, futures only', 169), ('Legacy, futures only', 72), ('Financial, futures and options', 60), ('Legacy, futures and options', 39), ('Disaggregated, futures only', 6)]
- `22:10:07` eurostat: 8232 datasets, 12 categories, 0 under Other
