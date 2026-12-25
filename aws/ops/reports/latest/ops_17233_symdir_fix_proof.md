# ops 17233 - the repair of the symbol engine (read only, engine still stopped)

**Status:** success  
**Duration:** 33.5s  
**Finished:** 2026-12-25T15:34:43+00:00  

## Log
- `15:34:10` engine code live: {'lists_door.py': False, 'slow_guard.py': False}, changed 2026-12-25T14:47; held at 0
- `15:34:16` GST: 8 files, 16 MB packed: 48 readings in 0.9 s, memory peak 68 MB ; equal to the whole-file reading: True (48)
- `15:34:36` EXR: 11 files, 37 MB packed: 13814 readings in 2.0 s, memory peak 862 MB ; equal to the whole-file reading: True (13814)
- `15:34:38` HICP: 12 files, 140 MB packed: 547 readings in 2.2 s, memory peak 2659 MB 
- `15:34:42` PAY: 8 files, 16 MB packed: 35 readings in 1.2 s, memory peak 2659 MB ; equal to the whole-file reading: True (35)
- `15:34:42` data proxy 14:15: 649 requests, 483 reads behind it
- `15:34:42` data proxy 14:20: 20772 requests, 20910 reads behind it
- `15:34:42` data proxy 14:25: 16324 requests, 18535 reads behind it
- `15:34:42` data proxy 14:30: 18445 requests, 21921 reads behind it
- `15:34:42` data proxy 14:35: 21899 requests, 26555 reads behind it
- `15:34:42` data proxy 14:40: 14837 requests, 17575 reads behind it
- `15:34:42` data proxy 14:45: 16127 requests, 18888 reads behind it
- `15:34:42` data proxy 14:50: 17352 requests, 20967 reads behind it
- `15:34:42` data proxy 14:55: 13334 requests, 15655 reads behind it
- `15:34:42` data proxy 15:00: 17143 requests, 20276 reads behind it
- `15:34:42` data proxy 15:05: 22045 requests, 26989 reads behind it
- `15:34:42` data proxy 15:10: 22433 requests, 27398 reads behind it
- `15:34:42` data proxy 15:15: 17913 requests, 21590 reads behind it
- `15:34:42` data proxy 15:20: 21418 requests, 26088 reads behind it
- `15:34:42` data proxy 15:25: 20040 requests, 24481 reads behind it
- `15:34:42` data proxy 15:30: 22578 requests, 4102 reads behind it
- `15:34:43` economic series: answer 429, 103 bytes, 0.2 s, starts {"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rat
- `15:34:43` symbol search: answer 429, 103 bytes, 0.1 s, starts {"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rat
- `15:34:43` watchlist quote: answer 429, 103 bytes, 0.1 s, starts {"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rat
- `15:34:43` stock chart, warehouse: answer 502, 35 bytes, 0.1 s, starts {"error":"warehouse lookup failed"}
- `15:34:43` stock chart, second source: answer 502, 35 bytes, 0.1 s, starts {"error":"warehouse lookup failed"}
- `15:34:43` live stock prices: answer 200, 500 bytes, 0.2 s, starts {"tickers":{"NVDA":{"price":141.83,"change":1.0200000000000102,"changePct":0.7243803707123
- `15:34:43` a data file: answer 200, 424543 bytes, 0.1 s, starts {"by_category":{"carry":["DEXJPUS"],"credit":["BAMLH0A3HYC","BAMLC0A4CBBB","BAMLH0A0HYM2",
- `15:34:43` asks the stopped engine turned away per 15 min: [('14:19', 1799), ('14:34', 1908), ('14:49', 1447), ('15:04', 1948), ('15:19', 1657)]
- `15:34:43` ✅ read only
