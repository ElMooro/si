# 7153 - the coin and cross bank running by itself, 2026-12-03T04:14+00:00 (read-only)

**Status:** failure  
**Duration:** 3.5s  
**Finished:** 2026-12-03T04:14:05+00:00  

## Error

```
SystemExit: 1
```

## Log
## 1. the code and the schedule

- `04:14:03` ✅ the function holds the repo's 2 modules, byte for byte (512 MB, 600 s, state Active)
- `04:14:03` ✅ the schedule: ENABLED, cron(20 0 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `04:14:05` runs in all: 2 (the first light by hand + 1 of its own): [('12-02 00:25', 16.1, 104), ('12-03 00:22', 113.0, 107)]
- `04:14:05`    12-02 00:25 [exchange-bars] {"version": "1.0.0", "dry_run": false, "fmp_requests": 29, "seconds": 16.0, "written": ["AUDJPY", "BTCUSD", "DOGEUSD", "ETHUSD", "EURJPY", "LINKUSD", "NZDJPY", "PEPEUSD", "SOLUSD", "XRPUSD"], "not": []}
- `04:14:05`    12-03 00:22 [exchange-bars] {"version": "1.1.0", "dry_run": false, "fmp_requests": 315, "seconds": 113.0, "symbols": 365, "written": 266, "left_to_the_price_bank": 50, "no_history": 49, "waiting": 0, "not": [], "day_file": {"coins_with_a_history": 308, "massive_file_missing_days_running": 1, "built_beside_massive": ["2026-12-02", "2026-12-01"], "written_in_massives_place": [], "not_the_market": {}, "beside_massive": {"coins_built": 308, "coins_massive": 381, "on_both": 308, "close_within_1_percent": 275, "dollars_traded_over_massives_median": 27.65, "day": "2026-12-01"}, "waiting": "Massive's own file of 2026-12-02 is not there; the built one takes its place after 2 days running"}}
- `04:14:05` ✅ an own run at 00:20 UTC on each day due (1 due, missing [])
- `04:14:05` ✅ once a day and no more: {'2026-12-03': 1}
- `04:14:05` ✅ an own run ends inside its time and memory (600 s, 512 MB): longest 113.0 s, most memory 107 MB
- `04:14:05` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `04:14:05` manifest: version 1.1.0, generated 2026-12-03T00:20:15+00:00, source fmp:historical-price-eod/full, last run {'fmp_requests': 315, 'seconds': 113.0}
- `04:14:05` kept here: {'AUDJPY': ('2026-12-02', 3196, '+1'), 'BLURUSD': ('2026-12-02', 1389, '+1389'), 'BLZUSD': ('2026-12-02', 1799, '+1799'), 'BNBUSD': ('2026-12-02', 1799, '+1799'), 'BNTUSD': ('2026-12-02', 1799, '+1799'), 'BOBAUSD': ('2026-12-02', 1799, '+1799'), 'BONKUSD': ('2026-12-02', 1434, '+1434'), 'BTCUSD': ('2026-12-02', 4354, '+1'), 'BTRSTUSD': ('2026-12-02', 1799, '+1799'), 'BTTUSD': ('2026-12-02', 1610, '+1799'), 'C98USD': ('2026-12-02', 1799, '+1799'), 'CCDUSD': ('2026-12-02', 1752, '+1752'), 'CELOUSD': ('2026-12-02', 1799, '+1799'), 'CELRUSD': ('2026-12-02', 1799, '+1799'), 'CFGUSD': ('2026-12-02', 1799, '+1799'), 'CGLDUSD': ('2026-12-02', 1799, '+1799'), 'CHEXUSD': ('2026-12-02', 1799, '+1799'), 'CHRUSD': ('2026-12-02', 1799, '+1799'), 'CHZUSD': ('2026-12-02', 1799, '+1799'), 'CLOUDUSD': ('2026-11-20', 768, '+768'), 'COMPUSD': ('2026-12-02', 1799, '+1799'), 'COTIUSD': ('2026-12-02', 1799, '+1799'), 'COWUSD': ('2025-12-12', 177, '+1444'), 'CPOOLUSD': ('2026-12-02', 1799, '+1799'), 'CROUSD': ('2026-12-02', 1799, '+1799'), 'CRVUSD': ('2026-12-02', 1799, '+1799'), 'CSPRUSD': ('2026-12-02', 1799, '+1799'), 'CTSIUSD': ('2026-12-02', 1799, '+1799'), 'CTXUSD': ('2026-12-02', 1799, '+1799'), 'CVCUSD': ('2026-12-02', 1799, '+1799'), 'CVXUSD': ('2026-12-02', 1799, '+1799'), 'DAIUSD': ('2026-12-02', 1799, '+1799'), 'DASHUSD': ('2026-12-02', 1799, '+1799'), 'DBRUSD': ('2026-12-02', 1367, '+1367'), 'DEGENUSD': ('2026-12-02', 983, '+983'), 'DENTUSD': ('2026-12-02', 1799, '+1799'), 'DEXTUSD': ('2026-12-02', 1799, '+1799'), 'DIAUSD': ('2026-12-02', 1799, '+1799'), 'DIMOUSD': ('2026-12-02', 1449, '+1449'), 'DNTUSD': ('2026-12-02', 1799, '+1799'), 'DOGEUSD': ('2026-12-02', 3473, '+1'), 'DOTUSD': ('2026-12-02', 1799, '+1799'), 'DRIFTUSD': ('2026-12-02', 402, '+402'), 'DSHUSD': ('202
- `04:14:05` left to the price bank (it keeps them fresh): {'AVAXUSD': '2026-12-01', 'ADAUSD': '2026-12-01', 'AAVEUSD': '2026-12-01', 'AEROUSD': '2026-12-01', 'ALGOUSD': '2026-12-01', 'BCHUSD': '2026-12-01', 'ARBUSD': '2026-12-01', 'ATOMUSD': '2026-12-01', 'AURORAUSD': '2026-12-01', 'AKTUSD': '2026-12-01', 'APTUSD': '2026-12-01', 'CCUSD': '2026-12-01', 'BATUSD': '2026-12-01', 'BEAMUSD': '2026-12-01', 'APEUSD': '2026-12-01', 'ALCXUSD': '2026-12-01', 'AIOZUSD': '2026-12-01', 'AMPUSD': '2026-12-01', 'ATHUSD': '2026-12-01', 'BICOUSD': '2026-12-01', 'AXSUSD': '2026-12-01', 'BANDUSD': '2026-12-01', '1INCHUSD': '2026-12-01', 'ABTUSD': '2026-12-01', 'API3USD': '2026-12-01', 'ASMUSD': '2026-12-01', 'ACHUSD': '2026-12-01', 'ALICEUSD': '2026-12-01', 'AERGOUSD': '2026-12-01', 'AXLUSD': '2026-12-01', 'ARKMUSD': '2026-12-01', 'ANKRUSD': '2026-12-01', 'AUCTIONUSD': '2026-12-01', 'AVTUSD': '2026-12-01', 'AUDIOUSD': '2026-12-01', 'AGLDUSD': '2026-12-01', 'ACSUSD': '2026-12-01', 'ARPAUSD': '2026-12-01', 'ASTUSD': '2026-12-01', '00USD': '2026-12-01', 'ALEPHUSD': '2026-12-01', 'AEVOUSD': '2026-12-01', 'BALUSD': '2026-12-01', 'ALTUSD': '2026-12-01', 'ASTRUSD': '2026-12-01', 'BGBUSD': '2026-12-01', 'ALPHAUSD': '2026-12-01', 'ATLASUSD': '2026-12-01', 'ADXUSD': '2026-12-01', 'BADGERUSD': '2026-12-01'}
- `04:14:05` ✅ no symbol was refused, unread or left waiting: {}
- `04:14:05` ✅ the manifest is of the last day (2026-12-03T00:20:15+00:00)
- `04:14:05` FMP stopped quoting 4 of the 266 symbols kept (their newest day is over a month old): {'MAGICUSD': '2022-12-01', 'NANOUSD': '2024-10-06', 'COWUSD': '2025-12-12', 'DSHUSD': '2023-10-14'}
- `04:14:05` ✗ every symbol FMP still quotes reaches the day before its run, or the one before that: behind {'CLOUDUSD': '2026-11-20'}
- `04:14:05` ✅ a symbol left to the price bank is fresh there: stale {}
- `04:14:05`    AUDJPY: 3196 days, 2015-01-01 .. 2026-12-02; newest row {'date': '2026-12-02', 'open': 106.774, 'high': 106.842, 'low': 106.557, 'close': 106.644, 'volume': 13312.0}
- `04:14:05` ✅ AUDJPY: newest first, no day twice, no day still running
- `04:14:05`    BLURUSD: 1389 days, 2023-02-13 .. 2026-12-02; newest row {'date': '2026-12-02', 'open': 0.00399938, 'high': 0.00410268, 'low': 0.00380272, 'close': 0.003856, 'volume': 3931521.0}
- `04:14:05` ✅ BLURUSD: newest first, no day twice, no day still running
- `04:14:05`    BLZUSD: 1799 days, 2021-12-30 .. 2026-12-02; newest row {'date': '2026-12-02', 'open': 0.00645312, 'high': 0.00667, 'low': 0.00634188, 'close': 0.00667, 'volume': 19705.0}
- `04:14:05` ✅ BLZUSD: newest first, no day twice, no day still running
## 4. the coin market (1.1.0)

- `04:14:05` manifest: 362 coins of Massive's files ['2026-11-30', '2026-12-01']; kept here 266, left to the price bank 50, FMP has no history of 49 ['A8USD', 'ALEOUSD', 'ALT2612USD', 'APENFTUSD', 'BCHNUSD', 'BIGTIMEUSD', 'BODENUSD', 'CBETHUSD', 'COQUSD', 'CORECHAINUSD', 'DRVUSD', 'EURCUSD', 'EURQUSD', 'FWOGUSD', 'GOATUSD', 'GSTUSD', 'HFTUSD', 'HMSTRUSD', 'KARRATUSD', 'KMNOUSD', 'L3USD', 'LIFIIIUSD', 'LRDSUSD', 'MELANIAUSD', 'MEUSD', 'MOODENGUSD', 'NEIROUSD', 'PNUTUSD', 'PRCLUSD', 'PUFFERUSD']; first fills cut at a unit slip: {'XCNUSD': '2025-09-20', 'RAREUSD': '2025-10-30', 'WUSD': '2024-04-03', 'SAFEUSD': '2025-08-16', 'LUNAUSD': '2025-02-21', 'COWUSD': '2025-06-19', 'HFTUSD': '2026-11-06', 'WBTUSD': '2025-04-09', 'SDUSD': '2022-05-28', 'SHDWUSD': '2026-11-03', 'VARAUSD': '2026-08-19', 'SWEATUSD': '2026-05-09', 'IOTUSD': '2026-10-24', 'BTTUSD': '2022-07-07', 'POLISUSD': '2026-04-12'}
- `04:14:05` the day file: {"coins_with_a_history": 308, "massive_file_missing_days_running": 1, "built_beside_massive": ["2026-12-02", "2026-12-01"], "written_in_massives_place": [], "not_the_market": {}, "beside_massive": {"coins_built": 308, "coins_massive": 381, "on_both": 308, "close_within_1_percent": 275, "dollars_traded_over_massives_median": 27.65, "day": "2026-12-01"}, "waiting": "Massive's own file of 2026-12-02 is not there; the built one takes its place after 2 days running"}
- `04:14:05` built beside Massive's: ['2026-12-01', '2026-12-02']; in Massive's place: []; Massive's own newest day file: 2026-12-02
- `04:14:05` ✅ the market kept: 362 coins asked, 316 with a history
- `04:14:05` ✅ a day file was built beside Massive's (['2026-12-02', '2026-12-01']): 308 coins on both, the close within 1% on 275; FMP's dollars traded 27.65 times Massive's (median)
- `04:14:05` ✅ the built file stands in Massive's place only once Massive has missed two days (missing now: 1 days; in its place: 0 files)
- `04:14:05` ✅ 2026-12-02.json.gz: 257 coins, each X:<coin>USD with a close; e.g. [{'T': 'X:BLURUSD', 'v': 1019585321.576764, 'o': 0.00399938, 'c': 0.003856, 'h': 0.00410268, 'l': 0.00380272, 't': 1796255999999}]
- `04:14:05` ✅ a stranger asking the bucket for that file by name is refused (HTTP 403)
- `04:14:05` ✗ 1 finding(s)
