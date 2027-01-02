# ops 14830 - the held price lookup, read only

**Status:** success  
**Duration:** 5.3s  
**Finished:** 2026-12-22T09:46:43+00:00  

## Log
- `09:46:38` reserved now: 0
- `09:46:39` guard, held: [["justhodl-tv-bars", 0.46347, "2026-12-16T02:07:37.664209+00:00"]]
- `09:46:39` guard, released: {"at": "2026-12-15T23:51:40.146809+00:00", "mtd_at_release": 0.375811, "reason": "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"} | cap 50.0 | month to date 0.463
- `09:46:40` cost by day: {"2026-12-08": [882.0, 0.009783], "2026-12-09": [88.0, 0.002491], "2026-12-10": [547.0, 0.005013], "2026-12-11": [758.0, 0.00566], "2026-12-12": [19051.0, 0.134856], "2026-12-13": [14776.0, 0.10893], "2026-12-14": [239.0, 0.002435], "2026-12-15": [12164.0, 0.087374], "2026-12-16": [12038.0, 0.08766], "2026-12-17": null, "2026-12-18": null, "2026-12-19": null, "2026-12-20": null, "2026-12-21": null, "2026-12-22": null}
- `09:46:40` Invocations: [('12-13 09', 14602), ('12-14 09', 154), ('12-15 09', 24174)]
- `09:46:41` Throttles: [('12-13 09', 0), ('12-14 09', 0), ('12-15 09', 15936), ('12-16 09', 1450), ('12-17 09', 36668), ('12-18 09', 27774), ('12-19 09', 5372), ('12-20 09', 14286), ('12-21 09', 9790)]
- `09:46:41` Errors: [('12-13 09', 1), ('12-14 09', 0), ('12-15 09', 0), ('12-16 09', 0), ('12-17 09', 0), ('12-18 09', 0), ('12-19 09', 0), ('12-20 09', 0), ('12-21 09', 0)]
- `09:46:41` runs by hour, 3 days: []
- `09:46:41` index updated 2026-12-22T03:02:36+00:00, 309 symbols, 8748 failures
- `09:46:41` last try of each failed symbol, by day and answer: [('2026-12-16', 'tradingview refused', 2869), ('2026-12-15', 'tradingview refused', 654), ('2026-12-15', 'fmp-append: Malformed predecessor bars; existing bank preser', 2), ('2026-12-14', 'tradingview refused', 7), ('2026-12-13', 'tradingview refused', 1356), ('2026-12-12', 'tradingview refused', 1743), ('2026-12-11', 'tradingview refused', 89), ('2026-12-10', 'tradingview refused', 315), ('2026-12-09', 'tradingview refused', 19), ('2026-12-08', 'tradingview refused', 381), ('2026-12-07', 'tradingview refused', 151), ('2026-12-06', 'tradingview refused', 2), ('2026-11-27', 'tradingview refused', 1), ('2026-11-21', 'tradingview refused', 10), ('2026-11-20', 'tradingview refused', 1), ('2026-11-19', 'tradingview refused', 49), ('2026-11-18', 'tradingview refused', 2), ('2026-11-17', 'tradingview refused', 60), ('2026-11-11', 'tradingview refused', 5), ('2026-10-22', 'tradingview refused', 2), ('2026-10-21', 'tradingview refused', 1), ('2026-10-16', 'tradingview refused', 16)]
- `09:46:41` bank, last bar: [('2026-12-21', 285), ('2026-12-15', 9), ('2026-12-02', 1), ('2026-11-03', 1), ('2026-10-30', 1), ('2026-10-12', 1), ('2026-10-05', 1), ('2026-10-04', 3), ('2026-10-03', 1), ('2026-10-02', 3), ('2025-01-08', 1), ('2024-03-28', 1)]
- `09:46:41` behind by over 6 days (24): [('2022-12-11', 'X:PEPEUSD'), ('2024-03-28', 'US:NGE'), ('2025-01-08', 'US:FM'), ('2026-10-02', 'CME_MINI:ES1!'), ('2026-10-02', 'FX:EURUSD'), ('2026-10-02', 'HKEX:700'), ('2026-10-03', 'C:BRLUSD'), ('2026-10-04', 'COINBASE:BTCUSD'), ('2026-10-04', 'COINBASE:ETHUSD'), ('2026-10-04', 'X:BTCUSD'), ('2026-10-05', 'US:PSKY'), ('2026-10-12', 'US:HEPA'), ('2026-10-30', 'US:KVUE'), ('2026-11-03', 'US:SBTU'), ('2026-12-02', 'US:BNT'), ('2026-12-15', 'I:NDX'), ('2026-12-15', 'I:SPX'), ('2026-12-15', 'SSE:000001'), ('2026-12-15', 'TVC:US10Y'), ('2026-12-15', 'US:^IRX'), ('2026-12-15', 'US:^MOVE'), ('2026-12-15', 'US:^TNX'), ('2026-12-15', 'US:^TYX'), ('2026-12-15', 'XETR:DAX')]
- `09:46:41` bank files by day written: [('12-22', 612), ('12-15', 10), ('12-02', 1), ('11-19', 2), ('11-05', 3), ('11-03', 1), ('10-30', 1), ('10-12', 1), ('10-08', 1), ('10-07', 3), ('10-06', 1), ('10-04', 7), ('09-12', 1), ('09-11', 1), ('09-04', 1), ('09-03', 4)]
- `09:46:42` log 12-16 01:34 START RequestId: 23268a23-1e5d-4af3-9711-bd841d13a6d9 Version: $LATEST
- `09:46:42` log 12-16 01:34 END RequestId: 23268a23-1e5d-4af3-9711-bd841d13a6d9
- `09:46:42` log 12-16 01:34 REPORT RequestId: 23268a23-1e5d-4af3-9711-bd841d13a6d9	Duration: 519.03 ms	Billed Duration: 520 ms	Memory Size: 1024 MB	Max Memory Used: 112 MB	
XRAY TraceId: 1-6b21ea8d-0de1c91327
- `09:46:42` log 12-16 01:34 START RequestId: b5aea7b9-aaad-4d43-a12a-8d6c9277c69e Version: $LATEST
- `09:46:42` log 12-16 01:34 END RequestId: b5aea7b9-aaad-4d43-a12a-8d6c9277c69e
- `09:46:42` log 12-16 01:34 REPORT RequestId: b5aea7b9-aaad-4d43-a12a-8d6c9277c69e	Duration: 531.61 ms	Billed Duration: 532 ms	Memory Size: 1024 MB	Max Memory Used: 112 MB	
XRAY TraceId: 1-6b21ea8e-1b8dbc4659
- `09:46:43` log 12-16 01:34 START RequestId: 9d86895c-9024-4fd8-b3f6-488bd1057632 Version: $LATEST
- `09:46:43` log 12-16 01:34 END RequestId: 9d86895c-9024-4fd8-b3f6-488bd1057632
- `09:46:43` log 12-16 01:34 REPORT RequestId: 9d86895c-9024-4fd8-b3f6-488bd1057632	Duration: 321.34 ms	Billed Duration: 322 ms	Memory Size: 1024 MB	Max Memory Used: 113 MB	
XRAY TraceId: 1-6b21ea8d-39b0fc9c2e
- `09:46:43` log 12-16 01:34 START RequestId: 2ef262ff-ae00-48c0-807a-82a9d381e2d9 Version: $LATEST
- `09:46:43` log 12-16 01:34 END RequestId: 2ef262ff-ae00-48c0-807a-82a9d381e2d9
- `09:46:43` log 12-16 01:34 REPORT RequestId: 2ef262ff-ae00-48c0-807a-82a9d381e2d9	Duration: 310.39 ms	Billed Duration: 311 ms	Memory Size: 1024 MB	Max Memory Used: 113 MB	
XRAY TraceId: 1-6b21ea8e-2d8803fb7f
- `09:46:43` log 12-16 01:34 START RequestId: c39593dc-397f-49b4-9cad-33e39a09a143 Version: $LATEST
- `09:46:43` log 12-16 01:34 END RequestId: c39593dc-397f-49b4-9cad-33e39a09a143
- `09:46:43` log 12-16 01:34 REPORT RequestId: c39593dc-397f-49b4-9cad-33e39a09a143	Duration: 352.68 ms	Billed Duration: 353 ms	Memory Size: 1024 MB	Max Memory Used: 112 MB	
XRAY TraceId: 1-6b21ea8e-210897631f
- `09:46:43` log 12-16 01:34 START RequestId: 0194199c-3e60-406a-b677-b846d17b99cd Version: $LATEST
- `09:46:43` log 12-16 01:34 END RequestId: 0194199c-3e60-406a-b677-b846d17b99cd
- `09:46:43` log 12-16 01:34 REPORT RequestId: 0194199c-3e60-406a-b677-b846d17b99cd	Duration: 348.06 ms	Billed Duration: 349 ms	Memory Size: 1024 MB	Max Memory Used: 112 MB	
XRAY TraceId: 1-6b21ea8e-1a2690b307
