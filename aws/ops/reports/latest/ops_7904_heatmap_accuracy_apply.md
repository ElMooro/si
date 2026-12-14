# ops 7904 - heat map accuracy: catch-up runs and checks

**Status:** failure  
**Duration:** 1220.2s  
**Finished:** 2026-12-14T19:32:03+00:00  

## Data

| as_of | eff_rank | engines | generated | live | nulls | session | size_source | tiles | zeros |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 2026-12-14T19:30:30.769836+00:00 | null |  | 2026-12-11 | None | 498 |  |
| {'fund': '2026-12-12', 'coin': '2026-12-11', 'fx': '2026-12-11', 'fut': '2026-12-11', 'idx': '2026-12-11', 'funds_forming': 0, 'funds_forming_as_of': None, 'bank_last_session': '2026-12-12', 'coin_listing_day': '2026-12-12'} |  |  | 2026-12-13T21:00:48.264649+00:00 |  |  |  |  |  |  |
|  |  |  | 2026-12-13T23:46:33.764866+00:00 |  |  |  |  |  |  |
| 2026-12-13T09:45:26.962411+00:00 | None | 2 |  |  | 0 |  |  |  | 0 |

## Log
- `19:32:01` ✗ justhodl-crypto-intel still carries old code
- `19:32:01` ✗ justhodl-global-macro still carries old code
- `19:32:01` ✗ justhodl-global-markets still carries old code
- `19:32:01` ✗ justhodl-market-map still carries old code
- `19:32:01` ✗ justhodl-regime-map still carries old code
- `19:32:01` ✗ justhodl-signal-orthogonality still carries old code
## S&P 500 market cap map

- `19:32:02` ✗ Berkshire on the map: missing
- `19:32:02` AAPL {"t": "AAPL", "s": "Technology", "mc": 4921323434300.0, "c": -0.81, "w": -2.09, "m1": -4.77, "m3": 1.67, "m6": 16.32, "y1": 21.8, "hi": -5.55, "ps": 10.9, "rs": 8.98}
- `19:32:02` MSFT {"t": "MSFT", "s": "Technology", "mc": 3266857245370.32, "c": -0.38, "w": -2.24, "m1": -15.58, "m3": -12.96, "m6": 12.58, "y1": -9.01, "hi": -20.85, "ps": 10.26, "rs": -5.65}
- `19:32:02` NVDA {"t": "NVDA", "s": "Technology", "mc": 3079466910000.0, "c": 1.56, "w": -8.13, "m1": -26.59, "m3": -39.55, "m6": -37.85, "y1": -29.51, "hi": -46.69, "ps": 12.15, "rs": -32.24}
- `19:32:02` GOOGL {"t": "GOOGL", "s": "Communication Services", "mc": 3305241900000.0, "c": -1.15, "w": -5.8, "m1": -8.38, "m3": -23.05, "m6": -25.25, "y1": -13.95, "hi": -33.22, "ps": 7.82, "rs": -15.74}
- `19:32:02` AMZN {"t": "AMZN", "s": "Consumer Discretionary", "mc": 2729127977051.34, "c": 1.0, "w": -0.84, "m1": -5.18, "m3": -0.45, "m6": 5.8, "y1": 9.6, "hi": -11.14, "ps": 3.67, "rs": 6.86}
- `19:32:02` IBKR {"t": "IBKR", "s": "Financials", "mc": 34943364978.88, "c": -0.27, "w": 2.77, "m1": -6.51, "m3": -15.02, "m6": -15.08, "y1": 16.74, "hi": -21.46, "ps": 3.29, "rs": -7.71}
- `19:32:02` BX {"t": "BX", "s": "Financials", "mc": 89545782816.75, "c": 0.72, "w": -7.08, "m1": -7.18, "m3": -11.72, "m6": -7.77, "y1": -26.51, "hi": -30.73, "ps": 5.98, "rs": -4.41}
- `19:32:02` KMB {"t": "KMB", "s": "Consumer Staples", "mc": 64221121610.1, "c": 0.85, "w": -4.66, "m1": -3.87, "m3": 5.61, "m6": 2.31, "y1": 1.16, "hi": -8.79, "ps": 3.88, "rs": 12.92}
- `19:32:02` stale tiles: 0 []
- `19:32:02` ✗ tile count 498
## Global macro

- `19:32:02` FR pmi={"value": 104.6, "score_0_100": 100} fx={"pair": "DEXUSEU", "change_pct": 6.76, "score_0_100": 83.8} comp=61.2 MIXED
- `19:32:02` DE pmi={"value": 95.5, "score_0_100": 100} fx={"pair": "DEXUSEU", "change_pct": 6.76, "score_0_100": 83.8} comp=62.3 MIXED
- `19:32:02` US pmi=null fx=null comp=52.1 MIXED
- `19:32:02` ES pmi=null fx={"pair": "DEXUSEU", "change_pct": 6.76, "score_0_100": 83.8} comp=42.4 COLD
- `19:32:02` GB pmi={"value": 112.5, "score_0_100": 100} fx={"pair": "DEXUSUK", "change_pct": 4.01, "score_0_100": 70.0} comp=66.5 HOT
- `19:32:02` IT pmi=null fx={"pair": "DEXUSEU", "change_pct": 6.76, "score_0_100": 83.8} comp=47.1 MIXED
- `19:32:02` CN pmi=null fx={"pair": "DEXCHUS", "change_pct": -0.53, "score_0_100": 47.3} comp=34.8 COLD
- `19:32:02` KR pmi=null fx={"pair": "DEXKOUS", "change_pct": -1.67, "score_0_100": 41.7} comp=47.4 MIXED
- `19:32:02` AU pmi=null fx={"pair": "DEXUSAL", "change_pct": 8.62, "score_0_100": 93.1} comp=64.5 MIXED
- `19:32:02` CA pmi=null fx={"pair": "DEXCAUS", "change_pct": 2.85, "score_0_100": 64.2} comp=48.7 MIXED
- `19:32:02` JP pmi={"value": 99.3, "score_0_100": 100} fx={"pair": "DEXJPUS", "change_pct": 4.59, "score_0_100": 73.0} comp=62.4 MIXED
- `19:32:02` IN pmi=null fx={"pair": "DEXINUS", "change_pct": -2.23, "score_0_100": 38.9} comp=62.8 MIXED
- `19:32:02` CH pmi=null fx={"pair": "DEXSZUS", "change_pct": 5.04, "score_0_100": 75.2} comp=65.7 HOT
- `19:32:02` MX pmi=null fx={"pair": "DEXMXUS", "change_pct": 16.87, "score_0_100": 100} comp=73.7 HOT
- `19:32:02` BR pmi=null fx={"pair": "DEXBZUS", "change_pct": 11.22, "score_0_100": 100} comp=53.8 MIXED
- `19:32:02` ⚠ countries with mfg output y/y: 0
## Risk map (regime-map)

- `19:32:02` ✅ rows with 1M move over 300%: []
- `19:32:02` JUP absent
## Global markets

- `19:32:02` ACWI {"last_date": "2026-12-12"}
- `19:32:02` SPY {"last_date": "2026-12-12"}
- `19:32:02` QQQ {"last_date": "2026-12-12"}
- `19:32:02` IWM {"last_date": "2026-12-12"}
- `19:32:02` EFA {"last_date": "2026-12-12"}
## Crypto intel

- `19:32:03` ✗ Top coins: status error, 0 coins, source None
- `19:32:03` global_market {"status": "error"}
## Signal orthogonality

