# ops 7906 - heat map accuracy: catch-up runs and checks, industry leaders map

**Status:** failure  
**Duration:** 816.2s  
**Finished:** 2026-12-14T20:06:02+00:00  

## Data

| as_of | day_live | eff_rank | engines | generated | industries | leaders_as_of | live | nulls | session | size_source | tiles | zeros |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  | 2026-12-14T20:05:33.581862+00:00 |  |  | {"session": "2026-12-14", "as_of": "2026-12-14T20:05:29+00:00", "n": 498, "note": "today's session still trading: prices about 15 minutes delayed"} |  | 2026-12-14 | FMP quote market cap (whole company, every share class), Polygon reference cap where FMP has none | 498 |  |
| {'fund': '2026-12-14', 'coin': '2026-12-11', 'fx': '2026-12-13', 'fut': '2026-12-11', 'idx': '2026-12-13', 'funds_forming': 216, 'funds_forming_as_of': '2026-12-14T19:50:30+00:00', 'bank_last_session': '2026-12-11', 'coin_listing_day': '2026-12-13'} |  |  |  | 2026-12-14T19:54:30.756045+00:00 |  |  |  |  |  |  |  |  |
|  |  |  |  | 2026-12-14T19:54:30.303679+00:00 |  |  |  |  |  |  |  |  |
| 2026-12-14T19:54:30.761742+00:00 |  | None | 2 |  |  |  |  | 0 |  |  |  | 0 |
|  | 667 |  |  | 2026-12-14T20:05:39+00:00 | 142 | 2026-12-11 | True |  | 2026-12-14 |  | 667 |  |

## Log
- `19:52:26` justhodl-crypto-intel code updated 2026-12-14T19:52:18+00:00
- `19:52:57` justhodl-global-macro code updated 2026-12-14T19:52:37+00:00
- `19:52:57` justhodl-global-markets code updated 2026-12-14T19:52:48+00:00
- `19:53:28` justhodl-market-map code updated 2026-12-14T19:53:24+00:00
- `19:53:58` justhodl-regime-map code updated 2026-12-14T19:53:52+00:00
- `19:54:29` justhodl-signal-orthogonality code updated 2026-12-14T19:54:23+00:00
- `19:54:29` invoked justhodl-market-map
- `19:54:29` invoked justhodl-global-macro
- `19:54:29` invoked justhodl-regime-map
- `19:54:29` invoked justhodl-global-markets
- `19:54:29` invoked justhodl-crypto-intel
- `19:54:29` invoked justhodl-signal-orthogonality
- `19:54:59` justhodl-global-macro wrote data/global-macro.json
- `19:54:59` justhodl-regime-map wrote data/regime-map.json
- `19:55:00` justhodl-crypto-intel wrote crypto-intel.json
- `19:55:00` justhodl-signal-orthogonality wrote data/signal-orthogonality.json
- `19:55:30` justhodl-global-markets wrote data/global-markets.json
- `20:06:01` justhodl-market-map wrote data/industry-leaders-map.json
## S&P 500 market cap map

- `20:06:01` ✗ Berkshire on the map: missing
- `20:06:01` AAPL {"t": "AAPL", "s": "Technology", "mc": 4826823726960, "c": -1.94, "w": -4.97, "m1": -6.42, "m3": 0.23, "m6": 12.03, "y1": 19.34, "hi": -7.38, "ps": 10.69, "rs": 7.54}
- `20:06:01` MSFT {"t": "MSFT", "s": "Technology", "mc": 3191999147983.0005, "c": -2.29, "w": -6.26, "m1": -17.81, "m3": -13.53, "m6": 7.53, "y1": -10.17, "hi": -22.66, "ps": 10.03, "rs": -6.22}
- `20:06:01` NVDA {"t": "NVDA", "s": "Technology", "mc": 3037564022064, "c": -1.16, "w": -3.68, "m1": -24.15, "m3": -40.59, "m6": -40.67, "y1": -27.98, "hi": -47.31, "ps": 11.98, "rs": -33.28}
- `20:06:01` GOOGL {"t": "GOOGL", "s": "Communication Services", "mc": 3259038233952.9995, "c": -0.2, "w": -6.76, "m1": -10.17, "m3": -22.22, "m6": -27.36, "y1": -13.25, "hi": -33.36, "ps": 7.71, "rs": -14.91}
- `20:06:01` AMZN {"t": "AMZN", "s": "Consumer Discretionary", "mc": 2746527400000, "c": 0.65, "w": -0.48, "m1": -5.02, "m3": 2.26, "m6": 3.25, "y1": 12.31, "hi": -10.56, "ps": 3.7, "rs": 9.57}
- `20:06:01` IBKR {"t": "IBKR", "s": "Financials", "mc": 134248981664, "c": 2.17, "w": 4.0, "m1": -3.12, "m3": -11.27, "m6": -15.06, "y1": 22.82, "hi": -19.76, "ps": 12.64, "rs": -3.96}
- `20:06:01` BX {"t": "BX", "s": "Financials", "mc": 129409816921, "c": -0.87, "w": -6.1, "m1": -5.3, "m3": -11.4, "m6": -9.93, "y1": -25.74, "hi": -31.34, "ps": 8.63, "rs": -4.09}
- `20:06:01` KMB {"t": "KMB", "s": "Consumer Staples", "mc": 34784038515, "c": -0.06, "w": -4.4, "m1": -2.43, "m3": 5.99, "m6": 1.4, "y1": 1.39, "hi": -8.85, "ps": 2.1, "rs": 13.3}
- `20:06:01` stale tiles: 0 []
- `20:06:01` ✗ tile count 498
## Global macro

- `20:06:01` US pmi=null fx=null comp=50.1 MIXED
- `20:06:01` DE pmi={"value": -14.15, "level": 95.5, "unit": "% y/y", "label": "Manufacturing output, year on year", "series": "DEUPRMNTO01I fx={"pair": "DEXUSEU", "change_pct": -6.76, "score_0_100": 16.2} comp=28.0 COLD
- `20:06:01` IT pmi=null fx={"pair": "DEXUSEU", "change_pct": -6.76, "score_0_100": 16.2} comp=28.5 COLD
- `20:06:01` GB pmi={"value": -6.05, "level": 112.5, "unit": "% y/y", "label": "Manufacturing output, year on year", "series": "GBRPRMNTO01I fx={"pair": "DEXUSUK", "change_pct": -4.01, "score_0_100": 30.0} comp=41.6 COLD
- `20:06:01` FR pmi={"value": -4.67, "level": 104.6, "unit": "% y/y", "label": "Manufacturing output, year on year", "series": "FRAPRMNTO01I fx={"pair": "DEXUSEU", "change_pct": -6.76, "score_0_100": 16.2} comp=32.0 COLD
- `20:06:01` CN pmi=null fx={"pair": "DEXCHUS", "change_pct": 0.53, "score_0_100": 52.7} comp=33.0 COLD
- `20:06:01` ES pmi=null fx={"pair": "DEXUSEU", "change_pct": -6.76, "score_0_100": 16.2} comp=24.1 COLD
- `20:06:01` KR pmi=null fx={"pair": "DEXKOUS", "change_pct": 1.67, "score_0_100": 58.3} comp=51.5 MIXED
- `20:06:01` JP pmi={"value": -6.73, "level": 99.3, "unit": "% y/y", "label": "Manufacturing output, year on year", "series": "JPNPRMNTO01IX fx={"pair": "DEXJPUS", "change_pct": -4.59, "score_0_100": 27.0} comp=35.6 COLD
- `20:06:01` AU pmi=null fx={"pair": "DEXUSAL", "change_pct": -8.62, "score_0_100": 6.9} comp=32.7 COLD
- `20:06:01` CA pmi=null fx={"pair": "DEXCAUS", "change_pct": -2.85, "score_0_100": 35.8} comp=40.6 COLD
- `20:06:01` IN pmi=null fx={"pair": "DEXINUS", "change_pct": 2.23, "score_0_100": 61.1} comp=71.8 HOT
- `20:06:01` BR pmi=null fx={"pair": "DEXBZUS", "change_pct": -11.22, "score_0_100": 0} comp=20.5 COLD
- `20:06:01` MX pmi=null fx={"pair": "DEXMXUS", "change_pct": -16.87, "score_0_100": 0} comp=39.6 COLD
- `20:06:01` CH pmi=null fx={"pair": "DEXSZUS", "change_pct": -5.04, "score_0_100": 24.8} comp=46.7 MIXED
- `20:06:01` ✅ countries with mfg output y/y: 4
## Risk map (regime-map)

- `20:06:02` ✅ rows with 1M move over 300%: []
- `20:06:02` JUP absent
## Global markets

- `20:06:02` ACWI {"last_date": "2026-12-14"}
- `20:06:02` SPY {"last_date": "2026-12-14"}
- `20:06:02` QQQ {"last_date": "2026-12-14"}
- `20:06:02` IWM {"last_date": "2026-12-14"}
- `20:06:02` EFA {"last_date": "2026-12-14"}
## Crypto intel

- `20:06:02` ✅ Top coins: status ok, 25 coins, source None
- `20:06:02` global_market {"status": "ok", "total_mcap": 1744446902463, "total_mcap_fmt": "$1.74T", "total_volume": 52745346164, "total_volume_fmt": "$52.75B", "btc_dominance": 54.0, "eth_dominance": 10.2, "mcap_change_24h": -2.97, "active_coins": 20828}
## Signal orthogonality

## Industry leaders map

- `20:06:02` benchmark {"t": "SPY", "name": "S&P 500", "px": 701.715, "d": -0.51, "w": -3.13, "m": -7.18, "q": -7.31, "h": -4.92, "y": 2.58, "ad_label": "STRONG DISTRIBUTION", "off_high_pct": -9.77}
- `20:06:02` AAPL {"t": "AAPL", "n": "Apple Inc.", "sec": "Technology", "ind": "Consumer Electronics", "mc": 4826027362400, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 338.65, "d": -1.94, "w": -2.09, "m": -4.77, "q": 1.67, "h": 16.32, "y": 21.48, "vs_d": -1.43
- `20:06:02` NVDA {"t": "NVDA", "n": "NVIDIA Corporation", "sec": "Technology", "ind": "Semiconductors", "mc": 3037805000000, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 127.53, "d": -1.16, "w": -8.13, "m": -26.59, "q": -39.55, "h": -37.85, "y": -30.61, "vs_d"
- `20:06:02` BRK-B null
- `20:06:02` JPM {"t": "JPM", "n": "JPMorgan Chase & Co.", "sec": "Financial Services", "ind": "Banks - Diversified", "mc": 787202472300, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 302.9, "d": -2.14, "w": -4.7, "m": -11.79, "q": -13.49, "h": -5.56, "y": -2.3
- `20:06:02` XOM {"t": "XOM", "n": "Exxonmobil Holdings Corporation", "sec": "Energy", "ind": "Oil & Gas Integrated", "mc": 617063979104, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 152.54, "d": -0.83, "w": -6.01, "m": -8.5, "q": -7.6, "h": 3.76, "y": 27.61, 
- `20:06:02` LLY {"t": "LLY", "n": "Eli Lilly and Company", "sec": "Healthcare", "ind": "Drug Manufacturers - General", "mc": 1283000072536, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 1374.86, "d": -0.8, "w": -3.46, "m": -4.34, "q": 20.78, "h": 21.35, "y": 3
- `20:06:02` ✅ industry leaders map filled
