# ops 7908 - S&P 500 map recheck and industry leaders map

**Status:** success  
**Duration:** 112.0s  
**Finished:** 2026-12-14T20:10:07+00:00  

## Data

| day_live | generated | industries | leaders_as_of | live | session | size_source | tiles |
|---|---|---|---|---|---|---|---|
|  | 2026-12-14T20:09:22.315792+00:00 |  |  | {"session": "2026-12-14", "as_of": "2026-12-14T20:05:29+00:00", "n": 500, "note": "today's session still trading: prices about 15 minutes delayed"} | 2026-12-14 | FMP quote market cap (whole company, every share class), Polygon reference cap where FMP has none | 500 |
| 667 | 2026-12-14T20:09:28+00:00 | 142 | 2026-12-11 | True | 2026-12-14 |  | 667 |

## Log
- `20:09:17` justhodl-market-map code updated 2026-12-14T20:09:13+00:00
- `20:09:17` invoked justhodl-market-map
- `20:09:47` justhodl-market-map wrote data/industry-leaders-map.json
## S&P 500 market cap map

- `20:10:07` diagnostics ["sp500 constituents: 500", "upside rings: 6288 as of 2026-12-11", "ring for BRK-B from bank closes (260)", "ring for BF-B from bank closes (260)", "mcap cache: 541 cached, 2 refreshed", "rev cache: 528 cached, 12 refreshed (asof 2026-12-14)", "fmp quotes: 500 of 500", "today bar: session 2026-12-14, 12609 prices after the open (as of 2026-12-14T20:05:29+00:00)", "tiles: 500, FMP market caps 500, live prices 500", "cheap candidates: 25 (sector-relative P/S q20 + momentum)"]
- `20:10:07` ✅ Berkshire on the map: {"t": "BRK.B", "s": "Financials", "mc": 1194865850976, "c": 0.23, "w": -2.47, "m1": -4.71, "m3": 8.76, "m6": 13.42, "y1": 12.51, "hi": -5.21, "ps": 3.02, "rs": 16.07}
- `20:10:07` AAPL {"t": "AAPL", "s": "Technology", "mc": 4824981044000, "c": -1.94, "w": -4.97, "m1": -6.42, "m3": 0.23, "m6": 12.03, "y1": 19.34, "hi": -7.38, "ps": 10.69, "rs": 7.54}
- `20:10:07` MSFT {"t": "MSFT", "s": "Technology", "mc": 3189771381635.0005, "c": -2.29, "w": -6.26, "m1": -17.81, "m3": -13.53, "m6": 7.53, "y1": -10.17, "hi": -22.66, "ps": 10.02, "rs": -6.22}
- `20:10:07` NVDA {"t": "NVDA", "s": "Technology", "mc": 3032141558838, "c": -1.16, "w": -3.68, "m1": -24.15, "m3": -40.59, "m6": -40.67, "y1": -27.98, "hi": -47.31, "ps": 11.96, "rs": -33.28}
- `20:10:07` GOOGL {"t": "GOOGL", "s": "Communication Services", "mc": 3257033584600, "c": -0.2, "w": -6.76, "m1": -10.17, "m3": -22.22, "m6": -27.36, "y1": -13.25, "hi": -33.36, "ps": 7.71, "rs": -14.91}
- `20:10:07` AMZN {"t": "AMZN", "s": "Consumer Discretionary", "mc": 2744959454301, "c": 0.65, "w": -0.48, "m1": -5.02, "m3": 2.26, "m6": 3.25, "y1": 12.31, "hi": -10.56, "ps": 3.7, "rs": 9.57}
- `20:10:07` IBKR {"t": "IBKR", "s": "Financials", "mc": 133882693199, "c": 2.17, "w": 4.0, "m1": -3.12, "m3": -11.27, "m6": -15.06, "y1": 22.82, "hi": -19.76, "ps": 12.6, "rs": -3.96}
- `20:10:07` BX {"t": "BX", "s": "Financials", "mc": 129174514409, "c": -0.87, "w": -6.1, "m1": -5.3, "m3": -11.4, "m6": -9.93, "y1": -25.74, "hi": -31.34, "ps": 8.62, "rs": -4.09}
- `20:10:07` KMB {"t": "KMB", "s": "Consumer Staples", "mc": 34789093716, "c": -0.06, "w": -4.4, "m1": -2.43, "m3": 5.99, "m6": 1.4, "y1": 1.39, "hi": -8.85, "ps": 2.1, "rs": 13.3}
- `20:10:07` BF.B {"t": "BF.B", "s": "Consumer Staples", "mc": 13244937449, "c": -0.8, "w": -3.77, "m1": -4.76, "m3": 9.28, "m6": 6.2, "y1": -6.99, "hi": -7.59, "ps": 3.37, "rs": 16.59}
- `20:10:07` stale tiles: 0 []
- `20:10:07` ✅ tile count 500
## Industry leaders map

- `20:10:07` benchmark {"t": "SPY", "name": "S&P 500", "px": 701.715, "d": -0.51, "w": -3.13, "m": -7.18, "q": -7.31, "h": -4.92, "y": 2.58, "ad_label": "STRONG DISTRIBUTION", "off_high_pct": -9.77}
- `20:10:07` AAPL {"t": "AAPL", "n": "Apple Inc.", "sec": "Technology", "ind": "Consumer Electronics", "mc": 4826027362400, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 338.65, "d": -1.94, "w": -2.09, "m": -4.77, "q": 1.67, "h": 16.32, "y": 21.48, "vs_d": -1.43
- `20:10:07` NVDA {"t": "NVDA", "n": "NVIDIA Corporation", "sec": "Technology", "ind": "Semiconductors", "mc": 3037805000000, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 127.53, "d": -1.16, "w": -8.13, "m": -26.59, "q": -39.55, "h": -37.85, "y": -30.61, "vs_d"
- `20:10:07` BRK-B null
- `20:10:07` JPM {"t": "JPM", "n": "JPMorgan Chase & Co.", "sec": "Financial Services", "ind": "Banks - Diversified", "mc": 787202472300, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 302.9, "d": -2.14, "w": -4.7, "m": -11.79, "q": -13.49, "h": -5.56, "y": -2.3
- `20:10:07` XOM {"t": "XOM", "n": "Exxonmobil Holdings Corporation", "sec": "Energy", "ind": "Oil & Gas Integrated", "mc": 617063979104, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 152.54, "d": -0.83, "w": -6.01, "m": -8.5, "q": -7.6, "h": 3.76, "y": 27.61, 
- `20:10:07` LLY {"t": "LLY", "n": "Eli Lilly and Company", "sec": "Healthcare", "ind": "Drug Manufacturers - General", "mc": 1283000072536, "rank": 1, "rank_us": 1, "adr": false, "country": "US", "px": 1374.86, "d": -0.8, "w": -3.46, "m": -4.34, "q": 20.78, "h": 21.35, "y": 3
- `20:10:07` ✅ industry leaders map filled
