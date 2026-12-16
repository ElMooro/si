# ops 8481 - ETF, bond, commodity and crypto treemaps

**Status:** success  
**Duration:** 1401.4s  
**Finished:** 2026-12-16T16:26:29+00:00  

## Data

| as_of | live | n_live | size | sp500_as_of | sp500_tiles | sp500_version | tiles |
|---|---|---|---|---|---|---|---|
|  |  |  |  | 2026-12-16 | 500 | 1.4.0 |  |
| 2026-12-16 | True | 931 | Fund assets |  |  |  | 934 |
| 2026-12-16 | True | 384 | Fund assets |  |  |  | 387 |
| 2026-12-15 | True | 28 | Futures open interest ($) |  |  |  | 28 |
| 2026-12-15 | True | 103 | Market value |  |  |  | 150 |

## Log
- `16:26:16` code updated 2026-12-16T16:26:09+00:00
- `16:26:28` [leaders-map] tiles=663 live=663 session=2026-12-16
- `16:26:28` [asset-maps] etf 934; bond 387; commodity 28 live 28; crypto 150 live 103
- `16:26:28` [map] tiles=500 size=market_cap breadth 1/276 groups=11 11.5s
- `16:26:28` REPORT RequestId: c5a56f72-46a7-49f1-b3f4-514ce8d3eb52	Duration: 11559.31 ms	Billed Duration: 12210 ms	Memory Size: 1024 MB	Max Memory Used: 258 MB	Init Duration: 649.79 ms	
- `16:26:28` ✅ run finished cleanly
- `16:26:28` ✅ S&P 500 map still written 2026-12-16T16:26:27+00:00
## etf map

- `16:26:29` ✅ data/etf-map.json written 2026-12-16T16:26:28+00:00, 174 KB
- `16:26:29` total {"n": 934, "sz": 14410347738529.0, "up": 346, "down": 567, "c": -0.1, "w": -4.48, "m1": -5.46, "m3": -9.18, "m6": -8.01, "y1": 0.48}
- `16:26:29` Equity                       n=649  size 11710.5 B 1D -0.01  1W -5.27  1M -6.44  3M -10.55
- `16:26:29` Fixed Income                 n=226  size 2229.7  B 1D -0.13  1W 0.17   1M 0.57   3M -0.32
- `16:26:29` Commodities                  n=20   size 272.6   B 1D -2.21  1W -7.04  1M -7.62  3M -19.4
- `16:26:29` Multi Asset                  n=18   size 49.7    B 1D 0.13   1W -3.4   1M -4.13  3M -6.5
- `16:26:29` Real Estate                  n=12   size 83.4    B 1D -0.64  1W -2.28  1M -2.6   3M -0.13
- `16:26:29` Currency                     n=8    size 58.5    B 1D -5.83  1W -14.43 1M -33.85 3M -37.72
- `16:26:29` Other                        n=1    size 5.9     B 1D -2.38  1W -8.52  1M -7.35  3M -24.29
- `16:26:29` {"t": "VOO", "n": "Vanguard S&P 500 ETF", "g": "Equity", "g2": "Size and Style", "sz": 1072498226302.0, "px": 633.51, "c": 0.08, "w": -4.89, "m1": -6.87, "m3": -9.63, "m6": -7.03, "y1": 1.49, "f5": 17182.6}
- `16:26:29` {"t": "IVV", "n": "iShares Core S&P 500 ETF", "g": "Equity", "g2": "Size and Style", "sz": 781805903894.0, "px": 689.44, "c": 0.07, "w": -5.27, "m1": -7.25, "m3": -9.77, "m6": -7.16, "y1": 1.41, "f5": -20583.5}
- `16:26:29` {"t": "SPY", "n": "SPDR S&P 500 ETF Trust", "g": "Equity", "g2": "Size and Style", "sz": 727341706339.0, "px": 689.23, "c": 0.1, "w": -4.9, "m1": -6.85, "m3": -9.62, "m6": -6.98, "y1": 1.53, "f5": -16859.3}
- `16:26:29` {"t": "VTI", "n": "Vanguard Total Stock Market ETF", "g": "Equity", "g2": "Broad Equity", "sz": 673543911692.0, "px": 340.45, "c": 0.06, "w": -4.89, "m1": -6.55, "m3": -9.3, "m6": -6.92, "y1": 1.82, "f5": 1848.1}
- `16:26:29` {"t": "QQQ", "n": "Invesco QQQ", "g": "Equity", "g2": "Size and Style", "sz": 440340123350.0, "px": 629.81, "c": 0.52, "w": -3.65, "m1": -4.83, "m3": -12.15, "m6": -12.83, "y1": 2.95, "f5": 3300.0}
- `16:26:29` {"t": "VEA", "n": "Vanguard FTSE Developed Markets ETF", "g": "Equity", "g2": "Broad Equity", "sz": 227014803321.0, "px": 63.965, "c": -0.74, "w": -6.11, "m1": -6.24, "m3": -11.34, "m6": -11.16, "y1": 2.41, "f5": 548.6}
- `16:26:29` {"t": "VUG", "n": "Vanguard Growth ETF", "g": "Equity", "g2": "Size and Style", "sz": 211244552265.0, "px": 76.425, "c": 0.16, "w": -4.58, "m1": -6.93, "m3": -13.58, "m6": -10.73, "y1": -5.27, "f5": 681.9}
- `16:26:29` {"t": "VTV", "n": "Vanguard Value ETF", "g": "Equity", "g2": "Size and Style", "sz": 193617550633.0, "px": 212.7, "c": 0.1, "w": -5.13, "m1": -6.33, "m3": -4.09, "m6": -1.57, "y1": 11.15, "f5": 332.4}
- `16:26:29` {"t": "IEFA", "n": "iShares Core MSCI EAFE ETF", "g": "Equity", "g2": "Broad Equity", "sz": 180808035584.0, "px": 88.47, "c": -0.87, "w": -6.66, "m1": -7.39, "m3": -10.57, "m6": -8.61, "y1": 0.15, "f5": 0.0}
- `16:26:29` {"t": "SPYM", "n": "State Street SPDR Portfolio S&P 500 ETF", "g": "Equity", "g2": "Size and Style", "sz": 175605593429.0, "px": 80.805, "c": 0.07, "w": -5.26, "m1": -7.23, "m3": -9.77, "m6": -7.12, "y1": 1.17, "f5": 2196.3}
- `16:26:29` {"t": "BND", "n": "Vanguard Total Bond Market ETF", "g": "Fixed Income", "g2": "Broad Debt", "sz": 167292826580.0, "px": 71.4286, "c": -0.17, "w": 0.42, "m1": 1.15, "m3": -0.06, "m6": -2.34, "y1": -3.81, "f5": 494.8}
- `16:26:29` {"t": "VXUS", "n": "Vanguard Total International Stock ETF", "g": "Equity", "g2": "Broad Equity", "sz": 160236708335.0, "px": 76.235, "c": -0.46, "w": -5.52, "m1": -5.87, "m3": -11.87, "m6": -11.51, "y1": 1.03, "f5": 129.1}
- `16:26:29` sources [{"name": "Fund assets, asset class and category: justhodl-smart-money-footprints (issuer data)", "doc": "data/smart-money-footprints/etfs.json", "as_of": "2026-12-14"}, {"name": "Prices: upside desk close rings + today's forming bar (Massive / Polygon)", "doc": "data/_upside/state.json.gz", "as_of": "2026-12-16"}]
- `16:26:29` ✅ etf map has 934 tiles (want 700+)
- `16:26:29` ✅ largest first, every tile sized
- `16:26:29` ✅ 0 tiles without a 1-day move
- `16:26:29` ✅ unusual 1-day moves: []
## bond map

- `16:26:29` ✅ data/bond-map.json written 2026-12-16T16:26:28+00:00, 80 KB
- `16:26:29` total {"n": 387, "sz": 2321416217820.0, "up": 112, "down": 254, "c": -0.13, "w": 0.15, "m1": 0.54, "m3": -0.36, "m6": -2.44, "y1": -3.5}
- `16:26:29` Treasuries                   n=57   size 625.5   B 1D -0.15  1W 0.36   1M 0.91   3M 0.2
- `16:26:29` Inflation-protected          n=13   size 60.7    B 1D -0.04  1W 0.13   1M 0.14   3M -0.88
- `16:26:29` Mortgage & securitized       n=21   size 100.3   B 1D -0.14  1W 0.53   1M 1.27   3M 2.81
- `16:26:29` Investment-grade corporate   n=61   size 296.0   B 1D -0.19  1W -0.01  1M 0.31   3M -1.48
- `16:26:29` High yield                   n=45   size 123.1   B 1D -0.14  1W -0.58  1M -1.25  3M -3.54
- `16:26:29` Loans & CLOs                 n=18   size 73.7    B 1D -0.01  1W 0.06   1M -0.06  3M -0.37
- `16:26:29` Municipals                   n=59   size 199.7   B 1D 0.1    1W -0.51  1M -1.02  3M -0.6
- `16:26:29` Aggregate                    n=71   size 611.2   B 1D -0.18  1W 0.34   1M 1.02   3M -0.28
- `16:26:29` International & EM           n=26   size 153.1   B 1D -0.11  1W 0.13   1M 1.0    3M 0.47
- `16:26:29` Strategy & other             n=16   size 78.1    B 1D -0.11  1W 0.12   1M 0.37   3M -1.11
- `16:26:29` {"t": "BND", "n": "Vanguard Total Bond Market ETF", "g": "Aggregate", "g2": "Broad Debt / Investment Grade", "sz": 167292826580.0, "px": 71.4286, "c": -0.17, "w": 0.42, "m1": 1.15, "m3": -0.06, "m6": -2.34, "y1": -3.81, "f5": 494.8}
- `16:26:29` {"t": "AGG", "n": "iShares Core U.S. Aggregate Bond ETF", "g": "Aggregate", "g2": "Broad Debt / Investment Grade", "sz": 139646755387.0, "px": 96.294, "c": -0.18, "w": 0.4, "m1": 1.2, "m3": -0.04, "m6": -2.35, "y1": -3.8, "f5": 538.9}
- `16:26:29` {"t": "SGOV", "n": "iShares 0-3 Month Treasury Bond ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 124834826937.0, "px": 100.5738, "c": 0.0, "w": 0.08, "m1": -0.01, "m3": 0.01, "m6": 0.02, "y1": 0.03, "f5": 2090.6}
- `16:26:29` {"t": "BNDX", "n": "Vanguard Total International Bond ETF", "g": "International & EM", "g2": "Broad Debt / Investment Grade", "sz": 85056521862.0, "px": 48.0949, "c": -0.05, "w": 0.55, "m1": 1.85, "m3": 2.09, "m6": -0.45, "y1": -2.44, "f5": 8.5}
- `16:26:29` {"t": "VCIT", "n": "Vanguard Intermediate-Term Corporate Bond ETF", "g": "Investment-grade corporate", "g2": "Corporate / Investment Grade", "sz": 68710307437.0, "px": 79.2443, "c": -0.23, "w": 0.11, "m1": 0.72, "m3": -0.92, "m6": -3.62, "y1": -5.56, "f5": -78.4}
- `16:26:29` {"t": "BIL", "n": "SPDR Bloomberg 1-3 Month T-Bill ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 53246010341.0, "px": 91.535, "c": 0.01, "w": 0.07, "m1": -0.02, "m3": 0.01, "m6": 0.01, "y1": -0.08, "f5": 1036.7}
- `16:26:29` {"t": "VTEB", "n": "Vanguard Tax-Exempt Bond ETF", "g": "Municipals", "g2": "Municipals / Broad Municipals", "sz": 53182897461.0, "px": 48.085, "c": 0.14, "w": -0.61, "m1": -1.08, "m3": -0.63, "m6": -4.38, "y1": -4.4, "f5": 182.6}
- `16:26:29` {"t": "MUB", "n": "iShares National Muni Bond ETF", "g": "Municipals", "g2": "Municipals / Broad Municipals", "sz": 52228951641.0, "px": 102.635, "c": 0.07, "w": -0.37, "m1": -0.86, "m3": -0.51, "m6": -4.06, "y1": -4.07, "f5": 49.8}
- `16:26:29` {"t": "TLT", "n": "iShares 20+ Year Treasury Bond ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 51520542790.0, "px": 81.7386, "c": -0.72, "w": 0.82, "m1": 2.97, "m3": -0.05, "m6": -5.32, "y1": -6.99, "f5": 796.3}
- `16:26:29` {"t": "IUSB", "n": "iShares Core Total USD Bond Market ETF", "g": "Aggregate", "g2": "Broad Debt / Broad Debt", "sz": 50577629923.0, "px": 44.765, "c": -0.19, "w": 0.32, "m1": 1.0, "m3": -0.37, "m6": -2.66, "y1": -4.04, "f5": 703.0}
- `16:26:29` {"t": "IEF", "n": "iShares 7-10 Year Treasury Bond ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 45923817824.0, "px": 91.965, "c": -0.22, "w": 0.77, "m1": 1.91, "m3": 0.78, "m6": -2.19, "y1": -4.74, "f5": 31.7}
- `16:26:29` {"t": "VGIT", "n": "Vanguard Intermediate-Term Treasury ETF", "g": "Treasuries", "g2": "U.S. Government / Broad Market", "sz": 42914969590.0, "px": 57.765, "c": -0.11, "w": 0.65, "m1": 1.31, "m3": 0.64, "m6": -1.56, "y1": -3.87, "f5": 438.6}
- `16:26:29` sources [{"name": "Fund assets, asset class and category: justhodl-smart-money-footprints (issuer data)", "doc": "data/smart-money-footprints/etfs.json", "as_of": "2026-12-14"}, {"name": "Prices: upside desk close rings + today's forming bar (Massive / Polygon)", "doc": "data/_upside/state.json.gz", "as_of": "2026-12-16"}]
- `16:26:29` ✅ bond map has 387 tiles (want 300+)
- `16:26:29` ✅ largest first, every tile sized
- `16:26:29` ✅ 0 tiles without a 1-day move
- `16:26:29` ✅ unusual 1-day moves: []
## commodity map

- `16:26:29` ✅ data/commodity-map.json written 2026-12-16T16:26:28+00:00, 8 KB
- `16:26:29` total {"n": 28, "sz": 770883815774.0, "up": 13, "down": 15, "c": 0.2, "w": -3.02, "m1": -4.79, "m3": -13.56, "m6": -3.69, "y1": 2.78}
- `16:26:29` Energy                       n=5    size 301.5   B 1D 2.31   1W -2.64  1M -6.17  3M -14.99
- `16:26:29` Metals                       n=6    size 210.2   B 1D -2.33  1W -4.84  1M -9.08  3M -20.28
- `16:26:29` Grains                       n=7    size 155.0   B 1D 0.09   1W -2.59  1M 0.43   3M -8.67
- `16:26:29` Softs                        n=6    size 60.7    B 1D -0.61  1W -1.54  1M 0.71   3M -1.94
- `16:26:29` Livestock                    n=4    size 43.4    B 1D -0.68  1W -0.54  1M -0.64  3M -4.81
- `16:26:29` {"t": "CLUSD", "n": "WTI crude oil", "g": "Energy", "g2": "$ a barrel", "px": 77.42, "d": "2026-12-16", "c": 1.761, "w": -5.92, "m1": -12.58, "m3": -24.41, "m6": 2.35, "y1": 27.71, "ytd": 34.83, "sz": 153044505510, "cot": {"who": "managed money", "net": -0.32, "p3y": 5.1, "date": "2026-12-08"}, "lv"
- `16:26:29` {"t": "GCUSD", "n": "Gold", "g": "Metals", "g2": "$ an ounce", "px": 3644.2, "d": "2026-12-16", "c": -2.512, "w": -4.03, "m1": -6.23, "m3": -16.94, "m6": -13.29, "y1": -24.67, "ytd": -16.05, "sz": 133857267750, "cot": {"who": "managed money", "net": 28.04, "p3y": 44.2, "date": "2026-12-08"}, "lv": t
- `16:26:29` {"t": "ZSUSX", "n": "Soybeans", "g": "Grains", "g2": "cents a bushel", "px": 1248.75, "d": "2026-12-16", "c": 0.665, "w": -1.63, "m1": 3.41, "m3": -2.75, "m6": 3.37, "y1": 8.71, "ytd": 19.21, "sz": 63157286025, "cot": {"who": "managed money", "net": 13.4, "p3y": 75.6, "date": "2026-12-08"}, "lv": tr
- `16:26:29` {"t": "NGUSD", "n": "Natural gas", "g": "Energy", "g2": "$ per mmBtu", "px": 3.976, "d": "2026-12-16", "c": 3.219, "w": 10.23, "m1": 23.1, "m3": 37.53, "m6": 22.22, "y1": 1.76, "ytd": 7.86, "sz": 56378203540, "cot": {"who": "managed money", "net": -16.47, "p3y": 0.0, "date": "2026-12-08"}, "lv": tru
- `16:26:29` {"t": "ZCUSX", "n": "Corn", "g": "Grains", "g2": "cents a bushel", "px": 439.87, "d": "2026-12-16", "c": -0.874, "w": -3.43, "m1": 0.2, "m3": -12.42, "m6": -2.14, "y1": 3.01, "ytd": -0.08, "sz": 40909259975, "cot": {"who": "managed money", "net": -6.3, "p3y": 39.7, "date": "2026-12-08"}, "lv": true}
- `16:26:29` {"t": "HGUSD", "n": "Copper", "g": "Metals", "g2": "$ a pound", "px": 5.2822, "d": "2026-12-16", "c": -0.626, "w": -5.35, "m1": -13.27, "m3": -18.85, "m6": -17.02, "y1": -8.43, "ytd": -7.04, "sz": 40260935788, "cot": {"who": "managed money", "net": 8.12, "p3y": 27.6, "date": "2026-12-08"}, "lv": tru
- `16:26:29` {"t": "HOUSD", "n": "Heating oil", "g": "Energy", "g2": "$ a gallon", "px": 3.2161, "d": "2026-12-16", "c": 2.098, "w": -5.54, "m1": -21.21, "m3": -37.11, "m6": -2.49, "y1": 20.63, "ytd": 51.6, "sz": 39022558294, "cot": {"who": "managed money", "net": 0.87, "p3y": 30.8, "date": "2026-12-08"}, "lv": 
- `16:26:29` {"t": "RBUSD", "n": "Gasoline (RBOB)", "g": "Energy", "g2": "$ a gallon", "px": 2.3875, "d": "2026-12-16", "c": 3.324, "w": -4.02, "m1": -5.92, "m3": -31.93, "m6": -21.13, "y1": 26.17, "ytd": 39.21, "sz": 33747930871, "cot": {"who": "managed money", "net": 23.93, "p3y": 91.7, "date": "2026-12-08"}, 
- `16:26:29` {"t": "SIUSD", "n": "Silver", "g": "Metals", "g2": "$ an ounce", "px": 41.805, "d": "2026-12-16", "c": -3.528, "w": -7.82, "m1": -14.89, "m3": -35.61, "m6": -36.25, "y1": -54.87, "ytd": -40.79, "sz": 25974677720, "cot": {"who": "managed money", "net": -2.97, "p3y": 1.3, "date": "2026-12-08"}, "lv": 
- `16:26:29` {"t": "LEUSX", "n": "Live cattle", "g": "Livestock", "g2": "cents a pound", "px": 219.05, "d": "2026-12-16", "c": -0.477, "w": -0.37, "m1": -0.73, "m3": 0.28, "m6": -12.1, "y1": -4.58, "ytd": -5.42, "sz": 25595288760, "cot": {"who": "managed money", "net": 11.56, "p3y": 5.8, "date": "2026-12-08"}, "
- `16:26:29` {"t": "SBUSX", "n": "Sugar", "g": "Softs", "g2": "cents a pound", "px": 17.48, "d": "2026-12-16", "c": 0.172, "w": -0.57, "m1": -5.05, "m3": -2.73, "m6": 26.48, "y1": 17.95, "ytd": 16.46, "sz": 22168166227, "cot": {"who": "managed money", "net": 12.38, "p3y": 87.2, "date": "2026-12-08"}, "lv": true}
- `16:26:29` {"t": "ZLUSX", "n": "Soybean oil", "g": "Grains", "g2": "cents a pound", "px": 56.27, "d": "2026-12-16", "c": 2.346, "w": -2.38, "m1": -5.92, "m3": -17.5, "m6": -24.27, "y1": -1.42, "ytd": 17.05, "sz": 21051721656, "cot": {"who": "managed money", "net": 0.35, "p3y": 42.9, "date": "2026-12-08"}, "lv"
- `16:26:29` sources [{"name": "Futures prices, returns and CFTC positioning: justhodl-commodity-monitor (FMP, CFTC)", "doc": "data/commodity-monitor.json", "as_of": "2026-12-15", "cot_report": "2026-12-08"}, {"name": "Today's move: FMP live commodity quotes", "n": 28}]
- `16:26:29` ✅ commodity map has 28 tiles (want 20+)
- `16:26:29` ✅ largest first, every tile sized
- `16:26:29` ✅ 0 tiles without a 1-day move
- `16:26:29` ✅ unusual 1-day moves: []
## crypto map

- `16:26:29` ✅ data/crypto-map.json written 2026-12-16T16:26:29+00:00, 34 KB
- `16:26:29` total {"n": 150, "sz": 1335017730556.0, "up": 39, "down": 110, "c": -3.56, "w": -8.03, "m1": -24.92, "m3": 138.62, "m6": null, "y1": null}
- `16:26:29` Bitcoin                      n=1    size 857.6   B 1D -3.65  1W -10.11 1M -34.57 3M -43.86
- `16:26:29` Smart-contract chains        n=50   size 354.3   B 1D -3.41  1W -6.97  1M -25.38 3M -38.38
- `16:26:29` Exchange tokens              n=8    size 12.2    B 1D -0.38  1W 1.18   1M -3.19  3M -3.11
- `16:26:29` Layer 2 & scaling            n=11   size 6.4     B 1D -0.33  1W -6.93  1M -25.6  3M -29.38
- `16:26:29` Payments                     n=9    size 56.2    B 1D -3.0   1W -9.01  1M -21.86 3M -36.3
- `16:26:29` DeFi                         n=31   size 27.1    B 1D -8.81  1W 31.52  1M 197.3  3M 130.56
- `16:26:29` AI & data                    n=6    size 2.0     B 1D 2.86   1W -2.93  1M 1.89   3M -8.15
- `16:26:29` Memes                        n=9    size 5.2     B 1D 0.7    1W -4.43  1M -8.18  3M 34837.2
- `16:26:29` Gaming & metaverse           n=4    size 0.7     B 1D -1.5   1W -0.03  1M -9.7   3M 1803.2
- `16:26:29` Other                        n=21   size 13.4    B 1D -0.86  1W 9.39   1M 112.04 3M 3966.98
- `16:26:29` {"t": "BTC", "n": "Bitcoin", "g": "Bitcoin", "g2": "mineable, pow, sha-256", "rk": 1, "px": 42624.34, "sz": 857598523974.0, "c": -3.65, "w": -10.11, "m1": -34.57, "m3": -43.86, "m6": null, "y1": null, "h1": -0.39, "lv": true}
- `16:26:29` {"t": "ETH", "n": "Ethereum", "g": "Smart-contract chains", "g2": "pos, smart-contracts, ethereum-ecosystem", "rk": 3, "px": 1311.09, "sz": 160353528426.0, "c": -4.97, "w": -8.49, "m1": -28.08, "m3": -45.44, "m6": null, "y1": null, "h1": -0.23, "lv": true}
- `16:26:29` {"t": "BNB", "n": "BNB", "g": "Smart-contract chains", "g2": "marketplace, centralized-exchange, payments", "rk": 5, "px": 417.27, "sz": 54874531257.0, "c": -3.101, "w": -6.68, "m1": -29.77, "m3": -42.03, "m6": null, "y1": null, "h1": -0.42, "lv": true}
- `16:26:29` {"t": "XRP", "n": "XRP", "g": "Payments", "g2": "medium-of-exchange, enterprise-solutions, xrp-ecosystem", "rk": 6, "px": 0.72031, "sz": 45917324068.0, "c": -2.829, "w": -9.0, "m1": -25.47, "m3": -44.09, "m6": null, "y1": null, "h1": -0.19, "lv": true}
- `16:26:29` {"t": "SOL", "n": "Solana", "g": "Smart-contract chains", "g2": "pos, platform, solana-ecosystem", "rk": 7, "px": 53.492, "sz": 31856698579.0, "c": -2.513, "w": -10.72, "m1": -25.82, "m3": -45.51, "m6": null, "y1": null, "h1": -0.64, "lv": true}
- `16:26:29` {"t": "TRX", "n": "TRON", "g": "Smart-contract chains", "g2": "media, payments, tron-ecosystem", "rk": 8, "px": 0.27898, "sz": 26528081775.0, "c": 0.016, "w": 3.7, "m1": -8.55, "m3": -16.94, "m6": null, "y1": null, "h1": -0.06, "lv": true}
- `16:26:29` {"t": "HYPE", "n": "Hyperliquid", "g": "Smart-contract chains", "g2": "decentralized-exchange-dex-token, defi, derivatives", "rk": 9, "px": 61.073, "sz": 15284121293.0, "c": -1.554, "w": 2.79, "m1": -10.04, "m3": -21.92, "m6": null, "y1": null, "h1": -0.7, "lv": true}
- `16:26:29` {"t": "BTW", "n": "Bitway", "g": "DeFi", "g2": "defi, ethereum-ecosystem, binance-labs-portfolio", "rk": 201, "px": 3.39357669, "sz": 10569824366.0, "c": -18.62, "w": 85.89, "m1": 538.08, "m3": 358.93, "m6": null, "y1": null, "h1": -0.85}
- `16:26:29` {"t": "ZEC", "n": "Zcash", "g": "Smart-contract chains", "g2": "mineable, pow, equihash", "rk": 10, "px": 600.46, "sz": 10216612062.0, "c": -2.668, "w": -21.5, "m1": -33.78, "m3": -54.55, "m6": null, "y1": null, "h1": -0.5, "lv": true}
- `16:26:29` {"t": "LEO", "n": "UNUS SED LEO", "g": "Exchange tokens", "g2": "marketplace, centralized-exchange, discount-token", "rk": 11, "px": 9.4644, "sz": 8705902654.0, "c": -0.082, "w": 4.17, "m1": 3.68, "m3": 6.3, "m6": null, "y1": null, "h1": 0.05, "lv": true}
- `16:26:29` {"t": "DOGE", "n": "Dogecoin", "g": "Payments", "g2": "mineable, pow, scrypt", "rk": 12, "px": 0.042893, "sz": 6741618180.0, "c": -2.818, "w": -12.12, "m1": -27.38, "m3": -46.59, "m6": null, "y1": null, "h1": -0.28, "lv": true}
- `16:26:29` {"t": "XMR", "n": "Monero", "g": "Smart-contract chains", "g2": "mineable, pow, medium-of-exchange", "rk": 13, "px": 349.67, "sz": 6589326257.0, "c": -0.171, "w": 1.35, "m1": -29.37, "m3": -29.07, "m6": null, "y1": null, "h1": -1.07, "lv": true}
- `16:26:29` sources [{"name": "Coins, market value and returns: CoinMarketCap listing (provider bank, daily)", "doc": "data/warm/provider-bank/cmc/listings-latest/daily/2026-12-15.json.gz", "written": "2026-12-15T21:54:12Z"}, {"name": "Today's move: FMP live crypto quotes", "n": 103}]
- `16:26:29` ✅ crypto map has 150 tiles (want 100+)
- `16:26:29` ✅ largest first, every tile sized
- `16:26:29` ✅ 0 tiles without a 1-day move
- `16:26:29` ✅ unusual 1-day moves: ['CAP']
