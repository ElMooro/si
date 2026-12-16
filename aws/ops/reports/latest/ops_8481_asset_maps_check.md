# ops 8481 - ETF, bond, commodity and crypto treemaps

**Status:** success  
**Duration:** 14.6s  
**Finished:** 2026-12-16T16:44:01+00:00  

## Data

| as_of | live | n_live | size | sp500_as_of | sp500_tiles | sp500_version | tiles |
|---|---|---|---|---|---|---|---|
|  |  |  |  | 2026-12-16 | 500 | 1.4.0 |  |
| 2026-12-16 | True | 931 | Fund assets |  |  |  | 934 |
| 2026-12-16 | True | 384 | Fund assets |  |  |  | 387 |
| 2026-12-15 | True | 28 | Futures open interest ($) |  |  |  | 28 |
| 2026-12-16 | True | 112 | Market value |  |  |  | 150 |

## Log
- `16:43:47` code updated 2026-12-16T16:41:30+00:00
- `16:44:00` [leaders-map] tiles=663 live=663 session=2026-12-16
- `16:44:00` [asset-maps] etf 934; bond 387; commodity 28 live 28; crypto 150 live 112
- `16:44:00` [map] tiles=500 size=market_cap breadth 1/242 groups=11 11.8s
- `16:44:00` REPORT RequestId: b44073e6-b199-4131-89fb-2b9d44d5e49e	Duration: 11858.27 ms	Billed Duration: 12493 ms	Memory Size: 1024 MB	Max Memory Used: 258 MB	Init Duration: 634.15 ms	
- `16:44:00` ✅ run finished cleanly
- `16:44:00` ✅ S&P 500 map still written 2026-12-16T16:43:58+00:00
## etf map

- `16:44:01` ✅ data/etf-map.json written 2026-12-16T16:44:00+00:00, 174 KB
- `16:44:01` total {"n": 934, "sz": 14410347738529.0, "up": 449, "down": 467, "c": 0.06, "w": -4.33, "m1": -5.31, "m3": -9.04, "m6": -7.87, "y1": 0.64}
- `16:44:01` Equity                       n=649  size 11710.5 B 1D 0.19   1W -5.09  1M -6.26  3M -10.38
- `16:44:01` Fixed Income                 n=226  size 2229.7  B 1D -0.15  1W 0.14   1M 0.55   3M -0.35
- `16:44:01` Commodities                  n=20   size 272.6   B 1D -2.18  1W -7.01  1M -7.59  3M -19.38
- `16:44:01` Multi Asset                  n=18   size 49.7    B 1D 0.21   1W -3.32  1M -4.06  3M -6.43
- `16:44:01` Real Estate                  n=12   size 83.4    B 1D -0.38  1W -2.03  1M -2.33  3M 0.14
- `16:44:01` Currency                     n=8    size 58.5    B 1D -6.0   1W -14.59 1M -33.97 3M -37.85
- `16:44:01` Other                        n=1    size 5.9     B 1D -2.31  1W -8.46  1M -7.29  3M -24.24
- `16:44:01` {"t": "VOO", "n": "Vanguard S&P 500 ETF", "g": "Equity", "g2": "Size and Style", "sz": 1072498226302.0, "px": 634.85, "c": 0.29, "w": -4.69, "m1": -6.68, "m3": -9.44, "m6": -6.83, "y1": 1.7, "f5": 17182.6}
- `16:44:01` {"t": "IVV", "n": "iShares Core S&P 500 ETF", "g": "Equity", "g2": "Size and Style", "sz": 781805903894.0, "px": 690.92, "c": 0.29, "w": -5.06, "m1": -7.05, "m3": -9.57, "m6": -6.96, "y1": 1.63, "f5": -20583.5}
- `16:44:01` {"t": "SPY", "n": "SPDR S&P 500 ETF Trust", "g": "Equity", "g2": "Size and Style", "sz": 727341706339.0, "px": 690.62, "c": 0.3, "w": -4.71, "m1": -6.67, "m3": -9.44, "m6": -6.79, "y1": 1.73, "f5": -16859.3}
- `16:44:01` {"t": "VTI", "n": "Vanguard Total Stock Market ETF", "g": "Equity", "g2": "Broad Equity", "sz": 673543911692.0, "px": 341.185, "c": 0.27, "w": -4.69, "m1": -6.35, "m3": -9.1, "m6": -6.72, "y1": 2.04, "f5": 1848.1}
- `16:44:01` {"t": "QQQ", "n": "Invesco QQQ", "g": "Equity", "g2": "Size and Style", "sz": 440340123350.0, "px": 631.163, "c": 0.74, "w": -3.45, "m1": -4.62, "m3": -11.96, "m6": -12.64, "y1": 3.17, "f5": 3300.0}
- `16:44:01` {"t": "VEA", "n": "Vanguard FTSE Developed Markets ETF", "g": "Equity", "g2": "Broad Equity", "sz": 227014803321.0, "px": 64.0755, "c": -0.57, "w": -5.95, "m1": -6.08, "m3": -11.19, "m6": -11.01, "y1": 2.59, "f5": 548.6}
- `16:44:01` {"t": "VUG", "n": "Vanguard Growth ETF", "g": "Equity", "g2": "Size and Style", "sz": 211244552265.0, "px": 76.5877, "c": 0.38, "w": -4.37, "m1": -6.74, "m3": -13.39, "m6": -10.54, "y1": -5.06, "f5": 681.9}
- `16:44:01` {"t": "VTV", "n": "Vanguard Value ETF", "g": "Equity", "g2": "Size and Style", "sz": 193617550633.0, "px": 213.09, "c": 0.29, "w": -4.96, "m1": -6.16, "m3": -3.92, "m6": -1.39, "y1": 11.36, "f5": 332.4}
- `16:44:01` {"t": "IEFA", "n": "iShares Core MSCI EAFE ETF", "g": "Equity", "g2": "Broad Equity", "sz": 180808035584.0, "px": 88.6, "c": -0.73, "w": -6.52, "m1": -7.25, "m3": -10.44, "m6": -8.48, "y1": 0.29, "f5": 0.0}
- `16:44:01` {"t": "SPYM", "n": "State Street SPDR Portfolio S&P 500 ETF", "g": "Equity", "g2": "Size and Style", "sz": 175605593429.0, "px": 80.9886, "c": 0.3, "w": -5.04, "m1": -7.02, "m3": -9.56, "m6": -6.91, "y1": 1.4, "f5": 2196.3}
- `16:44:01` {"t": "BND", "n": "Vanguard Total Bond Market ETF", "g": "Fixed Income", "g2": "Broad Debt", "sz": 167292826580.0, "px": 71.395, "c": -0.22, "w": 0.37, "m1": 1.1, "m3": -0.1, "m6": -2.39, "y1": -3.86, "f5": 494.8}
- `16:44:01` {"t": "VXUS", "n": "Vanguard Total International Stock ETF", "g": "Equity", "g2": "Broad Equity", "sz": 160236708335.0, "px": 76.348, "c": -0.32, "w": -5.38, "m1": -5.73, "m3": -11.74, "m6": -11.38, "y1": 1.18, "f5": 129.1}
- `16:44:01` sources [{"name": "Fund assets, asset class and category: justhodl-smart-money-footprints (issuer data)", "doc": "data/smart-money-footprints/etfs.json", "as_of": "2026-12-14"}, {"name": "Prices: upside desk close rings + today's forming bar (Massive / Polygon)", "doc": "data/_upside/state.json.gz", "as_of": "2026-12-16"}]
- `16:44:01` ✅ etf map has 934 tiles (want 700+)
- `16:44:01` ✅ largest first, every tile sized
- `16:44:01` ✅ 0 tiles without a 1-day move
- `16:44:01` unusual 1-day moves: []
## bond map

- `16:44:01` ✅ data/bond-map.json written 2026-12-16T16:44:00+00:00, 80 KB
- `16:44:01` total {"n": 387, "sz": 2321416217820.0, "up": 115, "down": 253, "c": -0.16, "w": 0.13, "m1": 0.51, "m3": -0.39, "m6": -2.47, "y1": -3.53}
- `16:44:01` Treasuries                   n=57   size 625.5   B 1D -0.19  1W 0.32   1M 0.87   3M 0.16
- `16:44:01` Inflation-protected          n=13   size 60.7    B 1D -0.08  1W 0.1    1M 0.1    3M -0.91
- `16:44:01` Mortgage & securitized       n=21   size 100.3   B 1D -0.18  1W 0.49   1M 1.23   3M 2.77
- `16:44:01` Investment-grade corporate   n=61   size 296.0   B 1D -0.22  1W -0.04  1M 0.27   3M -1.51
- `16:44:01` High yield                   n=45   size 123.1   B 1D -0.14  1W -0.58  1M -1.25  3M -3.54
- `16:44:01` Loans & CLOs                 n=18   size 73.7    B 1D -0.01  1W 0.06   1M -0.06  3M -0.37
- `16:44:01` Municipals                   n=59   size 199.7   B 1D 0.16   1W -0.45  1M -0.96  3M -0.54
- `16:44:01` Aggregate                    n=71   size 611.2   B 1D -0.22  1W 0.3    1M 0.98   3M -0.32
- `16:44:01` International & EM           n=26   size 153.1   B 1D -0.12  1W 0.11   1M 0.98   3M 0.45
- `16:44:01` Strategy & other             n=16   size 78.1    B 1D -0.13  1W 0.1    1M 0.35   3M -1.12
- `16:44:01` {"t": "BND", "n": "Vanguard Total Bond Market ETF", "g": "Aggregate", "g2": "Broad Debt / Investment Grade", "sz": 167292826580.0, "px": 71.395, "c": -0.22, "w": 0.37, "m1": 1.1, "m3": -0.1, "m6": -2.39, "y1": -3.86, "f5": 494.8}
- `16:44:01` {"t": "AGG", "n": "iShares Core U.S. Aggregate Bond ETF", "g": "Aggregate", "g2": "Broad Debt / Investment Grade", "sz": 139646755387.0, "px": 96.245, "c": -0.23, "w": 0.35, "m1": 1.15, "m3": -0.09, "m6": -2.4, "y1": -3.85, "f5": 538.9}
- `16:44:01` {"t": "SGOV", "n": "iShares 0-3 Month Treasury Bond ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 124834826937.0, "px": 100.575, "c": 0.0, "w": 0.08, "m1": -0.0, "m3": 0.01, "m6": 0.02, "y1": 0.03, "f5": 2090.6}
- `16:44:01` {"t": "BNDX", "n": "Vanguard Total International Bond ETF", "g": "International & EM", "g2": "Broad Debt / Investment Grade", "sz": 85056521862.0, "px": 48.085, "c": -0.07, "w": 0.53, "m1": 1.83, "m3": 2.07, "m6": -0.47, "y1": -2.46, "f5": 8.5}
- `16:44:01` {"t": "VCIT", "n": "Vanguard Intermediate-Term Corporate Bond ETF", "g": "Investment-grade corporate", "g2": "Corporate / Investment Grade", "sz": 68710307437.0, "px": 79.205, "c": -0.28, "w": 0.06, "m1": 0.67, "m3": -0.97, "m6": -3.67, "y1": -5.61, "f5": -78.4}
- `16:44:01` {"t": "BIL", "n": "SPDR Bloomberg 1-3 Month T-Bill ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 53246010341.0, "px": 91.54, "c": 0.01, "w": 0.08, "m1": -0.01, "m3": 0.01, "m6": 0.01, "y1": -0.08, "f5": 1036.7}
- `16:44:01` {"t": "VTEB", "n": "Vanguard Tax-Exempt Bond ETF", "g": "Municipals", "g2": "Municipals / Broad Municipals", "sz": 53182897461.0, "px": 48.125, "c": 0.22, "w": -0.53, "m1": -1.0, "m3": -0.55, "m6": -4.31, "y1": -4.32, "f5": 182.6}
- `16:44:01` {"t": "MUB", "n": "iShares National Muni Bond ETF", "g": "Municipals", "g2": "Municipals / Broad Municipals", "sz": 52228951641.0, "px": 102.705, "c": 0.14, "w": -0.31, "m1": -0.8, "m3": -0.44, "m6": -4.0, "y1": -4.01, "f5": 49.8}
- `16:44:01` {"t": "TLT", "n": "iShares 20+ Year Treasury Bond ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 51520542790.0, "px": 81.575, "c": -0.92, "w": 0.62, "m1": 2.77, "m3": -0.25, "m6": -5.51, "y1": -7.17, "f5": 796.3}
- `16:44:01` {"t": "IUSB", "n": "iShares Core Total USD Bond Market ETF", "g": "Aggregate", "g2": "Broad Debt / Broad Debt", "sz": 50577629923.0, "px": 44.75, "c": -0.22, "w": 0.29, "m1": 0.97, "m3": -0.4, "m6": -2.7, "y1": -4.07, "f5": 703.0}
- `16:44:01` {"t": "IEF", "n": "iShares 7-10 Year Treasury Bond ETF", "g": "Treasuries", "g2": "U.S. Government / Treasury", "sz": 45923817824.0, "px": 91.91, "c": -0.28, "w": 0.71, "m1": 1.85, "m3": 0.72, "m6": -2.24, "y1": -4.8, "f5": 31.7}
- `16:44:01` {"t": "VGIT", "n": "Vanguard Intermediate-Term Treasury ETF", "g": "Treasuries", "g2": "U.S. Government / Broad Market", "sz": 42914969590.0, "px": 57.7586, "c": -0.12, "w": 0.64, "m1": 1.3, "m3": 0.62, "m6": -1.57, "y1": -3.88, "f5": 438.6}
- `16:44:01` sources [{"name": "Fund assets, asset class and category: justhodl-smart-money-footprints (issuer data)", "doc": "data/smart-money-footprints/etfs.json", "as_of": "2026-12-14"}, {"name": "Prices: upside desk close rings + today's forming bar (Massive / Polygon)", "doc": "data/_upside/state.json.gz", "as_of": "2026-12-16"}]
- `16:44:01` ✅ bond map has 387 tiles (want 300+)
- `16:44:01` ✅ largest first, every tile sized
- `16:44:01` ✅ 0 tiles without a 1-day move
- `16:44:01` unusual 1-day moves: []
## commodity map

- `16:44:01` ✅ data/commodity-map.json written 2026-12-16T16:44:00+00:00, 8 KB
- `16:44:01` total {"n": 28, "sz": 770883815774.0, "up": 13, "down": 15, "c": 0.05, "w": -3.19, "m1": -4.97, "m3": -13.76, "m6": -3.86, "y1": 2.64}
- `16:44:01` Energy                       n=5    size 301.5   B 1D 2.04   1W -2.93  1M -6.5   3M -15.37
- `16:44:01` Metals                       n=6    size 210.2   B 1D -2.43  1W -4.94  1M -9.18  3M -20.36
- `16:44:01` Grains                       n=7    size 155.0   B 1D -0.15  1W -2.83  1M 0.19   3M -8.89
- `16:44:01` Softs                        n=6    size 60.7    B 1D -0.37  1W -1.3   1M 0.95   3M -1.7
- `16:44:01` Livestock                    n=4    size 43.4    B 1D -0.39  1W -0.54  1M -0.63  3M -4.83
- `16:44:01` {"t": "CLUSD", "n": "WTI crude oil", "g": "Energy", "g2": "$ a barrel", "px": 77.46, "d": "2026-12-16", "c": 1.814, "w": -5.87, "m1": -12.53, "m3": -24.37, "m6": 2.4, "y1": 27.78, "ytd": 34.9, "sz": 153044505510, "cot": {"who": "managed money", "net": -0.32, "p3y": 5.1, "date": "2026-12-08"}, "lv": 
- `16:44:01` {"t": "GCUSD", "n": "Gold", "g": "Metals", "g2": "$ an ounce", "px": 3635.6, "d": "2026-12-16", "c": -2.742, "w": -4.25, "m1": -6.45, "m3": -17.14, "m6": -13.49, "y1": -24.85, "ytd": -16.25, "sz": 133857267750, "cot": {"who": "managed money", "net": 28.04, "p3y": 44.2, "date": "2026-12-08"}, "lv": t
- `16:44:01` {"t": "ZSUSX", "n": "Soybeans", "g": "Grains", "g2": "cents a bushel", "px": 1246.0, "d": "2026-12-16", "c": 0.443, "w": -1.85, "m1": 3.19, "m3": -2.96, "m6": 3.15, "y1": 8.47, "ytd": 18.95, "sz": 63157286025, "cot": {"who": "managed money", "net": 13.4, "p3y": 75.6, "date": "2026-12-08"}, "lv": tru
- `16:44:01` {"t": "NGUSD", "n": "Natural gas", "g": "Energy", "g2": "$ per mmBtu", "px": 3.912, "d": "2026-12-16", "c": 1.558, "w": 8.45, "m1": 21.12, "m3": 35.32, "m6": 20.25, "y1": 0.13, "ytd": 6.13, "sz": 56378203540, "cot": {"who": "managed money", "net": -16.47, "p3y": 0.0, "date": "2026-12-08"}, "lv": tru
- `16:44:01` {"t": "ZCUSX", "n": "Corn", "g": "Grains", "g2": "cents a bushel", "px": 438.62, "d": "2026-12-16", "c": -1.156, "w": -3.71, "m1": -0.08, "m3": -12.67, "m6": -2.42, "y1": 2.72, "ytd": -0.37, "sz": 40909259975, "cot": {"who": "managed money", "net": -6.3, "p3y": 39.7, "date": "2026-12-08"}, "lv": tru
- `16:44:01` {"t": "HGUSD", "n": "Copper", "g": "Metals", "g2": "$ a pound", "px": 5.3012, "d": "2026-12-16", "c": -0.269, "w": -5.01, "m1": -12.95, "m3": -18.56, "m6": -16.72, "y1": -8.1, "ytd": -6.7, "sz": 40260935788, "cot": {"who": "managed money", "net": 8.12, "p3y": 27.6, "date": "2026-12-08"}, "lv": true}
- `16:44:01` {"t": "HOUSD", "n": "Heating oil", "g": "Energy", "g2": "$ a gallon", "px": 3.2131, "d": "2026-12-16", "c": 2.003, "w": -5.63, "m1": -21.28, "m3": -37.17, "m6": -2.58, "y1": 20.52, "ytd": 51.45, "sz": 39022558294, "cot": {"who": "managed money", "net": 0.87, "p3y": 30.8, "date": "2026-12-08"}, "lv":
- `16:44:01` {"t": "RBUSD", "n": "Gasoline (RBOB)", "g": "Energy", "g2": "$ a gallon", "px": 2.3913, "d": "2026-12-16", "c": 3.488, "w": -3.87, "m1": -5.77, "m3": -31.82, "m6": -21.01, "y1": 26.37, "ytd": 39.43, "sz": 33747930871, "cot": {"who": "managed money", "net": 23.93, "p3y": 91.7, "date": "2026-12-08"}, 
- `16:44:01` {"t": "SIUSD", "n": "Silver", "g": "Metals", "g2": "$ an ounce", "px": 41.675, "d": "2026-12-16", "c": -3.828, "w": -8.11, "m1": -15.16, "m3": -35.81, "m6": -36.45, "y1": -55.01, "ytd": -40.97, "sz": 25974677720, "cot": {"who": "managed money", "net": -2.97, "p3y": 1.3, "date": "2026-12-08"}, "lv": 
- `16:44:01` {"t": "LEUSX", "n": "Live cattle", "g": "Livestock", "g2": "cents a pound", "px": 219.15, "d": "2026-12-16", "c": -0.432, "w": -0.32, "m1": -0.68, "m3": 0.33, "m6": -12.06, "y1": -4.53, "ytd": -5.38, "sz": 25595288760, "cot": {"who": "managed money", "net": 11.56, "p3y": 5.8, "date": "2026-12-08"}, 
- `16:44:01` {"t": "SBUSX", "n": "Sugar", "g": "Softs", "g2": "cents a pound", "px": 17.52, "d": "2026-12-16", "c": 0.401, "w": -0.34, "m1": -4.84, "m3": -2.5, "m6": 26.77, "y1": 18.22, "ytd": 16.72, "sz": 22168166227, "cot": {"who": "managed money", "net": 12.38, "p3y": 87.2, "date": "2026-12-08"}, "lv": true}
- `16:44:01` {"t": "ZLUSX", "n": "Soybean oil", "g": "Grains", "g2": "cents a pound", "px": 56.13, "d": "2026-12-16", "c": 2.092, "w": -2.62, "m1": -6.15, "m3": -17.71, "m6": -24.46, "y1": -1.66, "ytd": 16.76, "sz": 21051721656, "cot": {"who": "managed money", "net": 0.35, "p3y": 42.9, "date": "2026-12-08"}, "lv
- `16:44:01` sources [{"name": "Futures prices, returns and CFTC positioning: justhodl-commodity-monitor (FMP, CFTC)", "doc": "data/commodity-monitor.json", "as_of": "2026-12-15", "cot_report": "2026-12-08"}, {"name": "Today's move: FMP live commodity quotes", "n": 28}]
- `16:44:01` ✅ commodity map has 28 tiles (want 20+)
- `16:44:01` ✅ largest first, every tile sized
- `16:44:01` ✅ 0 tiles without a 1-day move
- `16:44:01` unusual 1-day moves: []
## crypto map

- `16:44:01` ✅ data/crypto-map.json written 2026-12-16T16:44:01+00:00, 34 KB
- `16:44:01` total {"n": 150, "sz": 1313229626535.0, "up": 36, "down": 114, "c": -3.38, "w": -8.9, "m1": -30.74, "m3": -41.33, "m6": null, "y1": null}
- `16:44:01` Bitcoin                      n=1    size 858.9   B 1D -3.5   1W -9.98  1M -34.47 3M -43.78
- `16:44:01` Exchange tokens              n=7    size 67.2    B 1D -2.74  1W -5.55  1M -25.35 3M -35.71
- `16:44:01` Memes                        n=13   size 13.0    B 1D -1.76  1W -9.55  1M -23.64 3M -38.09
- `16:44:01` Privacy coins                n=13   size 30.4    B 1D -1.14  1W -7.07  1M -26.33 3M -35.27
- `16:44:01` Layer 1 chains               n=44   size 267.8   B 1D -3.69  1W -7.02  1M -24.35 3M -39.55
- `16:44:01` Layer 2 & scaling            n=10   size 5.8     B 1D -0.55  1W -5.66  1M -25.35 3M -39.37
- `16:44:01` Payments                     n=9    size 49.3    B 1D -3.04  1W -8.59  1M -21.06 3M -34.79
- `16:44:01` DeFi                         n=28   size 15.0    B 1D -3.09  1W -3.77  1M -22.98 3M -17.01
- `16:44:01` AI & data                    n=8    size 2.1     B 1D 2.81   1W 3.35   1M 9.63   3M 17.76
- `16:44:01` Gaming & metaverse           n=5    size 0.6     B 1D -2.55  1W -2.95  1M -17.33 3M 17.56
- `16:44:01` Other                        n=12   size 3.3     B 1D -0.89  1W -3.81  1M 25.26  3M 8.27
- `16:44:01` {"t": "BTC", "n": "Bitcoin", "g": "Bitcoin", "g2": "mineable, pow, sha-256", "rk": 1, "px": 42688.22, "sz": 858883784784.0, "c": -3.505, "w": -9.98, "m1": -34.47, "m3": -43.78, "m6": null, "y1": null, "h1": -0.39, "lv": true}
- `16:44:01` {"t": "ETH", "n": "Ethereum", "g": "Layer 1 chains", "g2": "pos, smart-contracts, ethereum-ecosystem", "rk": 3, "px": 1310.38, "sz": 160266691516.0, "c": -5.021, "w": -8.54, "m1": -28.12, "m3": -45.47, "m6": null, "y1": null, "h1": -0.23, "lv": true}
- `16:44:01` {"t": "BNB", "n": "BNB", "g": "Exchange tokens", "g2": "marketplace, centralized-exchange, payments", "rk": 5, "px": 416.73, "sz": 54803516694.0, "c": -3.226, "w": -6.8, "m1": -29.86, "m3": -42.1, "m6": null, "y1": null, "h1": -0.42, "lv": true}
- `16:44:01` {"t": "XRP", "n": "XRP", "g": "Payments", "g2": "medium-of-exchange, enterprise-solutions, xrp-ecosystem", "rk": 6, "px": 0.72013, "sz": 45905849677.0, "c": -2.854, "w": -9.03, "m1": -25.48, "m3": -44.11, "m6": null, "y1": null, "h1": -0.19, "lv": true}
- `16:44:01` {"t": "SOL", "n": "Solana", "g": "Layer 1 chains", "g2": "pos, platform, solana-ecosystem", "rk": 7, "px": 53.6, "sz": 31921017046.0, "c": -2.316, "w": -10.54, "m1": -25.67, "m3": -45.4, "m6": null, "y1": null, "h1": -0.64, "lv": true}
- `16:44:01` {"t": "TRX", "n": "TRON", "g": "Layer 1 chains", "g2": "media, payments, tron-ecosystem", "rk": 8, "px": 0.27867, "sz": 26498604016.0, "c": -0.095, "w": 3.58, "m1": -8.65, "m3": -17.04, "m6": null, "y1": null, "h1": -0.06, "lv": true}
- `16:44:01` {"t": "HYPE", "n": "Hyperliquid", "g": "Layer 1 chains", "g2": "decentralized-exchange-dex-token, defi, derivatives", "rk": 9, "px": 61.45, "sz": 15378469265.0, "c": -0.946, "w": 3.42, "m1": -9.48, "m3": -21.44, "m6": null, "y1": null, "h1": -0.7, "lv": true}
- `16:44:01` {"t": "ZEC", "n": "Zcash", "g": "Privacy coins", "g2": "mineable, pow, equihash", "rk": 10, "px": 606.57, "sz": 10320571526.0, "c": -1.677, "w": -20.7, "m1": -33.11, "m3": -54.09, "m6": null, "y1": null, "h1": -0.5, "lv": true}
- `16:44:01` {"t": "LEO", "n": "UNUS SED LEO", "g": "Exchange tokens", "g2": "marketplace, centralized-exchange, discount-token", "rk": 11, "px": 9.4906, "sz": 8730002929.0, "c": 0.195, "w": 4.46, "m1": 3.97, "m3": 6.6, "m6": null, "y1": null, "h1": 0.05, "lv": true}
- `16:44:01` {"t": "DOGE", "n": "Dogecoin", "g": "Memes", "g2": "mineable, pow, scrypt", "rk": 12, "px": 0.042785, "sz": 6724643505.0, "c": -3.062, "w": -12.34, "m1": -27.56, "m3": -46.73, "m6": null, "y1": null, "h1": -0.28, "lv": true}
- `16:44:01` {"t": "XMR", "n": "Monero", "g": "Privacy coins", "g2": "mineable, pow, medium-of-exchange", "rk": 13, "px": 350.04, "sz": 6596298690.0, "c": -0.065, "w": 1.46, "m1": -29.3, "m3": -29.0, "m6": null, "y1": null, "h1": -1.07, "lv": true}
- `16:44:01` {"t": "LINK", "n": "Chainlink", "g": "Privacy coins", "g2": "platform, cosmos-ecosystem, defi", "rk": 14, "px": 6.729, "sz": 5160133451.0, "c": -2.81, "w": -8.12, "m1": -27.41, "m3": -38.29, "m6": null, "y1": null, "h1": -0.99, "lv": true}
- `16:44:01` sources [{"name": "Coins, market value and returns: CoinMarketCap listing (provider bank, daily)", "doc": "data/warm/provider-bank/cmc/listings-latest/daily/2026-12-15.json.gz", "written": "2026-12-15T21:54:12Z"}, {"name": "Today's move: FMP live crypto quotes", "n": 112}]
- `16:44:01` ✅ crypto map has 150 tiles (want 100+)
- `16:44:01` ✅ largest first, every tile sized
- `16:44:01` ✅ 0 tiles without a 1-day move
- `16:44:01` unusual 1-day moves: ['CAP']
