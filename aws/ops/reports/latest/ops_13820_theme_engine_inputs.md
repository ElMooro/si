# Hottest themes engine: what exists today and the inputs

**Status:** success  
**Duration:** 21.1s  
**Finished:** 2026-12-21T17:44:23+00:00  

## Data

| etf_global_by_date | flow_files | funds | holdings_files | ledgers | sample | thematic_funds | wiki |
|---|---|---|---|---|---|---|---|
|  |  | 6029 |  |  | [["VOO", "Vanguard S&P 500 ETF", "Vanguard", "Equity", "Size and Style", "Large Cap", "North America", false, false, 1072498226302, 666.1, 1610115938, "2026-12-09", "etfg", false, 9136758762, 17182615195, 51278894228, null, 1.602, 4.781, 4, 49, 505, "2010-09-07", 0.03, null], ["IVV", "iShares Core S&P 500 ETF", "iShares", "Equity", "Size and Style", "Large Cap", "North America", false, false, 855252704121, 729.551057, 1172300000, "2026-12-18", "issuer", true, 8864045343, 31913874039, 9520269250, 20368548777, 3.732, 1.113, 3, 419, 513, "2000-05-15", 0.03, null], ["SPY", "SPDR S&P 500 ETF Trust", "SSgA", "Equity", "Size and Style", "Large Cap", "North America", false, false, 754897640002, 726.85, 1038587934, "2026-12-18", "issuer", true, 5092178988, -5617498739, -12443688463, -19830406918, -0.739, -1.622, 1, 419, 505, "1993-01-22", 0.09, null]] |  |  |
|  |  |  |  |  |  | 0 |  |
|  | 0 |  |  |  |  |  |  |
|  |  |  |  | {"ishares": [486, 4], "ssga": [188, 3], "invesco": [251, 2], "proshares": [191, 0], "direxion": [138, 0], "fmp": [7371, 12]} |  |  |  |
| {"files": 3, "first": ["data/warm/polygon-bank/etf-global-fund-flows-by-date/2026-10.json.gz", "data/warm/polygon-bank/etf-global-fund-flows-by-date/2026-11.json.gz", "data/warm/polygon-bank/etf-global-fund-flows-by-date/2026-12.json.gz"], "last": ["data/warm/polygon-bank/etf-global-fund-flows-by-da |  |  |  |  |  |  |  |
|  |  |  | 0 |  |  |  |  |
|  |  |  |  |  |  |  | {"Artificial_intelligence": 138, "Uranium": 138, "Bitcoin": 138, "Semiconductor": 138, "Nuclear_power": 138, "Solar_power": 138, "Cybersecurity": 138, "Quantum_computing": 138, "Gold": 138, "Defense_industry": 138} |

## Log
- `17:44:07` theme-momentum.json 95777 2026-12-21T11:31
- `17:44:07` theme-rotation.json 28094 2026-12-21T13:30
- `17:44:07` theme-rotation-state.json 6328 2026-12-21T11:31
- `17:44:07` theme-cascade.json 69151 2026-12-20T18:35
- `17:44:07` themes-detected.json 56983 2026-12-21T06:00
- `17:44:07` theme-tiers.json 170189 2026-12-21T08:00
- `17:44:07` momentum-themes.json 63460 2026-12-21T15:01
- `17:44:07` themes.json 8737 2026-12-21T17:40
- `17:44:07` theme-second-wave.json 132319 2026-12-21T14:05
- `17:44:07` theme-cascade-backtest.json 119400 2026-12-20T22:53
- `17:44:07` retail-attention.json NoSuchKey 
- `17:44:07` ticker-trends.json 33917 2026-12-20T21:01
- `17:44:07` momentum-scanner.json 79432 2026-12-21T11:00
- `17:44:07` momentum-map.json 904816 2026-12-21T17:40
- `17:44:07` money-flow-map.json 1470627 2026-12-21T14:00
- `17:44:07` etf-flows.json 90385 2026-12-21T11:35
- `17:44:07` etf-true-flows.json 1115326 2026-12-21T15:52
- `17:44:07` google-trends.json 11525 2026-12-21T08:00
- `17:44:07` retail-flow.json 668 2026-12-21T11:50
- `17:44:07` momentum-leaders.json 1985364 2026-12-21T09:49
- `17:44:07` etf-universe.json 450305 2026-12-21T12:15
- `17:44:07` global-flow-desk.json 464114 2026-12-18T23:38
- `17:44:07` etf-holdings.json 38011 2026-12-21T12:45
- `17:44:07` smart-money-footprints.json 143924 2026-12-20T22:50
- `17:44:07` systematic-flows.json 102514 2026-12-20T22:56
- `17:44:07` sector-flow-state.json 361435 2026-12-18T21:16
- `17:44:07` industry-rotation.json 195665 2026-12-20T23:47
- `17:44:07` leaders.json 3092394 2026-12-21T03:50
- `17:44:07` strength.json 4733956 2026-12-21T03:40
- `17:44:07` finviz-universe.json 9233279 2026-12-20T22:00
- `17:44:12` justhodl-theme-rotation-engine [] reserved=2
- `17:44:12` justhodl-theme-rotation [] reserved=None
- `17:44:12` justhodl-theme-cascade [] reserved=None
- `17:44:12` justhodl-theme-cascade-backtest [] reserved=None
- `17:44:12` justhodl-theme-classifier [["justhodl-theme-classifier-6h", "ENABLED"]] reserved=None
- `17:44:12` justhodl-theme-detector [] reserved=None
- `17:44:12` justhodl-theme-second-wave [] reserved=None
- `17:44:12` justhodl-theme-tier-classifier [] reserved=None
- `17:44:12` justhodl-retail-attention [] reserved=None
- `17:44:12` justhodl-ticker-trends [] reserved=None
- `17:44:12` justhodl-momentum-scanner [] reserved=None
- `17:44:12` justhodl-google-trends [] reserved=None
- `17:44:12` justhodl-etf-universe [["justhodl-etf-universe-daily", "ENABLED"]] reserved=None
- `17:44:12` justhodl-etf-bank [["justhodl-etf-bank-daily", "ENABLED"]] reserved=None
- `17:44:12` justhodl-etf-holdings [["justhodl-etf-holdings-daily", "ENABLED"]] reserved=None
- `17:44:12` justhodl-retail-flow [["justhodl-retail-flow-daily", "ENABLED"]] reserved=None
- `17:44:20` fmp SMH 5000 2007-02-07
- `17:44:20` fmp XLK 5000 2007-02-07
- `17:44:20` fmp SOXX 5000 2007-02-07
- `17:44:20` fmp IGV 5000 2007-02-07
- `17:44:20` fmp XBI 5000 2007-02-07
- `17:44:20` fmp TAN 4702 2008-04-15
- `17:44:20` fmp URA 4055 2010-11-05
- `17:44:20` fmp INTC 5000 2007-02-07
- `17:44:20` fmp NVDA 5000 2007-02-07
- `17:44:20` fmp ^GSPC 5000 2007-02-07
- `17:44:20` fmp SPY 5000 2007-02-07
- `17:44:20` fmp SMH_adj 5000 2007-02-07
- `17:44:23` ✅ 30 docs, 6029 funds (0 thematic), 0 flow files, 0 holdings
