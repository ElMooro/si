# ops 7692 - slower recheck of flagged Bloomberg-style commands inside chart.html

**Status:** success  
**Duration:** 119.1s  
**Finished:** 2026-12-13T07:30:51+00:00  

## Data

| commands | page_check | page_no_chart_table | page_ok | panel_ok |
|---|---|---|---|---|
| 5 |  |  |  |  |
|  | 2 | 1 | 1 | 1 |

## Log
- `07:28:52` installing playwright
## by command

- `07:30:51` HP      Historical prices                  [PAGE OK] bars 11587 | {"src": "drawn in place", "text": 3476, "charts": 0, "rows": 61, "bad": [], "head": "HP \u00b7 Historical prices \u00d7 HP \u00b7 AAPL \u00b7 last 60 bars \u00b7 1d Date O H L C Vol % 2026-12-11 341.42 342.35 338.15 338.65 41,328,815 -0.81 2026-12-10 348.20 35 | 
- `07:30:51` CORR    Correlation                        [PAGE, NO CHART/TABLE] bars 11587 | {"src": "drawn in place", "text": 1953, "charts": 0, "rows": 0, "bad": [], "head": "Correlation Matrix \u00b7 ALERT Open page \u2197 \u00d7 HELD UP VS DUMPED SPY 705.29 \u00b7 2026-12-11 \u00b7 Last 21 down days \u221223.1% \u00b7 2026-10-16 \u2192 2026-12-10  | 
- `07:30:51` GF      Fundamentals / valuation           [PANEL OK] bars 11587 | {"text": 542, "head": "P/E (TTM) 37.59 PEG 1.85 P/S (TTM) 10.28 P/B (TTM) 44.02 EV/EBITDA 28.8 DIV YIELD % 0.32 Valuation \u2014 FMP EOD/TTM \u00b7 as of 2026-12-12 P/E (TTM) 37.59 P/E 10y low "} | 
- `07:30:51` ETF     ETF desk / holdings                [PAGE CHECK] bars 11587 | {"src": "/etf.html", "text": 11202, "charts": 0, "rows": 0, "bad": ["unavailable"], "tiles": 221, "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 10 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,9 | 
- `07:30:51` HM      Heat map                           [PAGE CHECK] bars 11587 | {"src": "/universe-heatmap.html?v=20261014b", "text": 43096, "charts": 0, "rows": 0, "bad": ["unavailable"], "tiles": 976, "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 10 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 2 | 
## summary

- `07:30:51` ✅ ran 5 commands; 1 need a look: ['CORR']
