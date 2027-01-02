# ops 7579 - ECB history rerun and page proof

**Status:** failure  
**Duration:** 83.5s  
**Finished:** 2026-12-12T06:45:17+00:00  

## Data

| errors | fresh | total |
|---|---|---|
| [] | 105 | 108 |

## Log
- `06:44:24` invoke: {"statusCode": 200, "body": "{\"series\": 108, \"fresh\": 105, \"errors\": 0}"}
- `06:44:25` spf_longterm       invalid 2026-Q4 2.01905 first 1999-Q1
- `06:44:25` hicp_services      fresh 2026-11 3.1 first 2000-12
- `06:44:25` hicp_energy        fresh 2026-11 18.1 first 1997-01
- `06:44:25` hicp_headline      fresh 2026-11 3.7 first 1997-01
- `06:44:25` gdp_yoy            fresh 2026-Q3 1.28608 first 1997-Q1
- `06:44:25` retail_turnover    fresh 2026-10 104.3 first 2000-01
- `06:44:25` indprod_total_yoy  fresh 2026-09 -1.2036 first 1998-01
- `06:44:25` excess_liquidity   fresh 2026-12-10 2034.263 first 2024-09-27
- `06:44:25` not fresh: esi unvalidated 2026-12-11
- `06:44:25` not fresh: spf_longterm invalid 2026-Q4
- `06:44:25` not fresh: t2_de_minus_it unvalidated 2026-04-01
- `06:44:25` ✗ survey of forecasters series
- `06:44:25` installing playwright
- `06:44:44` prodgrid: Economic Sentiment (ESI) 95.8 1980→2026-11 · 36.4%ile 📈 Industrial Production · YoY -1.2036% 1998→2026-09 · 25.2%ile 📈 Manufacturing · YoY -1.0152% 1998→2026-09 · 25.2%ile 📈 Real M1 Growth -1.5225% 1997→2026-10 · 9.2%ile 📈
- `06:44:44` ipyoygrid: Total (incl. construction) -1.2036% 1998→2026-09 · 25.2%ile 📈 Manufacturing (excl. construction) -1.0152% 1998→2026-09 · 25.2%ile 📈 Intermediate Goods +0.4551% 1998→2026-09 · 49.9%ile 📈 Capital Goods +1.1605% 1998→2026-09 · 42.3%ile 📈 Consumer Durables +1.1828% 1998→2026-09 · 60.3%ile 📈 Consumer Non-durables -7.1492% 1998→2026-09 · 2.3%ile 📈 Energy -6.2727% 1998→2026-09 · 3.8%ile 📈
- `06:44:44` retail tile: Retail Turnover · 6m
-0.2% ▼
- `06:44:44` gdp text: GDP Growth · COINCIDENT
+1.3%
- `06:44:49` modal hicp_core: Euro-area core HICP, excluding energy, food, alcohol and tobacco (% y/y) ⬇ CSV × 1997-01 → 2026-11 · 359 pts · monthly 1Y 5Y 10Y MAX Value % chg YoY %
- `06:44:49` ✅ modal hicp_core shows 2026 data
- `06:44:53` modal retail_turnover: Retail trade volume — euro area (index 2021=100, seasonally adjusted) ⬇ CSV × 2000-01 → 2026-10 · 322 pts · monthly 1Y 5Y 10Y MAX Value % chg YoY % Value % chg YoY %
- `06:44:53` ✅ modal retail_turnover shows 2026 data
- `06:44:57` modal it_de_10y_bp: Italy minus Germany 10-year government bond yield (bp) ⬇ CSV × 1997-01 → 2026-11 · 359 pts · monthly 1Y 5Y 10Y MAX Value % chg YoY % Value % chg YoY % Value % chg YoY %
- `06:44:57` ✅ modal it_de_10y_bp shows 2026 data
- `06:45:01` modal spf_longterm: ECB Survey of Professional Forecasters — longer-term inflation expectation (%) ⬇ CSV × 1999-Q1 → 2026-Q4 · 106 pts · quarterly 1Y 5Y 10Y MAX Value % chg YoY % Value % chg YoY % Value % chg YoY % Value % chg YoY %
- `06:45:01` ✅ modal spf_longterm shows 2026 data
- `06:45:01` ✅ production tiles not stuck at late 2025
- `06:45:01` ✅ /ecb.html script errors [], failed []
- `06:45:17` roll: THEMES · Eurostat 569,104,533 series / 324,653 MB (freshest 0.1h) · GDELT 411,624 files / 92,749 MB (freshest 9.4h) import alerts now: dead-lanes:ACTION_REQUIRED command-desk RED/AMBER = section flags + freshness, not one bug
- `06:45:17` ✅ data page summary reads live catalog
- `06:45:17` ✅ /data.html script errors [], failed []
