# ops 7580 - ECB survey date, chart switch, lobbying pages

**Status:** success  
**Duration:** 167.0s  
**Finished:** 2026-12-12T07:02:37+00:00  

## Data

| fresh | total |
|---|---|
| 106 | 108 |

## Log
- `07:01:07` invoke: {"statusCode": 200, "body": "{\"series\": 108, \"fresh\": 106, \"errors\": 0}"}
- `07:01:07` not fresh: esi unvalidated 2026-12-11
- `07:01:07` not fresh: t2_de_minus_it unvalidated 2026-04-01
- `07:01:07` spf_longterm {"status": "fresh", "age_days": 72, "max_age_days": 180, "observation_date": "2026-Q4", "period_end": "2026-12-31"}
- `07:01:07` ✅ survey of forecasters series fresh
- `07:01:07` installing playwright
- `07:01:41` chart modes 1.1.2
- `07:01:45` modal hicp_core: switches 1 | Euro-area core HICP, excluding energy, food, alcohol and tobacco (% y/y) ⬇ CSV × 1997-01 → 2026-11 · 359 pts · monthly 1Y 5Y 10Y MAX Value % chg YoY %
- `07:01:49` modal retail_turnover: switches 1 | Retail trade volume — euro area (index 2021=100, seasonally adjusted) ⬇ CSV × 2000-01 → 2026-10 · 322 pts · monthly 1Y 5Y 10Y MAX Value % chg YoY %
- `07:01:52` modal it_de_10y_bp: switches 1 | Italy minus Germany 10-year government bond yield (bp) ⬇ CSV × 1997-01 → 2026-11 · 359 pts · monthly 1Y 5Y 10Y MAX Value % chg YoY %
- `07:01:56` modal spf_longterm: switches 1 | ECB Survey of Professional Forecasters — longer-term inflation expectation (%) ⬇ CSV × 1999-Q1 → 2026-Q4 · 106 pts · quarterly 1Y 5Y 10Y MAX Value % chg YoY %
- `07:01:56` ✅ one chart switch per pop-up [1, 1, 1, 1]
- `07:01:56` spf on page: JUSTHODL·AI As of 12-11 21:51Z · 9 h old SPX 7,065.9 +0.3% · 12-11 20:59Z last close COMP 23,588 +1.1% · 12-11 21:00Z last close BTC 46,743 -0.3% · 12-11 21:51Z
- `07:01:56` ✅ /ecb.html script errors [], failed []
- `07:02:16` engine data docs: ['data/lobbying-intel.json']
- `07:02:16`   2026-Q3 official LDA reports
- `07:02:16`   generated 2026-12-12T06:46:00+00:00 · lobbying_intel_v2_lda · source=lda.gov (U.S. Senate Office of Public Records, Lobbying Disclosure Act filings) · 2026-Q3 against 2025-Q3, 2025-Q4, 2026-Q1, 2026-Q
- `07:02:16`   Lobbying Disclosure Act filings from lda.gov, the U.S. Senate Office of Public Records. The Office of Public Records cannot vouch for the data. Retrieved 2026-12-12.
- `07:02:16` ✅ /lobbying.html shows no June-frozen Quiver cache
- `07:02:16` ✅ lobbying page reads official filings for 2026-Q3
- `07:02:16` ✅ /lobbying.html script errors [], failed []
- `07:02:36` engine data docs: ['data/lobbying-intel.json', 'data/political-stocks.json', 'data/congress-direct.json', 'data/congress-party-map.json']
- `07:02:36`   generated 2026-12-11T14:00:24+00:00 · political_stocks_v1_s3cached · 90d Congress lookback
- `07:02:36` ✅ /political.html shows no June-frozen Quiver cache
- `07:02:36` ✅ /political.html script errors [], failed []
