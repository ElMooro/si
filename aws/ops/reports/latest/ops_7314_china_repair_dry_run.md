# ops 7314 - the China repair on today's documents, before deploy (read only), 2026-12-07 10:41 UTC

**Status:** success  
**Duration:** 1.0s  
**Finished:** 2026-12-07T10:41:37+00:00  

## Data

| failures | status |
|---|---|
| 0 | GREEN |

## Log
- `10:41:36` ✅ the bank's reading: month 2026-10, 2 months behind, stale False
## 1. justhodl-china-liquidity 2.1.0: the document with the reading as declared context

- `10:41:36` ✅ official_money: month 2026-10; M2 7.14%, M1 4.37%, M0 10.7%; financing 7.2% (slowing); impulse -1.33 pts; 2206 bytes
- `10:41:36` ✅ every flag of the block is False: {"forecast_qualified": false, "calls_eligible": false, "sizing_eligible": false, "execution_eligible": false}
- `10:41:36` headline carried: China, 2026-10: broad money +7.14% on the year, narrow money +4.37%, financing outstanding +7.2% (slowing), credit impulse -1.33 points.
- `10:41:36` ✅ top-level names that differ from today's document: ['compiler_sha256', 'generated_at', 'official_money', 'version']
- `10:41:36` ✅ verdict untouched: regime WAIT, portfolio_action WAIT, calls_eligible False; version 2.1.0
- `10:41:36` ✅ the engine's own money, credit_impulse and tsf blocks are exactly today's (m1 None, m2 None, impulse None)
- `10:41:36` ✅ the reader is named among the compilers (5 files)
- `10:41:36` document size 4,024,552 bytes (today 4,022,368)
- `10:41:36` ✅ without the reading the block says why and the engine still publishes: "the China money reading was not there"
## 2. justhodl-boom-stage 1.9.0: the CN-broad pair

- `10:41:37` today (version 1.7.2): stage NA (missing leg); value {"flow_trn_cny": null, "period": null, "src": "PBoC TSF flow (credit impulse)", "yoy_pct": null}
- `10:41:37` ✅ the value leg from the bank: new financing over 12 months -7.7% on the 12 before (2026-10, ¥33.31 trn); context {"month": "2026-10", "months_behind": 2, "new_financing_12m_trn": 33.31, "new_financing_12m_yoy_pct": -7.7, "new_financing_year_to_date_trn": 28.61, "new_financing_year_to_date_change_trn": -2.29, "financing_outstanding_yoy_pct": 7.2, "financing_trend": "slowing", "credit_impulse_pp": -1.33, "m2_yoy_pct": 7.14, "source": "data/china-money.json (the People's Bank of China's monthly tables)", "page": "/china-money.html"}
- `10:41:37` ✅ with gateway-port volume -13.5% against its baseline the pair would read CONTRACTION (value and volume both falling — demand fade)
- `10:41:37` the liquidity engine's own reading of the release: flow None, change on the year None (a figure there would still take the leg)
## 3. justhodl-global-tide 1.2: the China leg

- `10:41:37` today (version 1.1): {"injection_score": null, "stance": null, "m2_yoy_pct": 8.21, "m1_yoy_pct": 1.5, "usdcny": -0.8436244606457373}
- `10:41:37` ✅ next run: {"injection_score": null, "stance": null, "m2_yoy_pct": 7.14, "m1_yoy_pct": 4.37, "usdcny": 6.6643, "month": "2026-10", "months_behind": 2, "stale": false, "m2_trend": "slowing", "financing_yoy_pct": 7.2, "financing_trend": "slowing", "credit_impulse_pp": -1.33, "money_source": "People's Bank of China monthly tables (data/china-money.json)", "money_why": null, "page": "/china-money.html"}
- `10:41:37` ✅ no injection score is made up: the tide's score keeps ["Fed 13w +12bn", "ECB -2", "BoJ -2"]
- `10:41:37` ✅ without the reading it shows no money growth rather than the older calculation's: {"m2_yoy_pct": null, "m1_yoy_pct": null, "usdcny": 6.6643, "money_why": "no China money reading"}
## Verdict

