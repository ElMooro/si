# 7094 - the older 13F quarters read once more (rule 2, engine 1.2.0)

**Status:** success  
**Duration:** 263.7s  
**Finished:** 2026-11-30T16:41:44+00:00  

## Data

| arista_quarters | exxon_quarters | failed_checks | quarters | quarters_written |
|---|---|---|---|---|
| 14 | 14 | 0 | 14 | 1 |

## Log
## 1. The names filers write now

- `16:41:01` from a dry run of the engine on the runner (nothing written): 4885 names in 221 s, peak 1419 MB; period 2026-09-30
- `16:41:01` a CUSIP the reference gave to an unrelated company, set right by the name filers write: 19 (['ABTC', 'AGH', 'AREN', 'BBBY', 'BKH', 'BMO', 'BNBX', 'FNGR', 'FWONK', 'GAMB', 'IMMP', 'INDV', 'LEG', 'LIN', 'MGPI', 'TBRG', 'UL', 'VRAR'])
- `16:41:01` ✅ 4885 names; Exxon Mobil is written ['EXXONMOBIL'], Arista ['ARISTANETWORKS']
## 2. The older quarters

- `16:41:05` 13F windows in the warehouse: 19; quarters on file: ['2023-03-31', '2023-06-30', '2023-09-30', '2023-12-31', '2024-03-31', '2024-06-30', '2024-09-30', '2024-12-31', '2025-03-31', '2025-06-30', '2025-09-30', '2025-12-31', '2026-03-31', '2026-06-30']
- `16:41:05` 2026-03-31: kept from a two-quarter read (the engine's own joining): left as it is
- `16:41:05` 2025-12-31: already kept under the rule (76 names joined)
- `16:41:05` 2025-09-30: already kept under the rule (91 names joined)
- `16:41:05` 2025-06-30: already kept under the rule (112 names joined)
- `16:41:05` 2025-03-31: already kept under the rule (141 names joined)
- `16:41:05` 2024-12-31: already kept under the rule (166 names joined)
- `16:41:05` 2024-09-30: already kept under the rule (174 names joined)
- `16:41:05` 2024-06-30: already kept under the rule (204 names joined)
- `16:41:05` 2024-03-31: already kept under the rule (212 names joined)
- `16:41:05` 2023-12-31: already kept under the rule (233 names joined)
- `16:41:05` 2023-09-30: already kept under the rule (255 names joined)
- `16:41:05` 2023-06-30: already kept under the rule (262 names joined)
- `16:41:44` 2023-03-31 kept: 6854 filers, 12125 tickers (11875 before), $38.64tn ($38.08tn before); joined by name 268 ['ACB', 'ACET', 'ADIL', 'ADV', 'AESI', 'AEVA', 'AGEN', 'AGL', 'AHT', 'AKA', 'ALGS', 'ALIT', 'AMC', 'AMCR', 'AMRN', 'AMWL', 'ANET', 'ANGI', 'APTV', 'AQB', 'AQMS', 'ARQQ', 'ARR', 'ASMB', 'ASND', 'ASTI', 'ATER', 'ATOS', 'ATRA', 'AU', 'AUID', 'AVTX', 'AWP', 'AZN', 'BARK', 'BBBY', 'BBUC', 'BCDA', 'BDSX', 'BEPC']; tickers gained [('XOM', 260.1), ('BLK', 106.2), ('HON', 94.6), ('LRCX', 61.0), ('TEL', 38.5), ('ANET', 35.1), ('APTV', 28.0), ('DD', 25.0), ('ABC', 24.7), ('OKE', 19.4)]; no longer there [('XONA.DE', 260.1), ('6D81.DE', 25.0), ('COR', 24.7), ('0KCI.L', 19.4), ('COG', 17.2), ('RVTY', 13.9), ('UEF8.DE', 13.3), ('ONC', 10.3)] (39 s)
- `16:41:44` quarters written now: 1
## 3. Quarter by quarter

- `16:41:44` XOM: 14 of 14 quarters; holders [('2023-03-31', 3381), ('2023-06-30', 3405), ('2023-09-30', 3470), ('2023-12-31', 3580), ('2024-03-31', 3645), ('2024-06-30', 3806), ('2024-09-30', 3824), ('2024-12-31', 4095), ('2025-03-31', 4145), ('2025-06-30', 4117), ('2025-09-30', 4122), ('2025-12-31', 4415), ('2026-03-31', 4787), ('2026-06-30', 4253)]
- `16:41:44` ANET: 14 of 14 quarters; holders [('2023-03-31', 879), ('2023-06-30', 925), ('2023-09-30', 1001), ('2023-12-31', 1161), ('2024-03-31', 1310), ('2024-06-30', 1370), ('2024-09-30', 1450), ('2024-12-31', 1452), ('2025-03-31', 1524), ('2025-06-30', 1620), ('2025-09-30', 1832), ('2025-12-31', 1913), ('2026-03-31', 2043), ('2026-06-30', 2254)]
- `16:41:44` AAPL: 14 of 14 quarters; holders [('2023-03-31', 4316), ('2023-06-30', 4413), ('2023-09-30', 4456), ('2023-12-31', 4682), ('2024-03-31', 4794), ('2024-06-30', 4941), ('2024-09-30', 4943), ('2024-12-31', 5404), ('2025-03-31', 5430), ('2025-06-30', 5454), ('2025-09-30', 5478), ('2025-12-31', 5893), ('2026-03-31', 6106), ('2026-06-30', 6106)]
- `16:41:44` CVX: 14 of 14 quarters; holders [('2023-03-31', 3141), ('2023-06-30', 3174), ('2023-09-30', 3230), ('2023-12-31', 3299), ('2024-03-31', 3372), ('2024-06-30', 3399), ('2024-09-30', 3390), ('2024-12-31', 3615), ('2025-03-31', 3716), ('2025-06-30', 3630), ('2025-09-30', 3714), ('2025-12-31', 3869), ('2026-03-31', 4294), ('2026-06-30', 4116)]
- `16:41:44` SNDK: 6 of 14 quarters; holders [('2023-03-31', None), ('2023-06-30', None), ('2023-09-30', None), ('2023-12-31', None), ('2024-03-31', None), ('2024-06-30', None), ('2024-09-30', None), ('2024-12-31', None), ('2025-03-31', 408), ('2025-06-30', 406), ('2025-09-30', 503), ('2025-12-31', 713), ('2026-03-31', 1182), ('2026-06-30', 1818)]
- `16:41:44` ✅ Exxon Mobil is in 14 of 14 quarters
- `16:41:44` ✅ Arista Networks is in 14 of 14 quarters
- `16:41:44` ✅ no identifier stands among the names joined
- `16:41:44` ✅ the older quarters are kept under the rule; the function writes the ticker files at its own run
