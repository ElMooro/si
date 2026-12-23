## 1. the stored key

**Status:** success  
**Duration:** 553.8s  
**Finished:** 2026-12-23T23:10:41+00:00  

## Data

| as_of | dec15_version | new_version | page_status | sharadar_http |
|---|---|---|---|---|
|  | 2 | 3 |  |  |
|  |  |  |  | 200 |
| 2026-12-22 |  |  | live |  |

## Log
- `23:01:28` saved the 20-character key as version 3; the Dec 15 key stays in history as version 2
## 2. our own pause

- `23:01:28` stop on file: caller ops, at 2026-12-23T21:55:06+00:00, until 2026-12-24T03:55:06+00:00
- `23:01:28` cleared it (it was the one ops 16490 set at 21:55 UTC)
## 3. load the retail history, one run at a time

- `23:05:50` run 1 (263 s): {"status": "partial", "as_of": "2026-12-22", "days": 495, "profiled": 1984, "states": {"NEUTRAL": 1572, "CAPITULATING": 16, "SELLING_RIP": 67, "BUYING": 189, "BUYING_DIP": 7, "SELLING": 130, "CHASING": 3}, "seconds": 261.1}
- `23:05:50`    [access] paid 
- `23:05:50`    [bank] 2026: 245 days by export in 81 s
- `23:05:50`    [bank] 2025: 250 days by export in 66 s
- `23:05:50`    [bank] out of time before 2024; next run goes on
- `23:05:50`    load state: first 2025-01-02, last 2026-12-22, years {'2025': 250}, current year loaded 2026, complete False
- `23:08:41` run 2 (171 s): {"status": "partial", "as_of": "2026-12-22", "days": 495, "profiled": 1984, "states": {"NEUTRAL": 1572, "CAPITULATING": 16, "SELLING_RIP": 67, "BUYING": 189, "BUYING_DIP": 7, "SELLING": 130, "CHASING": 3}, "seconds": 170.3}
- `23:08:41`    [access] paid 
- `23:08:41`    [bank] 0 new day(s) after 2026-12-22 (0 rows)
- `23:08:41`    [bank] 2024: 0 days by export in 19 s
- `23:08:41`    [bank] 2023: 0 days by export in 19 s
- `23:08:41`    [bank] 2022: 0 days by export in 19 s
- `23:08:41`    [bank] 2021: 0 days by export in 20 s
- `23:08:41`    [bank] 2020: 0 days by export in 21 s
- `23:08:41`    [bank] 2019: 0 days by export in 19 s
- `23:08:41`    [bank] out of time before 2018; next run goes on
- `23:08:41`    load state: first 2025-01-02, last 2026-12-22, years {'2019': 0, '2020': 0, '2021': 0, '2022': 0, '2023': 0, '2024': 0, '2025': 250}, current year loaded 2026, complete False
- `23:10:34` run 3 (113 s): {"status": "live", "as_of": "2026-12-22", "days": 495, "profiled": 1984, "states": {"NEUTRAL": 1572, "CAPITULATING": 16, "SELLING_RIP": 67, "BUYING": 189, "BUYING_DIP": 7, "SELLING": 130, "CHASING": 3}, "seconds": 112.7}
- `23:10:34`    [access] paid 
- `23:10:34`    [bank] 0 new day(s) after 2026-12-22 (0 rows)
- `23:10:34`    [bank] 2018: 0 days by export in 19 s
- `23:10:34`    [bank] 2017: 0 days by export in 19 s
- `23:10:34`    [bank] 2016: 0 days by export in 19 s
- `23:10:34`    load state: first 2025-01-02, last 2026-12-22, years {'2016': 0, '2017': 0, '2018': 0, '2019': 0, '2020': 0, '2021': 0, '2022': 0, '2023': 0, '2024': 0, '2025': 250}, current year loaded 2026, complete True
## 4. Sharadar, one call

- `23:10:41` SHARADAR/TICKERS: HTTP 200, 1 row(s)
## 5. the public page document

- `23:10:41` retail-flow.json: status live, generated 2026-12-23T23:10:34+00:00, as_of 2026-12-22
- `23:10:41` coverage: {"first_day": "2025-01-02", "last_day": "2026-12-22", "days": 495, "tickers_today": 2034, "profiled": 1984, "years": ["2025"], "prices_through": "2026-12-22"}
- `23:10:41` ✅ done
