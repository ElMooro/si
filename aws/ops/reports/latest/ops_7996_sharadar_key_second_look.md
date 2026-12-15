## value b267ad60 (len 20) kept at ssm /justhodl/nasdaq-datalink/api-key; env nasdaq-datalink-agent:NASDAQ_API_KEY

**Status:** success  
**Duration:** 38.4s  
**Finished:** 2026-12-15T19:44:39+00:00  

## Data

| distinct_values | open_b267ad60 | sharadar_open_any | ssm_names |
|---|---|---|---|
|  |  |  | [('/justhodl/nasdaq-datalink/api-key', '2026-09-09 03:22:41')] |
| 1 |  |  |  |
|  | ['SF1 {}', 'SF1 {"ticker": "AAPL"}', 'SEP {}', 'SFP {}', 'METRICS {}', 'TICKERS {"table": "SF1"}'] |  |  |
|  |  | ['METRICS {}', 'SEP {}', 'SF1 {"ticker": "AAPL"}', 'SF1 {}', 'SFP {}', 'TICKERS {"table": "SF1"}'] |  |

## Log
- `19:44:14` SF1      {}                                   HTTP 200 rows 3 cols 112 ['JPM', 'MRY', '2023-12-31', '2023-12-31', '2023-12-31']  
- `19:44:19` SF1      {"ticker": "AAPL"}                   HTTP 200 rows 2 cols 112 ['AAPL', 'MRY', '2022-12-31', '2022-09-24', '2022-09-24']  
- `19:44:20` SF1      {"calendardate.gte": "2026-01-01"}   HTTP 200 rows 0 cols 112 []  
- `19:44:23` SEP      {}                                   HTTP 200 rows 3 cols 10 ['TRV', '2018-12-18', '120.41', '121.07', '118.42']  
- `19:44:24` SEP      {"date": "2026-12-12"}               HTTP 200 rows 0 cols 10 []  
- `19:44:26` SFP      {}                                   HTTP 200 rows 3 cols 10 ['FAB', '2018-10-26', '52.01', '52.188', '51.7']  
- `19:44:27` SFP      {"date": "2026-12-12"}               HTTP 200 rows 0 cols 10 []  
- `19:44:30` DAILY    {"date": "2026-12-12"}               HTTP 200 rows 0 cols 10 []  
- `19:44:36` METRICS  {}                                   HTTP 200 rows 3 cols 22 ['HACK', '2026-12-14', '2026-12-14', '1.15', '0.87']  
- `19:44:37` METRICS  {"date": "2026-12-12"}               HTTP 200 rows 0 cols 22 []  
- `19:44:38` SF2      {"filingdate.gte": "2026-12-01"}     HTTP 200 rows 0 cols 24 []  
- `19:44:39` TICKERS  {"table": "SF1"}                     HTTP 200 rows 3 cols 28 ['SF1', '196290', 'A', 'AGILENT TECH', 'NYSE']  
## pack

- `19:44:39` PACK {"b267ad60": {"where": ["ssm /justhodl/nasdaq-datalink/api-key", "env nasdaq-datalink-agent:NASDAQ_API_KEY"], "open_tables": ["SF1 {}", "SF1 {\"ticker\": \"AAPL\"}", "SEP {}", "SFP {}", "METRICS {}", "TICKERS {\"table\": \"SF1\"}"], "detail": {"SF1 {}": {"status": 200, "rows": 3, "columns": 112, "first_cols": ["ticker", "dimension", "calendardate", "datekey", "reportperiod", "fiscalperiod", "lastupdated", "accoci"], "first_row_head": ["JPM", "MRY", "2023-12-31", "2023-12-31", "2023-12-31"], "error_code": null, "error": "", "has_cursor": true}, "SF1 {\"ticker\": \"AAPL\"}": {"status": 200, "rows": 2, "columns": 112, "first_cols": ["ticker", "dimension", "calendardate", "datekey", "reportperiod", "fiscalperiod", "lastupdated", "accoci"], "first_row_head": ["AAPL", "MRY", "2022-12-31", "2022-09-24", "2022-09-24"], "error_code": null, "error": "", "has_cursor": false}, "SF1 {\"calendardate.gte\": \"2026-01-01\"}": {"status": 200, "rows": 0, "columns": 112, "first_cols": ["ticker", "dimension", "calendardate", "datekey", "reportperiod", "fiscalperiod", "lastupdated", "accoci"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "SEP {}": {"status": 200, "rows": 3, "columns": 10, "first_cols": ["ticker", "date", "open", "high", "low", "close", "volume", "closeadj"], "first_row_head": ["TRV", "2018-12-18", "120.41", "121.07", "118.42"], "error_code": null, "error": "", "has_cursor": true}, "SEP {\"date\": \"2026-12-12\"}": {"status": 200, "rows": 0, "columns": 10, "first_cols": ["ticker", "date", "open", "high", "low", "close", "volume", "closeadj"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "SFP {}": {"status": 200, "rows": 3, "columns": 10, "first_cols": ["ticker", "date", "open", "high", "low", "close", "volume", "closeadj"], "first_row_head": ["FAB", "2018-10-26", "52.01", "52.188", "51.7"], "error_code": null, "error": "", "has_cursor": true}, "SFP {\"date\": \"2026-12-12\"}": {"status": 200, "rows": 0, "columns": 10, "first_cols": ["ticker", "date", "open", "high", "low", "close", "volume", "closeadj"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "DAILY {\"date\": \"2026-12-12\"}": {"status": 200, "rows": 0, "columns": 10, "first_cols": ["ticker", "date", "lastupdated", "ev", "evebit", "evebitda", "marketcap", "pb"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "METRICS {}": {"status": 200, "rows": 3, "columns": 22, "first_cols": ["ticker", "date", "lastupdated", "beta1y", "beta5y", "dividendyieldforward", "dividendyieldtrailing", "high52w"], "first_row_head": ["HACK", "2026-12-14", "2026-12-14", "1.15", "0.87"], "error_code": null, "error": "", "has_cursor": true}, "METRICS {\"date\": \"2026-12-12\"}": {"status": 200, "rows": 0, "columns": 22, "first_cols": ["ticker", "date", "lastupdated", "beta1y", "beta5y", "dividendyieldforward", "dividendyieldtrailing", "high52w"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "SF2 {\"filingdate.gte\": \"2026-12-01\"}": {"status": 200, "rows": 0, "columns": 24, "first_cols": ["ticker", "filingdate", "formtype", "issuername", "ownername", "officertitle", "isdirector", "isofficer"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "TICKERS {\"table\": \"SF1\"}": {"status": 200, "rows": 3, "columns": 28, "first_cols": ["table", "permaticker", "ticker", "name", "exchange", "isdelisted", "category", "cusips"], "first_row_head": ["SF1", "196290", "A", "AGILENT TECH", "NYSE"], "error_code": null, "error": "", "has_cursor": true}}}}
- `19:44:39` ✅ probe ran (findings above; red only if the probe itself cannot run)
