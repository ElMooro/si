## value b267ad60 (len 20) kept at ssm /justhodl/nasdaq-datalink/api-key; env nasdaq-datalink-agent:NASDAQ_API_KEY

**Status:** success  
**Duration:** 61.9s  
**Finished:** 2026-12-15T19:33:41+00:00  

## Data

| distinct_values | open_b267ad60 | sharadar_open_any | ssm_names |
|---|---|---|---|
|  |  |  | [('/justhodl/nasdaq-datalink/api-key', '2026-09-09 03:22:41')] |
| 1 |  |  |  |
|  | ['TICKERS', 'SF2', 'DAILY', 'ACTIONS', 'EVENTS', 'SP500', 'INDICATORS'] |  |  |
|  |  | ['ACTIONS', 'DAILY', 'EVENTS', 'INDICATORS', 'SF2', 'SP500', 'TICKERS'] |  |

## Log
- `19:32:52` TICKERS    HTTP 200 rows 2 cols 28 ['SFP', '118289', 'ITEQ', 'AMPLIFY BLUE']  
- `19:32:53` SEP        HTTP 422 rows 0 cols 0 [] QESx08 You cannot use ticker column as a filter.
- `19:33:06` SFP        HTTP 200 rows 0 cols 10 []  
- `19:33:07` SF1        HTTP 200 rows 0 cols 112 []  
- `19:33:14` SF2        HTTP 200 rows 2 cols 24 ['AAPL', '2018-11-21', '4', 'None']  
- `19:33:15` SF3        HTTP 403 rows 0 cols 0 [] QEPx04 You do not have permission to view vendor datatable 'SHARADAR/SF3'. Please subscribe to this database to get access to t
- `19:33:17` DAILY      HTTP 200 rows 2 cols 10 ['AAPL', '2018-12-14', '2021-12-19', '873838.5']  
- `19:33:19` ACTIONS    HTTP 200 rows 2 cols 7 ['2026-12-14', 'relation', 'JPM', 'JPMORGAN CHA']  
- `19:33:20` EVENTS     HTTP 200 rows 2 cols 3 ['GS', '2003-01-09', '34']  
- `19:33:22` SP500      HTTP 200 rows 2 cols 7 ['1999-06-30', 'historical', 'MCD', 'MCDONALDS CO']  
- `19:33:23` METRICS    HTTP 422 rows 0 cols 0 [] QESx08 You cannot use ticker column as a filter.
- `19:33:41` INDICATORS HTTP 200 rows 2 cols 7 ['SF1', 'revenue', 'N', 'N']  
## pack

- `19:33:41` PACK {"b267ad60": {"where": ["ssm /justhodl/nasdaq-datalink/api-key", "env nasdaq-datalink-agent:NASDAQ_API_KEY"], "open_tables": ["TICKERS", "SF2", "DAILY", "ACTIONS", "EVENTS", "SP500", "INDICATORS"], "detail": {"TICKERS": {"status": 200, "rows": 2, "columns": 28, "first_cols": ["table", "permaticker", "ticker", "name", "exchange", "isdelisted", "category", "cusips"], "first_row_head": ["SFP", "118289", "ITEQ", "AMPLIFY BLUE"], "error_code": null, "error": "", "has_cursor": true}, "SEP": {"status": 422, "rows": 0, "columns": 0, "first_cols": [], "first_row_head": [], "error_code": "QESx08", "error": "You cannot use ticker column as a filter.", "has_cursor": false}, "SFP": {"status": 200, "rows": 0, "columns": 10, "first_cols": ["ticker", "date", "open", "high", "low", "close", "volume", "closeadj"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "SF1": {"status": 200, "rows": 0, "columns": 112, "first_cols": ["ticker", "dimension", "calendardate", "datekey", "reportperiod", "fiscalperiod", "lastupdated", "accoci"], "first_row_head": [], "error_code": null, "error": "", "has_cursor": false}, "SF2": {"status": 200, "rows": 2, "columns": 24, "first_cols": ["ticker", "filingdate", "formtype", "issuername", "ownername", "officertitle", "isdirector", "isofficer"], "first_row_head": ["AAPL", "2018-11-21", "4", "None"], "error_code": null, "error": "", "has_cursor": true}, "SF3": {"status": 403, "rows": 0, "columns": 0, "first_cols": [], "first_row_head": [], "error_code": "QEPx04", "error": "You do not have permission to view vendor datatable 'SHARADAR/SF3'. Please subscribe to this database to get access to t", "has_cursor": false}, "DAILY": {"status": 200, "rows": 2, "columns": 10, "first_cols": ["ticker", "date", "lastupdated", "ev", "evebit", "evebitda", "marketcap", "pb"], "first_row_head": ["AAPL", "2018-12-14", "2021-12-19", "873838.5"], "error_code": null, "error": "", "has_cursor": true}, "ACTIONS": {"status": 200, "rows": 2, "columns": 7, "first_cols": ["date", "action", "ticker", "name", "value", "contraticker", "contraname"], "first_row_head": ["2026-12-14", "relation", "JPM", "JPMORGAN CHA"], "error_code": null, "error": "", "has_cursor": true}, "EVENTS": {"status": 200, "rows": 2, "columns": 3, "first_cols": ["ticker", "date", "eventcodes"], "first_row_head": ["GS", "2003-01-09", "34"], "error_code": null, "error": "", "has_cursor": true}, "SP500": {"status": 200, "rows": 2, "columns": 7, "first_cols": ["date", "action", "ticker", "name", "contraticker", "contraname", "note"], "first_row_head": ["1999-06-30", "historical", "MCD", "MCDONALDS CO"], "error_code": null, "error": "", "has_cursor": true}, "METRICS": {"status": 422, "rows": 0, "columns": 0, "first_cols": [], "first_row_head": [], "error_code": "QESx08", "error": "You cannot use ticker column as a filter.", "has_cursor": false}, "INDICATORS": {"status": 200, "rows": 2, "columns": 7, "first_cols": ["table", "indicator", "isfilter", "isprimarykey", "title", "description", "unittype"], "first_row_head": ["SF1", "revenue", "N", "N"], "error_code": null, "error": "", "has_cursor": true}}}}
- `19:33:41` ✅ probe ran (findings above; red only if the probe itself cannot run)
