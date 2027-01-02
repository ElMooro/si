# ops 7565 - lda.gov paging probe

**Status:** success  
**Duration:** 21.7s  
**Finished:** 2026-12-12T04:51:42+00:00  

## Log
## page size

- `04:51:22` page_size 25 -> 200 in 1.7 s, 25 results, 92277 bytes, headers {'x-frame-options': 'DENY', 'x-content-type-options': 'nosniff', 'X-Request-ID': '0.5ab03b17.1797051081.6333a45c'}, next api/v1/filings/?filing_period=third_quarter&filing_year=2026&page=2&page_size=25
- `04:51:23` page_size 100 -> 200 in 1.2 s, 25 results, 92278 bytes, headers {'x-frame-options': 'DENY', 'x-content-type-options': 'nosniff', 'X-Request-ID': '0.5ab03b17.1797051082.6333ac6e'}, next pi/v1/filings/?filing_period=third_quarter&filing_year=2026&page=2&page_size=100
- `04:51:24` page_size 500 -> 200 in 1.1 s, 25 results, 92278 bytes, headers {'x-frame-options': 'DENY', 'x-content-type-options': 'nosniff', 'X-Request-ID': '0.5ab03b17.1797051083.6333b312'}, next pi/v1/filings/?filing_period=third_quarter&filing_year=2026&page=2&page_size=500
- `04:51:25` page_size 1000 -> 200 in 1.0 s, 25 results, 92279 bytes, headers {'x-frame-options': 'DENY', 'x-content-type-options': 'nosniff', 'X-Request-ID': '0.5ab03b17.1797051085.6333b9be'}, next i/v1/filings/?filing_period=third_quarter&filing_year=2026&page=2&page_size=1000
## quick repeats

- `04:51:41` 429 after 12 requests, headers {'Server': 'gunicorn', 'Content-Type': 'application/json', 'Retry-After': '40', 'Allow': 'GET', 'x-frame-options': 'DENY', 'Content-Length': '69', 'x-content-type-options': 'nosniff', 'referrer-policy': 'same-origin', 'cross-origin-opener-policy': 'same-origin', 'Date': 'Sat, 12 Dec 2026 04:51:41 GMT', 'Connection': 'close', 'X-Request-ID': '0.5ab03b17.1797051101.63342bad', 'Strict-Transport-Security': 'max-age=31536000'}, body {"detail":"Request was throttled. Expected available in 40 seconds."}
- `04:51:41` 20 quick pages in 16 s: [(200, 1.6), (200, 1.1), (200, 1.1), (200, 1.0), (200, 1.0), (200, 1.4), (200, 1.8), (200, 1.3), (200, 3.1), (200, 1.0), (200, 1.2), (429, 0.2)]
## filters

- `04:51:41` filings/?client_name=alphabet&filing_year=2026&page_size=25 -> 429 0.1 s {"detail":"Request was throttled. Expected available in 40 seconds."}
- `04:51:41` filings/?client_name=microsoft&filing_year=2026&page_size=25 -> 429 0.1 s {"detail":"Request was throttled. Expected available in 40 seconds."}
- `04:51:42` filings/?filing_dt_posted_after=2026-12-10&page_size=25&ordering=dt_posted -> 429 0.2 s {"detail":"Request was throttled. Expected available in 40 seconds."}
- `04:51:42` filings/?filing_year=2026&filing_period=third_quarter&filing_type=Q3&page_size=5 -> 429 0.2 s {"detail":"Request was throttled. Expected available in 40 seconds."}
- `04:51:42` constants/filing/filingtypes/ -> 200 0.1 s [{"value": "RR", "name": "Registration"}, {"value": "RA", "name": "Registration - Amendment"}, {"value": "Q1", "name": "1st Quarter - Report"}, {"value": "Q1Y", "name": "1st Quarter - Report (No Activity)"}, {"value": "1T", "name": "1st Quarter - Termination"}, {"value": "1TY", "name": "1st Quarter - Termination (No Activity)"}, {"value": "1A", "name": "1st Quarter - Amendment"}, {"value": "1AY", "name": "1st Quarter - Amendment (No Activity)"}, {"value": "1@", "name": "1st Quarter - Termination Amendment"}, {"value": "1@Y", "name": "1st Quarter - Termination Amendment (No Activity)"}, {"value": "Q2", "name": "2nd Quarter - Report"}, {"value": "Q2Y", "name": "2nd Quarter - Report (No Activity)"}, {"value": "2T", "name": "2nd Quarter - Termination"}, {"value": "2TY", "name": "2nd Quarter - Termination (No Activity)"}, {"value": "2A", "name": "2nd Quarter - Amendment"}, {"value": "2AY", "n
## SEC ticker list

- `04:51:42` sec company_tickers -> 200 0.3 s, 10338 entries
- `04:51:42` ✅ probe ran
