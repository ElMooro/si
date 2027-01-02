## 0. what the live engine sends

**Status:** success  
**Duration:** 0.8s  
**Finished:** 2026-12-23T21:55:06+00:00  

## Data

| rtat_at_utc | rtat_http |
|---|---|
| 2026-12-23T21:55:05+00:00 | 429 |

## Log
- `21:55:05` engine request form: GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?date=2026-12-22&qopts.per_page=10000&api_key=REDACTED
- `21:55:05` engine User-Agent: justhodl-sharadar-bank/1.0 (personal research); host is data.nasdaq.com directly, no redirect in between
- `21:55:05` ndl_limit stop left: 0.0 h; lease: {"holder": null, "until": 0}
## 1. the endpoint Nasdaq support suggested, once

- `21:55:05` NDAQ/RTAT request at 2026-12-23T21:55:05+00:00: GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<KEY>
- `21:55:06` NDAQ/RTAT HTTP 429; headers {"date": "Wed, 23 Dec 2026 21:55:06 GMT"}
- `21:55:06` NDAQ/RTAT full error text: {"quandl_error":{"message":"You have exceeded the API speed limit and your account has temporarily been disabled.  Please contact clientsuccess@nasdaq.com for more information.","code":"QELx06"}}
- `21:55:06` recorded ndl_limit stop: no engine asks Nasdaq again for 6 hours
- `21:55:06` ✅ still refused: HTTP 429 at 2026-12-23T21:55:05+00:00
