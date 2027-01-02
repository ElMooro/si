- `22:54:53` parameter version 1: set 2026-09-09 03:22:41 by arn:aws:iam::857687956942:user/github-actions-justhodl, length 20
- `22:54:53` parameter version 2: set 2026-12-15 19:57:54 by arn:aws:iam::857687956942:root, length 32 (current)
**Status:** success  
**Duration:** 98.4s  
**Finished:** 2026-12-23T22:56:31+00:00  

## Data

| a_at | a_http | b_at | b_http | matches |
|---|---|---|---|---|
| 2026-12-23T22:54:53+00:00 | 429 | 2026-12-23T22:55:58+00:00 | 200 |  |
|  |  |  |  | 1 |

## Log
## a) stored key (32 characters)

- `22:54:53` a: request at 2026-12-23T22:54:53+00:00, GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<KEY>
- `22:54:53` a: HTTP 429
- `22:54:53` a: full answer: {"quandl_error":{"message":"You have exceeded the API speed limit and your account has temporarily been disabled.  Please contact clientsuccess@nasdaq.com for more information.","code":"QELx06"}}
## b) older key (20 characters)

- `22:56:14` b: request at 2026-12-23T22:55:58+00:00, GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<KEY>
- `22:56:14` b: HTTP 200
- `22:56:14` b: 1 row(s) came back; columns ['date', 'ticker', 'activity', 'sentiment'] (row not printed: licensed data)
## c) does the 32-character key equal any other key in the system?

- `22:56:18` Parameter Store: 141 parameters compared
- `22:56:20` Secrets Manager: 9 secrets compared
- `22:56:31` Lambda: 1054 functions compared
- `22:56:31` matches: ['env nasdaq-datalink-agent:NASDAQ_API_KEY (holds the OLDER key)']
- `22:56:31` ✅ a 429, b 200
