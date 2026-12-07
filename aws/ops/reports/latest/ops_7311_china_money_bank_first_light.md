# ops 7311 - the China money and credit bank: deployed, and its first fill (apply once)

**Status:** success  
**Duration:** 147.5s  
**Finished:** 2026-12-07T09:59:20+00:00  

## Data

| problems |
|---|
| 0 |

## Log
## A. what is deployed

- `09:56:53` justhodl-china-money: code of 2026-12-07T09:55:35; state Active; 512 MB, 600 s; handler lambda_function.lambda_handler
- `09:56:53` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, pboc_tables.py, china_money.py)
- `09:56:53` ✅ its schedule justhodl-china-money-daily: cron(10 11 * * ? *) UTC, ENABLED
## B. the bucket's engine list

- `09:56:56` ✅ the bucket's engine list is the repository's: 954 engines, this one added (previous copy backed up privately under 20261207T095653Z)
## C. the first fill, once

- `09:56:56` before: 0 objects under the bank's folder; a stranger gets 403 for the reading
- `09:59:18` justhodl-china-money ran 142 s; status 200; function error None
- `09:59:18` its answer: requests 67, refused 0, stopped None, month 2026-10, 2 months behind, objects written 36; problems []
- `09:59:18` ✅ the bank filled every year in one run: {"first_month": "2016-01", "months_of_money": 130, "months_of_financing_stock": 130, "months_of_financing_flow": 130}
- `09:59:18` ✅ the reading: China, 2026-10: broad money +7.14% on the year, narrow money +4.37%, financing outstanding +7.2% (slowing), credit impulse -1.33 points.
- `09:59:18`    broad money 359.06 trn, 7.14% on the year (three months ago 7.75%, a year ago 8.21%); narrow 4.37%; cash 10.7%; narrow less broad -2.76 points
- `09:59:18`    financing 469.16 trn, 7.2% on the year (slowing); month 1.14 trn; twelve months 33.31 trn (-7.7% on the year before); government bonds 40.2% of it; the rest growing 5.2%
- `09:59:18`    credit impulse -1.33 points (three months ago -1.59, a year ago 0.54); the bank's growth changed -1.3 points in twelve months
- `09:59:18` ✅ held from 2016-01: 130 months of money, of the financing stock and of its flow
- `09:59:19` ✅ the panel and the state are kept: 130 months, 11 years (10 complete)
- `09:59:19` ✅ the tables as published are kept outside the published folder: 33 files under china-money-bank/original/
- `09:59:19` ✅ a stranger is refused them (HTTP 403)
- `09:59:20` ✅ a stranger can read the reading, as meant (figures with their source named)
- `09:59:20` ✅ the reading names the three tables' addresses and carries no contact of any person; 15,543 bytes
## Verdict

- `09:59:20` ✅ the bank is live and filled. Its own run is daily 11:10 UTC. NEVER re-run this op as a check.
