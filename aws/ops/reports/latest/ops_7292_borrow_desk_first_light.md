# ops 7292 - first light of the borrow desk (apply once)

**Status:** success  
**Duration:** 4.6s  
**Finished:** 2026-12-07T05:52:16+00:00  

## Data

| bytes | failures | shown | tickers |
|---|---|---|---|
| 43528 | 0 | 446 | 19212 |

## Log
## A. what is deployed

- `05:52:12` justhodl-borrow-desk: code of 2026-12-07T05:51:16; state Active; 512 MB, 120 s
- `05:52:12` ✅ justhodl-borrow-desk: the deployed code is the repository's, byte for byte (lambda_function.py, borrow_desk.py)
- `05:52:12` ✅ schedule justhodl-borrow-desk-daily: cron(50 14 ? * MON-FRI *) ENABLED (America/New_York)
## B. the bucket's schedule manifest and engine list

- `05:52:12` ✅ the repository's manifest declares the schedule
- `05:52:13` ✅ the bucket's manifest now declares justhodl-borrow-desk-daily; its rules and its other 484 schedules are as they were (previous copy under s3://justhodl-ops-private-857687956942/backups/schedule-manifest/20261207T055212Z/)
- `05:52:13` ✅ the bucket's engine list is the repository's: 953 engines (was 952); gained ['justhodl-borrow-desk']; no longer named []
## C. the desk, once

- `05:52:16` justhodl-borrow-desk ran 3 s; status 200; function error None
- `05:52:16` returned: {"ok": true, "engine": "justhodl-borrow-desk", "version": "1.0.0", "dry_run": false, "day": "2026-12-04", "tickers": 19212, "named": 11463, "boards": {"dearest": 300, "rising": 0, "falling": 0, "scarce": 150}, "shown": {"tickers": 446, "of": 19212}, "history_days": 1, "change_basis_sessions": null, "bytes": 43528, "written": true}
- `05:52:16` ✅ the desk read the bank and wrote its document: 19212 tickers, boards {'dearest': 300, 'rising': 0, 'falling': 0, 'scarce': 150}
- `05:52:16` ✅ data/borrow-desk.json: 43,528 bytes, day 2026-12-04, file read 2026-12-06 23:28:13 New York, generated 2026-12-07T05:52:15Z
- `05:52:16` ✅ an excerpt: 446 of 19212 tickers on the boards; the whole table is not in the document
- `05:52:16` ✅ no identifier of a security and no address in the document
- `05:52:16` ✅ every ticker with a fee is in one band: [('under 1%', 9006), ('1 to 5%', 4544), ('5 to 10%', 1964), ('10 to 25%', 2177), ('25 to 50%', 617), ('50 to 100%', 366), ('over 100%', 404)]
- `05:52:16` ✅ a visitor can read the desk's document
- `05:52:16` ✅ a stranger is still refused the bank itself: [403]
- `05:52:16`    Dearest to borrow        300 rows; first: [['CHSN', 'Chanson International Ho', 'stock', 4438.4777, 1000], ['GDHG', 'Golden Heaven Group Hold', 'stock', 2244.2478, 91]]
- `05:52:16`    Fee rising                 0 rows; first: []
- `05:52:16`    Fee falling                0 rows; first: []
- `05:52:16`    Fewest shares on offer   150 rows; first: [['HWGV', 'Hotchkis & Wiley Global ', 'fund', 113.9407, 5], ['FSML', 'Franklin Small Cap Enhan', 'fund', 84.6659, 7]]
