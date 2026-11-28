# 7016 - backups/ and damodaran/ refused to outsiders (dry run: nothing is changed), 2026-11-28T16:57+00:00

**Status:** success  
**Duration:** 12.8s  
**Finished:** 2026-11-28T16:57:54+00:00  

## Data

| applied | backup_files | failed_checks | fred_key_in_backup | functions_carrying_it | policy_bytes_after | same_as_parameter_store |
|---|---|---|---|---|---|---|
|  | 3 |  | True | 494 |  | True |
| False |  | 0 |  |  | 18847 |  |

## Log
## 1. The key in the backup: is it the one in use?

- `16:57:42` backups/ holds 3 files, 2.0 MB: a json file (2043327 bytes), a json file (4665 bytes), a json file (340 bytes)
- `16:57:42` secret-shaped settings in those files: ['FRED_API_KEY']
- `16:57:51` the FRED key in the backup IS the one in the parameter store today; of 495 functions that carry a FRED key in their settings, 494 carry this one
## 2. The rule

- `16:57:51` ✅ the new statement has the shape of the audit's own (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one)
- `16:57:51` the statement: {"Sid": "JustHodlEnginesOnly20261128", "Effect": "Deny", "Principal": "*", "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": ["arn:aws:s3:::justhodl-dashboard-live/backups/*", "arn:aws:s3:::justhodl-dashboard-live/damodaran/*"], "Condition": {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}}
- `16:57:51` policy: 11 statements, 18544 bytes now -> 12 statements, 18847 bytes (limit 20,480)
- `16:57:51` ✅ the policy stays inside its size limit with room to spare (1633 bytes left)
- `16:57:52` ✅ no published page contract reads backups/ or damodaran/ (none)
- `16:57:52` ✅ no page, site script or worker reads either folder (none)
- `16:57:52` ✅ what the site publishes matches neither closed folder
- `16:57:53` asked from outside before: {"backups/<file 0>": [206, 206], "backups/<file 1>": [206, 206], "backups/<file 2>": [206, 206], "damodaran/derived/company-industry-us.json": [206, 206], "damodaran/derived/company-industry-us.json.gz": [403, 403], "damodaran/raw/indname.xls": [403, 403]}
- `16:57:54` what the site publishes, before: {"data/equity-risk-premium.json": 206, "data/industry-benchmarks.json": 206, "data/gf-value.json": 206, "data/eva-spread.json": 206, "data/warm/damodaran/manifest.json": 206, "liquidity-data.json": 206, "errors/recent.json": 206}
- `16:57:54` dry run: the policy was not changed. Set APPLY = True to make the change.
- `16:57:54` ✅ dry run complete: nothing changed
