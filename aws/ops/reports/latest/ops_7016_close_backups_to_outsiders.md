# 7016 - backups/ and damodaran/ refused to outsiders (APPLY), 2026-11-28T17:10+00:00

**Status:** success  
**Duration:** 14.5s  
**Finished:** 2026-11-28T17:10:29+00:00  

## Data

| applied | backup_files | failed_checks | fred_key_in_backup | functions_carrying_it | policy_bytes_after | same_as_parameter_store |
|---|---|---|---|---|---|---|
|  | 4 |  | True | 494 |  | True |
| True |  | 0 |  |  | 18847 |  |

## Log
## 1. The key in the backup: is it the one in use?

- `17:10:15` backups/ holds 4 files, 2.1 MB: 20261128T165914Z-before-JustHodlEnginesOnly20261128.policy (2144 bytes), openbb-simple-working-20260801.json (2043327 bytes), ops-4231-rollback.json (4665 bytes), scrapeMacroData-env-20260801.json (340 bytes)
- `17:10:15` secret-shaped settings in those files: ['FRED_API_KEY']
- `17:10:24` the FRED key in the backup IS the one in the parameter store today; of 495 functions that carry a FRED key in their settings, 494 carry this one
## 2. The rule

- `17:10:24` ✅ the new statement has the shape of the audit's own (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one)
- `17:10:24` the statement: {"Sid": "JustHodlEnginesOnly20261128", "Effect": "Deny", "Principal": "*", "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": ["arn:aws:s3:::justhodl-dashboard-live/backups/*", "arn:aws:s3:::justhodl-dashboard-live/damodaran/*"], "Condition": {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}}
- `17:10:24` policy: 12 statements, 18847 bytes now -> 12 statements, 18847 bytes (limit 20,480) | the statement is already there
- `17:10:24` ✅ the policy stays inside its size limit with room to spare (1633 bytes left)
- `17:10:24` ✅ no published page contract reads backups/ or damodaran/ (none)
- `17:10:25` ✅ no page, site script or worker reads either folder (none)
- `17:10:25` ✅ what the site publishes matches neither closed folder
- `17:10:26` asked from outside before: {"backups/opensearch/openbb-simple-working-20260801.json": [403, 403], "backups/ops-4231-rollback.json": [403, 403], "backups/scrapeMacroData-env-20260801.json": [403, 403], "damodaran/derived/company-industry-us.json": [403, 403], "damodaran/derived/company-industry-us.json.gz": [403, 403], "damodaran/raw/indname.xls": [403, 403]}
- `17:10:27` what the site publishes, before: {"data/equity-risk-premium.json": 206, "data/industry-benchmarks.json": 206, "data/gf-value.json": 206, "data/eva-spread.json": 206, "data/warm/damodaran/manifest.json": 206, "liquidity-data.json": 206, "errors/recent.json": 206}
## 3. The change

- `17:10:27` the statement is in the policy as written here: nothing to change
- `17:10:27` ✅ the policy carries the new statement and every statement it had, unchanged
## 4. From outside, from inside, and the site

- `17:10:27` asked from outside after (1 tries): {"backups/opensearch/openbb-simple-working-20260801.json": [403, 403], "backups/ops-4231-rollback.json": [403, 403], "backups/scrapeMacroData-env-20260801.json": [403, 403], "damodaran/derived/company-industry-us.json": [403, 403], "damodaran/derived/company-industry-us.json.gz": [403, 403], "damodaran/raw/indname.xls": [403, 403]}
- `17:10:27` ✅ a stranger is refused every one of them at the bucket and at the data proxy
- `17:10:28` ✅ from inside the account they read as before ({"backups/opensearch/openbb-simple-working-20260801.json": 64, "backups/ops-4231-rollback.json": 64, "backups/scrapeMacroData-env-20260801.json": 64, "damodaran/derived/company-industry-us.json": 64, "damodaran/derived/company-industry-us.json.gz": 64, "damodaran/raw/indname.xls": 64})
- `17:10:28` ✅ the reader the two engines carry still reads the company map (4785 companies)
- `17:10:29` what the site publishes, after: {"data/equity-risk-premium.json": 206, "data/industry-benchmarks.json": 206, "data/gf-value.json": 206, "data/eva-spread.json": 206, "data/warm/damodaran/manifest.json": 206, "liquidity-data.json": 206, "errors/recent.json": 206}
- `17:10:29` ✅ what the site publishes is served exactly as before
- `17:10:29` ✅ backups/ and damodaran/ are refused to anyone outside the account; nothing was deleted; the site serves what it served
