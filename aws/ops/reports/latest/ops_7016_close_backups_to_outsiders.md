# 7016 - backups/ and damodaran/ refused to outsiders (APPLY), 2026-11-28T16:58+00:00

**Status:** failure  
**Duration:** 20.4s  
**Finished:** 2026-11-28T16:59:19+00:00  

## Error

```
SystemExit: 1
```

## Data

| applied | backup_files | failed_checks | fred_key_in_backup | functions_carrying_it | policy_bytes_after | same_as_parameter_store |
|---|---|---|---|---|---|---|
|  | 3 |  | True | 494 |  | True |
| True |  | 1 |  |  | 18847 |  |

## Log
## 1. The key in the backup: is it the one in use?

- `16:58:59` backups/ holds 3 files, 2.0 MB: openbb-simple-working-20260801.json (2043327 bytes), ops-4231-rollback.json (4665 bytes), scrapeMacroData-env-20260801.json (340 bytes)
- `16:58:59` secret-shaped settings in those files: ['FRED_API_KEY']
- `16:59:09` the FRED key in the backup IS the one in the parameter store today; of 495 functions that carry a FRED key in their settings, 494 carry this one
## 2. The rule

- `16:59:09` ✅ the new statement has the shape of the audit's own (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one)
- `16:59:09` the statement: {"Sid": "JustHodlEnginesOnly20261128", "Effect": "Deny", "Principal": "*", "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": ["arn:aws:s3:::justhodl-dashboard-live/backups/*", "arn:aws:s3:::justhodl-dashboard-live/damodaran/*"], "Condition": {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}}
- `16:59:09` policy: 11 statements, 18544 bytes now -> 12 statements, 18847 bytes (limit 20,480)
- `16:59:09` ✅ the policy stays inside its size limit with room to spare (1633 bytes left)
- `16:59:09` ✅ no published page contract reads backups/ or damodaran/ (none)
- `16:59:10` ✅ no page, site script or worker reads either folder (none)
- `16:59:10` ✅ what the site publishes matches neither closed folder
- `16:59:12` asked from outside before: {"backups/opensearch/openbb-simple-working-20260801.json": [206, 206], "backups/ops-4231-rollback.json": [206, 206], "backups/scrapeMacroData-env-20260801.json": [206, 206], "damodaran/derived/company-industry-us.json": [206, 206], "damodaran/derived/company-industry-us.json.gz": [403, 403], "damodaran/raw/indname.xls": [403, 403]}
- `16:59:14` what the site publishes, before: {"data/equity-risk-premium.json": 206, "data/industry-benchmarks.json": 206, "data/gf-value.json": 206, "data/eva-spread.json": 206, "data/warm/damodaran/manifest.json": 206, "liquidity-data.json": 206, "errors/recent.json": 206}
## 3. The change

- `16:59:14` the policy as it was is kept at backups/bucket-policy/20261128T165914Z-before-JustHodlEnginesOnly20261128.policy (18544 bytes of text)
- `16:59:15` the policy now has 12 statements
- `16:59:15` ✅ the policy carries the new statement and every statement it had, unchanged
## 4. From outside, from inside, and the site

- `16:59:17` asked from outside after (1 tries): {"backups/opensearch/openbb-simple-working-20260801.json": [403, 206], "backups/ops-4231-rollback.json": [403, 403], "backups/scrapeMacroData-env-20260801.json": [403, 403], "damodaran/derived/company-industry-us.json": [403, 206], "damodaran/derived/company-industry-us.json.gz": [403, 403], "damodaran/raw/indname.xls": [403, 403]}
- `16:59:17` ✗ a stranger is refused every one of them at the bucket and at the data proxy
- `16:59:17` ✅ from inside the account they read as before ({"backups/opensearch/openbb-simple-working-20260801.json": 64, "backups/ops-4231-rollback.json": 64, "backups/scrapeMacroData-env-20260801.json": 64, "damodaran/derived/company-industry-us.json": 64, "damodaran/derived/company-industry-us.json.gz": 64, "damodaran/raw/indname.xls": 64})
- `16:59:18` ✅ the reader the two engines carry still reads the company map (4785 companies)
- `16:59:19` what the site publishes, after: {"data/equity-risk-premium.json": 206, "data/industry-benchmarks.json": 206, "data/gf-value.json": 206, "data/eva-spread.json": 206, "data/warm/damodaran/manifest.json": 206, "liquidity-data.json": 206, "errors/recent.json": 206}
- `16:59:19` ✅ what the site publishes is served exactly as before
- `16:59:19` ✗ 1 check(s) failed
