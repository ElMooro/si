# 7167 - the ratios bank's folder closed to outsiders (dry run), 2026-12-02T16:26+00:00

**Status:** success  
**Duration:** 6.5s  
**Finished:** 2026-12-02T16:26:25+00:00  

## Data

| applied | failed_checks | policy_bytes_after |
|---|---|---|
| False | 0 | 19041 |

## Log
## 1. The rule

- `16:26:19` ✅ the statement JustHodlEnginesOnly20261128 is there as ops 7016 made it (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one); it closes ['backups/*', 'damodaran/*', 'data/warm/exchange-bars/*', 'data/warm/massive-standin/*']
- `16:26:19` policy: 12 statements, 18979 bytes now -> 12 statements, 19041 bytes (limit 20,480)
- `16:26:19` ✅ the policy stays inside its size limit with room to spare (1439 bytes left), and gains no statement
## 2. Nobody outside the engines reads it

- `16:26:19` ✅ no page, site script, worker or page contract reads the folder (none)
- `16:26:19` ✅ the one engine that names it in its own code: ['justhodl-sec-ratios']
- `16:26:19` objects in the folder now: []
- `16:26:25` what the site publishes, before: {"data/equity-risk-premium.json": [206, 206, 206], "data/gf-value.json": [206, 206, 206], "data/warm/damodaran/manifest.json": [206, 206, 206], "data/13f-book.json": [206, 206, 206], "data/leaders.json": [206, 206, 206], "liquidity-data.json": [206, 206, 404], "errors/recent.json": [206, 206, 404]}
- `16:26:25` dry run: the policy was not changed. Set APPLY = True to make the change.
- `16:26:25` ✅ dry run complete: nothing changed
