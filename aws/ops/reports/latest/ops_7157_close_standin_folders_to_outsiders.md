# 7157 - the stand-in's two folders closed to outsiders (dry run), 2026-12-02T14:06+00:00

**Status:** success  
**Duration:** 7.8s  
**Finished:** 2026-12-02T14:06:57+00:00  

## Data

| applied | failed_checks | policy_bytes_after |
|---|---|---|
| False | 0 | 18979 |

## Log
## 1. The rule

- `14:06:49` ✅ the statement JustHodlEnginesOnly20261128 is there as ops 7016 made it (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one); it closes ['backups/*', 'damodaran/*']
- `14:06:49` policy: 12 statements, 18847 bytes now -> 12 statements, 18979 bytes (limit 20,480)
- `14:06:49` ✅ the policy stays inside its size limit with room to spare (1501 bytes left), and gains no statement
## 2. Nobody outside the engines reads them

- `14:06:49` ✅ no page, site script, worker or page contract reads either folder (none)
- `14:06:50` engines that name them in their own code: ['justhodl-actions-index', 'justhodl-exchange-bars']; and aws/shared/massive_standin.py, bundled into the shim's importers
- `14:06:51` asked from outside before, at the bucket: {"data/warm/massive-standin/dividends/KO.json.gz": 206, "data/warm/massive-standin/splits/AAPL.json.gz": 206, "data/warm/massive-standin/_index/actions-manifest.json": 206, "data/warm/massive-standin/_index/actions-state.json.gz": 206, "data/warm/exchange-bars/BTCUSD.json.gz": 206, "data/warm/exchange-bars/manifest.json": 206}
- `14:06:57` what the site publishes, before: {"data/equity-risk-premium.json": [206, 206, 206], "data/gf-value.json": [206, 206, 206], "data/warm/damodaran/manifest.json": [206, 206, 206], "data/13f-book.json": [206, 206, 206], "data/leaders.json": [206, 206, 206], "liquidity-data.json": [206, 206, 404], "errors/recent.json": [206, 206, 404]}
- `14:06:57` ✅ read from inside the account before: {'data/warm/massive-standin/dividends/KO.json.gz': 5708, 'data/warm/massive-standin/splits/AAPL.json.gz': 392, 'data/warm/massive-standin/_index/actions-manifest.json': 963, 'data/warm/massive-standin/_index/actions-state.json.gz': 383384, 'data/warm/exchange-bars/BTCUSD.json.gz': 116788, 'data/warm/exchange-bars/manifest.json': 1988}
- `14:06:57` dry run: the policy was not changed. Set APPLY = True to make the change.
- `14:06:57` ✅ dry run complete: nothing changed
