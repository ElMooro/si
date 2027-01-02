# 7157 - the stand-in's two folders closed to outsiders (APPLY), 2026-12-02T14:10+00:00

**Status:** success  
**Duration:** 45.6s  
**Finished:** 2026-12-02T14:11:23+00:00  

## Data

| applied | failed_checks | policy_bytes_after |
|---|---|---|
| True | 0 | 18979 |

## Log
## 1. The rule

- `14:10:38` ✅ the statement JustHodlEnginesOnly20261128 is there as ops 7016 made it (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one); it closes ['backups/*', 'damodaran/*']
- `14:10:38` policy: 12 statements, 18847 bytes now -> 12 statements, 18979 bytes (limit 20,480)
- `14:10:38` ✅ the policy stays inside its size limit with room to spare (1501 bytes left), and gains no statement
## 2. Nobody outside the engines reads them

- `14:10:38` ✅ no page, site script, worker or page contract reads either folder (none)
- `14:10:38` engines that name them in their own code: ['justhodl-actions-index', 'justhodl-exchange-bars']; and aws/shared/massive_standin.py, bundled into the shim's importers
- `14:10:39` asked from outside before, at the bucket: {"data/warm/massive-standin/dividends/KO.json.gz": 206, "data/warm/massive-standin/splits/AAPL.json.gz": 206, "data/warm/massive-standin/_index/actions-manifest.json": 206, "data/warm/massive-standin/_index/actions-state.json.gz": 206, "data/warm/exchange-bars/BTCUSD.json.gz": 206, "data/warm/exchange-bars/manifest.json": 206}
- `14:10:47` what the site publishes, before: {"data/equity-risk-premium.json": [206, 206, 206], "data/gf-value.json": [206, 206, 206], "data/warm/damodaran/manifest.json": [206, 206, 206], "data/13f-book.json": [206, 206, 206], "data/leaders.json": [206, 206, 206], "liquidity-data.json": [206, 206, 404], "errors/recent.json": [206, 206, 404]}
- `14:10:48` ✅ read from inside the account before: {'data/warm/massive-standin/dividends/KO.json.gz': 5708, 'data/warm/massive-standin/splits/AAPL.json.gz': 392, 'data/warm/massive-standin/_index/actions-manifest.json': 963, 'data/warm/massive-standin/_index/actions-state.json.gz': 383384, 'data/warm/exchange-bars/BTCUSD.json.gz': 116788, 'data/warm/exchange-bars/manifest.json': 1988}
## 3. The change

- `14:10:48` the policy as it was is kept at backups/bucket-policy/20261202T141048Z-before-standin-folders.policy (18847 bytes of text)
- `14:10:49` ✅ the policy carries the statement with four folders and every other statement it had, unchanged
## 4. From outside and from inside, after

- `14:11:15` asked from outside after (bucket, data proxy, site): {"data/warm/massive-standin/dividends/KO.json.gz": [403, 403, 403], "data/warm/massive-standin/splits/AAPL.json.gz": [403, 403, 403], "data/warm/massive-standin/_index/actions-manifest.json": [403, 403, 403], "data/warm/massive-standin/_index/actions-state.json.gz": [403, 403, 403], "data/warm/exchange-bars/BTCUSD.json.gz": [403, 403, 403], "data/warm/exchange-bars/manifest.json": [403, 403, 403]}
- `14:11:15` ✅ the bucket refuses every one of them to a stranger
- `14:11:15` ✅ the data proxy and the site hand none of them out either
- `14:11:16` ✅ read from inside the account as before: {'data/warm/massive-standin/dividends/KO.json.gz': 5708, 'data/warm/massive-standin/splits/AAPL.json.gz': 392, 'data/warm/massive-standin/_index/actions-manifest.json': 963, 'data/warm/massive-standin/_index/actions-state.json.gz': 383384, 'data/warm/exchange-bars/BTCUSD.json.gz': 116788, 'data/warm/exchange-bars/manifest.json': 1988}
- `14:11:23` ✅ what the site publishes is served as before: {"data/equity-risk-premium.json": [206, 206, 206], "data/gf-value.json": [206, 206, 206], "data/warm/damodaran/manifest.json": [206, 206, 206], "data/13f-book.json": [206, 206, 206], "data/leaders.json": [206, 206, 206], "liquidity-data.json": [206, 206, 404], "errors/recent.json": [206, 206, 404]}
- `14:11:23` ✅ both folders are for the engines only
