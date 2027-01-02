# 7167 - the ratios bank's folder closed to outsiders (APPLY), 2026-12-02T16:30+00:00

**Status:** success  
**Duration:** 45.4s  
**Finished:** 2026-12-02T16:30:53+00:00  

## Data

| applied | failed_checks | policy_bytes_after |
|---|---|---|
| True | 0 | 19041 |

## Log
## 1. The rule

- `16:30:07` ✅ the statement JustHodlEnginesOnly20261128 is there as ops 7016 made it (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one); it closes ['backups/*', 'damodaran/*', 'data/warm/exchange-bars/*', 'data/warm/massive-standin/*']
- `16:30:07` policy: 12 statements, 18979 bytes now -> 12 statements, 19041 bytes (limit 20,480)
- `16:30:07` ✅ the policy stays inside its size limit with room to spare (1439 bytes left), and gains no statement
## 2. Nobody outside the engines reads it

- `16:30:07` ✅ no page, site script, worker or page contract reads the folder (none)
- `16:30:08` ✅ the one engine that names it in its own code: ['justhodl-sec-ratios']
- `16:30:08` objects in the folder now: []
- `16:30:16` what the site publishes, before: {"data/equity-risk-premium.json": [206, 206, 206], "data/gf-value.json": [206, 206, 206], "data/warm/damodaran/manifest.json": [206, 206, 206], "data/13f-book.json": [206, 206, 206], "data/leaders.json": [206, 206, 206], "liquidity-data.json": [206, 206, 404], "errors/recent.json": [206, 206, 404]}
## 3. The change

- `16:30:16` the policy as it was is kept at backups/bucket-policy/20261202T163016Z-before-ratios-folder.policy (18979 bytes of text)
- `16:30:17` ✅ the policy carries the statement with five folders and every other statement it had, unchanged
## 4. From outside and from inside, after

- `16:30:45` asked from outside after (bucket, data proxy, site): {"data/warm/sec-ratios/_closed.json": [403, 403, 403], "data/warm/massive-standin/_index/reference-manifest.json": [403, 403, 403], "data/warm/exchange-bars/manifest.json": [403, 403, 403]}
- `16:30:45` ✅ the bucket refuses every one of them to a stranger
- `16:30:45` ✅ the data proxy and the site hand none of them out either
- `16:30:46` ✅ read from inside the account: {'data/warm/sec-ratios/_closed.json': 58, 'data/warm/massive-standin/_index/reference-manifest.json': 1415, 'data/warm/exchange-bars/manifest.json': 1988}
- `16:30:53` ✅ what the site publishes is served as before: {"data/equity-risk-premium.json": [206, 206, 206], "data/gf-value.json": [206, 206, 206], "data/warm/damodaran/manifest.json": [206, 206, 206], "data/13f-book.json": [206, 206, 206], "data/leaders.json": [206, 206, 206], "liquidity-data.json": [206, 206, 404], "errors/recent.json": [206, 206, 404]}
- `16:30:53` ✅ the ratios bank's folder is for the engines only
