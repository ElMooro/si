# 7403 - made-up numbers: real Google Trends + switch off three random-value engines (APPLY)

**Status:** success  
**Duration:** 7.9s  
**Finished:** 2026-12-11T04:38:56+00:00  

## Data

| dry_run | engines |
|---|---|
| False | 3 |

## Log
## B. the three engines (held)

- `04:38:50` governor mode=enforce stage=NORMAL capped=3
- `04:38:50` google-trends-agent: every search-interest value is random.randint/uniform; replaced by justhodl-google-trends
- `04:38:50`    reserved=2 governor_cap=False rules=[] code=kIs25c8Sfy3a modified=2026-05-22T10:55:29
- `04:38:50` ✅ google-trends-agent has no ENABLED EventBridge rule
- `04:38:51`    backed up settings + 2279-byte package to s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/20261211T043850Z/google-trends-agent/
- `04:38:52`    governor: {"function": "google-trends-agent", "status": "held ({\"applied\": 1})", "reserved": 0}
- `04:38:52` ✅ google-trends-agent reserved concurrency is 0 (0)
- `04:38:52` ecb-data-daily-updater: fills missing ECB indicator values with random.uniform into openbb-lambda-data/ecb_data.json
- `04:38:52`    reserved=None governor_cap=False rules=[] code=5g1di/9wYM8L modified=2026-10-08T16:18:48
- `04:38:52` ✅ ecb-data-daily-updater has no ENABLED EventBridge rule
- `04:38:53`    backed up settings + 2547-byte package to s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/20261211T043850Z/ecb-data-daily-updater/
- `04:38:53`    governor: {"function": "ecb-data-daily-updater", "status": "held ({\"applied\": 1})", "reserved": 0}
- `04:38:54` ✅ ecb-data-daily-updater reserved concurrency is 0 (0)
- `04:38:54` ofrapi: OFR stress series are a random walk (random.gauss) written to macro-data-lake/scraped_data/ofr/latest.json
- `04:38:54`    reserved=0 governor_cap=True rules=[] code=vHwVA7ScqgC1 modified=2026-10-08T16:19:48
- `04:38:54` ✅ ofrapi has no ENABLED EventBridge rule
- `04:38:55`    backed up settings + 21933-byte package to s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/20261211T043850Z/ofrapi/
- `04:38:55`    governor: {"function": "ofrapi", "status": "already held by CAP", "reserved": 0}
- `04:38:55` ✅ ofrapi reserved concurrency is 0 (0)
- `04:38:55` ✅ all three are on the governor's CAP list (manual release only)
- `04:38:56` ✅ google-trends-agent's public URL no longer serves values (HTTP 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}')
- `04:38:56` way back for one engine: invoke justhodl-spend-governor with {"action":"release_cap","function":F,"confirm":F,"reason":...}; packages and settings under s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/20261211T043850Z/
- `04:38:56` ✅ clean
