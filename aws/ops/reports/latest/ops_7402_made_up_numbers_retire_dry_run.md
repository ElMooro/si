# 7402 - made-up numbers: real Google Trends + switch off three random-value engines (DRY RUN for the switch-off)

**Status:** success  
**Duration:** 36.2s  
**Finished:** 2026-12-11T04:15:27+00:00  

## Data

| dry_run | engines |
|---|---|
| True | 3 |

## Log
## A. justhodl-google-trends, one run

- `04:15:25` invoke 34s status=200 function_error=None body={"statusCode": 200, "body": "{\"success\": true, \"version\": \"2.0.0\", \"n_daily_trending\": 10, \"n_indices_loaded\": 6, \"composite_regime\": \"NORMAL\", \"market_fear_index\": 40.7, \"bull_bear_pulse\": 9.8, \"regime_changed\": true, \"alert_sent\": false, \"elapsed_seconds\": 32.8, \"session_cookies\": [\"NID\"]}"}
- `04:15:25`    log: === google-trends v2.0.0 · 2026-12-11T04:14:52.462897+00:00 ===
- `04:15:25`    log: fetching trending searches (RSS)...
- `04:15:25`    log: trending: 10 items
- `04:15:25`    log: session cookies: ['NID']
- `04:15:25`    log: crypto_fear: cur=23.3 prior=59.7 d=-36.3pp TRANQUIL (3/3 terms)
- `04:15:25`    log: employment_stress: cur=64.7 prior=60.3 d=+4.3pp ELEVATED (3/3 terms)
- `04:15:25`    log: recession_fear: cur=35.7 prior=36.3 d=-0.7pp WATCHING (3/3 terms)
- `04:15:25`    log: melt_up_attention: cur=39.3 prior=49.3 d=-10.0pp WATCHING (3/3 terms)
- `04:15:25`    log: fed_attention: cur=18.3 prior=11.0 d=+7.3pp TRANQUIL (3/3 terms)
- `04:15:25`    log: ai_hype: cur=26.0 prior=26.7 d=-0.7pp TRANQUIL (3/3 terms)
- `04:15:25`    log: data/google-trends.json written
- `04:15:25`    log: REPORT RequestId: eedfb2db-48ad-41ac-92cb-cbc66a5c7883	Duration: 32864.87 ms	Billed Duration: 33313 ms	Memory Size: 512 MB	Max Memory Used: 101 MB	Init Duration: 447.87 ms
- `04:15:25`    log: XRAY TraceId: 1-6b1b78bb-64592e242bb94d0c7debd774	SegmentId: fd8d5c3aaa00cfc8	Sampled: true
- `04:15:25` doc: version=2.0.0 generated_at=2026-12-11T04:15:25.225714+00:00 trending=10 indices_loaded=6/6 regime=NORMAL fear=40.7 pulse=9.8
- `04:15:25`    crypto_fear        current=23.3 prior_7d=59.7 delta=-36.3 regime=TRANQUIL as_of=2026-12-10 terms={'bitcoin crash': 11, 'crypto crash': 7, 'cryptocurrency scam': 52} errors={}
- `04:15:25`    employment_stress  current=64.7 prior_7d=60.3 delta=4.3 regime=ELEVATED as_of=2026-12-10 terms={'layoffs': 35, 'unemployment': 99, 'looking for a job': 60} errors={}
- `04:15:25`    recession_fear     current=35.7 prior_7d=36.3 delta=-0.7 regime=WATCHING as_of=2026-12-10 terms={'recession': 51, 'financial crisis': 45, 'stock market crash': 11} errors={}
- `04:15:25`    melt_up_attention  current=39.3 prior_7d=49.3 delta=-10.0 regime=WATCHING as_of=2026-12-10 terms={'buy stocks': 50, 'all time high': 49, 'trending stocks': 19} errors={}
- `04:15:25`    fed_attention      current=18.3 prior_7d=11.0 delta=7.3 regime=TRANQUIL as_of=2026-12-10 terms={'fed rate hike': 20, 'fomc meeting': 9, 'powell speech': 26} errors={}
- `04:15:25`    ai_hype            current=26.0 prior_7d=26.7 delta=-0.7 regime=TRANQUIL as_of=2026-12-10 terms={'ai stocks': 25, 'nvidia stock': 20, 'openai': 33} errors={}
- `04:15:25`    trending: hugo camberos (1000+) ['Sports Illustrated', 'Al Bat']
- `04:15:25`    trending: jokic (500+) ['Nugg Love', 'Sports Illustrated']
- `04:15:25`    trending: denver nuggets vs golden state warriors match player stats (200+) ['USA Today', 'ESPN']
- `04:15:25`    trending: cody white (500+) ['Sports Illustrated', 'Yahoo Sports']
- `04:15:25`    trending: gilgeous alexander (200+) ['Thunderous Intentions', 'Yahoo Sports']
- `04:15:25`    trending: will reichard (2000+) ['NFL.com', 'NFL.com']
- `04:15:25` ✅ the deployed engine is v2.0.0
- `04:15:25` ✅ trending searches loaded from Google's feed
- `04:15:25` ✅ at least one search-interest index loaded (6 of 6)
## B. the three engines (would be held)

- `04:15:27` governor mode=enforce stage=NORMAL capped=3
- `04:15:27` google-trends-agent: every search-interest value is random.randint/uniform; replaced by justhodl-google-trends
- `04:15:27`    reserved=2 governor_cap=False rules=[] code=kIs25c8Sfy3a modified=2026-05-22T10:55:29
- `04:15:27` ✅ google-trends-agent has no ENABLED EventBridge rule
- `04:15:27`    would back up settings + package to s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/<stamp>/google-trends-agent/ and ask the governor to hold it
- `04:15:27` ecb-data-daily-updater: fills missing ECB indicator values with random.uniform into openbb-lambda-data/ecb_data.json
- `04:15:27`    reserved=None governor_cap=False rules=[] code=5g1di/9wYM8L modified=2026-10-08T16:18:48
- `04:15:27` ✅ ecb-data-daily-updater has no ENABLED EventBridge rule
- `04:15:27`    would back up settings + package to s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/<stamp>/ecb-data-daily-updater/ and ask the governor to hold it
- `04:15:27` ofrapi: OFR stress series are a random walk (random.gauss) written to macro-data-lake/scraped_data/ofr/latest.json
- `04:15:27`    reserved=0 governor_cap=True rules=[] code=vHwVA7ScqgC1 modified=2026-10-08T16:19:48
- `04:15:27` ✅ ofrapi has no ENABLED EventBridge rule
- `04:15:27`    would back up settings + package to s3://justhodl-ops-private-857687956942/backups/retire-made-up-numbers-2026-12-11/<stamp>/ofrapi/ and ask the governor to hold it (already CAP: nothing to do)
- `04:15:27` ✅ clean
