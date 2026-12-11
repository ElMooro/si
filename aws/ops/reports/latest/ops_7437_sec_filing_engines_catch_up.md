# 7437 - SEC filing engines: one catch-up run after the feed-size fix

**Status:** success  
**Duration:** 29.1s  
**Finished:** 2026-12-11T16:15:17+00:00  

## Log
## justhodl-sec-10kq

- `16:14:48` deployed 2026-12-11T16:10:03.000+0000 (code sha 0x8/P1ccjt5a)
- `16:15:11` invoke status 200 error=None returned {"statusCode": 200, "body": "{\"calls_eligible\":false,\"contract\":\"sec-atom-research.v1\",\"filings\":288,\"ok\":true,\"requested_feeds\":4}"}
- `16:15:12` data/10kq-filings.json before 2026-11-16 05:08:14+00:00, now 2026-12-11 16:15:12+00:00; generated_at 2026-12-11T16:15:09.134013+00:00
- `16:15:12` stats {"fetch_duration_s": 19.201, "total": 288, "total_10k": 31, "total_10k_amended": 3, "total_10q": 250, "total_10q_amended": 4}
- `16:15:12` ✅ justhodl-sec-10kq published again
## justhodl-sec-8k

- `16:15:12` deployed 2026-12-11T16:10:30.000+0000 (code sha GeGDXG5/yuh4)
- `16:15:17` invoke status 200 error=None returned {"statusCode": 200, "body": "{\"calls_eligible\":false,\"contract\":\"sec-atom-research.v1\",\"filings\":94,\"ok\":true,\"requested_feeds\":1}"}
- `16:15:17` data/8k-filings.json before 2026-10-16 22:33:47+00:00, now 2026-12-11 16:15:18+00:00; generated_at 2026-12-11T16:15:14.985489+00:00
- `16:15:17` stats {"fetch_duration_s": 1.167, "high_impact_filings": 45, "last_24h": 94, "red_flag_filings": 6, "total_filings": 94}
- `16:15:17` ✅ justhodl-sec-8k published again
