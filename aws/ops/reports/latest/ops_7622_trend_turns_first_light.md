# ops 7622 - trend turns: deployed, and its first reading

**Status:** success  
**Duration:** 11.9s  
**Finished:** 2026-12-12T19:20:47+00:00  

## Data

| bucket | econ | econ_3m_ago | listed | markets | missing | month | read | status |
|---|---|---|---|---|---|---|---|---|
| {'range': '50 to 65%', 'months': 125, 'avg_pct': 11.9, 'up_share': 85} | 63.0 | 40.6 | 141 | 24.3 | 0 | 2026-10 | 141 |  |
|  |  |  |  |  |  |  |  | GREEN |

## Log
## A. what is deployed

- `19:20:36` justhodl-trend-turns: code of 2026-12-12T19:19:34; 512 MB, 600 s
- `19:20:36` ✅ deployed code is the repository's
- `19:20:36` ✅ schedule justhodl-trend-turns-daily: cron(15 17 * * ? *) ENABLED
## B. one run by hand

- `19:20:46` ran in 10 s
- `19:20:46`   log: START RequestId: ac1b18a8-80a7-4edf-b5f9-7fc48b6eba6c Version: $LATEST
- `19:20:46`   log: [fetch] 142 of 142 series
- `19:20:46`   log: [build] 141 measures, headline 2026-10 63.0
- `19:20:46`   log: [trend-turns] wrote data/trend-turns.json (169769 bytes), headline month 2026-10
- `19:20:46`   log: END RequestId: ac1b18a8-80a7-4edf-b5f9-7fc48b6eba6c
- `19:20:46`   log: REPORT RequestId: ac1b18a8-80a7-4edf-b5f9-7fc48b6eba6c	Duration: 9954.55 ms	Billed Duration: 10087 ms	Memory Size: 512 MB	Max Memory Used: 137 MB	Init Duration: 131.46 ms	
- `19:20:46`   log: XRAY TraceId: 1-6b1d9e84-4369c6811db3abc37c2cbb85	SegmentId: bfcf153f335a8f50	Sampled: true	
- `19:20:46` answer: {"ok": true, "head": "2026-10", "econ": 63.0, "counts": {"turned_good": 4, "turned_bad": 7, "turned_neutral": 5, "waiting": 24, "losing_steam": 23, "gaining": 3, "stale": 6}, "measures": 141, "missing": [], "signals": 0}
- `19:20:47` ✅ data/trend-turns.json is public
- `19:20:47` counts: {"turned_good": 4, "turned_bad": 7, "turned_neutral": 5, "waiting": 24, "losing_steam": 23, "gaining": 3, "stale": 6}
- `19:20:47` ✅ measures read: 141 of 141
- `19:20:47` ✅ the S&P 500 first
- `19:20:47` ✅ breadth starts January 1996 (372 months)
- `19:20:47` ✅ headline month 2026-10 is 2 months back
- `19:20:47` ✅ recent turns listed: 70
