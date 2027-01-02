# ops 15810 - owners behind the Dec 23 freshness findings: portwatch (72 h), trade-map (70 h), nasdaq-datalink-agent (58 h), te-feed (57 h), equity-ftd (140 h), capital-inflows-countries (7.5 d); metrics, schedules, rules, log tails; read-only)

**Status:** success  
**Duration:** 14.7s  
**Finished:** 2026-12-23T11:20:51+00:00  

## Data

| capital-inflows-countries | equity-ftd | nasdaq-datalink-agent | portwatch | te-feed | trade-map |
|---|---|---|---|---|---|
| RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING |

## Log
## B. the owners' declared keys: ages

- `11:20:37` data/capital-inflows-countries.json: 179.6 h (7.5 d)
- `11:20:37` data/equity-ftd.json: 140.2 h (5.8 d)
- `11:20:37` data/portwatch.json: 72.0 h (3.0 d)
- `11:20:37` data/warm/portwatch/history/daily-rows.json.gz: 72.0 h (3.0 d)
- `11:20:37` data/te-feed.json: 56.8 h (2.4 d)
- `11:20:37` data/trade-map.json: 70.2 h (2.9 d)
- `11:20:37` data/nasdaq-datalink.json: 57.9 h (2.4 d)
## C. owners: 14-day metrics, configuration, schedule, newest log stream

- `11:20:37` ---- justhodl-portwatch
- `11:20:38` daily inv/err/thr (max duration s): 12-09 1/0/0 (32s), 12-10 1/0/0 (32s), 12-11 1/0/0 (33s), 12-12 1/0/0 (33s), 12-13 1/0/0 (32s), 12-14 1/0/0 (5s), 12-15 1/0/0 (6s), 12-16 1/0/0 (63s), 12-17 1/0/0 (42s), 12-18 1/0/0 (43s), 12-19 1/0/0 (32s), 12-20 1/0/0 (46s), 12-21 1/0/0 (6s), 12-22 1/0/0 (5s)
- `11:20:39` config: last modified 2026-09-27T12:02:28.000+0000 | runtime python3.12 | timeout 600s | memory 1024 MB | reserved concurrency None | state Active | layers [] | env var names []
- `11:20:39` eventbridge schedules (1): justhodl-portwatch-daily ENABLED cron(20 11 * * ? *)
- `11:20:40` eventbridge rules (0): none by these name prefixes
- `11:20:40` newest log stream: last event 2026-12-22T11:20+00:00 (24.0 h ago)
- `11:20:40`   | PortWatch preserved publication failed: CaptureError
- `11:20:40`   | REPORT RequestId: ***	Duration: 5407.17 ms	Billed Duration: 5887 ms	Memory Size: 1024 MB	Max Memory Used: 258 MB	Init Duration: 478.84 ms	
XRAY TraceId: ***	SegmentId: be49510984e3ee1e	Sampled: true
- `11:20:40` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-22) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:20:40` ---- justhodl-trade-map
- `11:20:41` daily inv/err/thr (max duration s): 12-09 1/0/0 (3s), 12-10 1/0/0 (3s), 12-11 1/0/0 (3s), 12-12 1/0/0 (3s), 12-13 1/0/0 (3s), 12-14 1/0/0 (3s), 12-15 1/0/0 (3s), 12-16 1/0/0 (3s), 12-17 1/0/0 (3s), 12-18 1/0/0 (3s), 12-19 1/0/0 (3s), 12-20 1/0/0 (3s), 12-21 1/0/0 (3s), 12-22 1/0/0 (3s)
- `11:20:42` config: last modified 2026-11-29T20:35:39.000+0000 | runtime python3.12 | timeout 120s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:20:42` eventbridge schedules (1): justhodl-trade-map-daily ENABLED cron(10 13 * * ? *)
- `11:20:42` eventbridge rules (0): none by these name prefixes
- `11:20:42` newest log stream: last event 2026-12-22T13:10+00:00 (22.2 h ago)
- `11:20:43`   | START RequestId: *** Version: $LATEST
- `11:20:43`   | UNCHANGED {"version": "1.0.0", "as_of": {"cargo": "2026-12-11", "calls_ports": "2026-12-11", "calls_chokepoints": "2026-12-13"}, "ports": 2071, "countries": 180, "chokepoints": 28, "placed": 28, "call_ports": 90, "notices": 40, "unplaced_po
- `11:20:43`   | END RequestId: ***
- `11:20:43`   | REPORT RequestId: ***	Duration: 2838.64 ms	Billed Duration: 3262 ms	Memory Size: 512 MB	Max Memory Used: 223 MB	Init Duration: 423.01 ms	
XRAY TraceId: ***	SegmentId: 859440cf842e519f	Sampled: true
- `11:20:43` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-22) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:20:43` ---- nasdaq-datalink-agent
- `11:20:43` daily inv/err/thr (max duration s): 12-09 4/0/0 (5s), 12-10 4/0/0 (7s), 12-12 6/0/0 (17s), 12-13 3/0/0 (4s), 12-14 1/0/0 (0s), 12-15 2/0/0 (4s), 12-16 5/0/0 (5s), 12-17 2/0/0 (5s), 12-18 2/0/0 (5s), 12-19 1/0/0 (5s), 12-20 2/0/0 (5s), 12-21 1/0/0 (3s)
- `11:20:44` config: last modified 2026-12-21T02:04:06.000+0000 | runtime python3.12 | timeout 120s | memory 512 MB | reserved concurrency 2 | state Active | layers [] | env var names ['NASDAQ_API_KEY']
- `11:20:44` eventbridge schedules (0): none by this name prefix
- `11:20:44` eventbridge rules (0): none by these name prefixes
- `11:20:44` newest log stream: last event 2026-12-21T01:27+00:00 (57.9 h ago)
- `11:20:44`   | REPORT RequestId: ***	Duration: 3480.92 ms	Billed Duration: 4059 ms	Memory Size: 512 MB	Max Memory Used: 123 MB	Init Duration: 578.04 ms	
XRAY TraceId: ***	SegmentId: 9851917d87ea9e8c	Sampled: true
- `11:20:44` verdict: RUNNING, NOT REWRITING (33 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:20:44` ---- justhodl-te-feed
- `11:20:46` daily inv/err/thr (max duration s): 12-09 1/0/0 (1s), 12-10 1/0/0 (1s), 12-11 1/0/0 (1s), 12-12 1/0/0 (1s), 12-13 1/0/0 (1s), 12-14 1/0/0 (1s), 12-15 1/0/0 (1s), 12-16 1/0/0 (1s), 12-17 1/0/0 (1s), 12-18 1/0/0 (1s), 12-19 1/0/0 (1s), 12-20 1/0/0 (1s), 12-21 1/0/0 (1s), 12-22 1/0/0 (1s), 12-23 1/0/0 (1s)
- `11:20:46` config: last modified 2026-12-22T02:19:39.000+0000 | runtime python3.12 | timeout 300s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names []
- `11:20:46` eventbridge schedules (0): none by this name prefix
- `11:20:47` eventbridge rules (0): none by these name prefixes
- `11:20:47` newest log stream: last event 2026-12-23T02:29+00:00 (8.8 h ago)
- `11:20:47`   | [te-feed] no country answered, file left as it stands: {"401": 25}
- `11:20:47`   | REPORT RequestId: ***	Duration: 632.76 ms	Billed Duration: 1169 ms	Memory Size: 512 MB	Max Memory Used: 103 MB	Init Duration: 535.79 ms	
XRAY TraceId: ***	SegmentId: e4fff515e3b835a9	Sampled: true
- `11:20:47` verdict: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-23) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:20:47` ---- justhodl-equity-ftd
- `11:20:48` daily inv/err/thr (max duration s): 12-10 1/0/0 (9s), 12-14 1/0/0 (9s), 12-17 1/0/0 (40s), 12-21 1/0/0 (9s)
- `11:20:48` config: last modified 2026-12-07T21:26:49.000+0000 | runtime python3.12 | timeout 600s | memory 512 MB | reserved concurrency None | state Active | layers [] | env var names ['FMP_KEY']
- `11:20:48` eventbridge schedules (0): none by this name prefix
- `11:20:48` eventbridge rules (0): none by these name prefixes
- `11:20:48` newest log stream: last event 2026-12-21T15:10+00:00 (44.2 h ago)
- `11:20:49`   | [ftd] 202612b: HTTP Error 404: Not Found
- `11:20:49`   | [ftd] 202612a: HTTP Error 404: Not Found
- `11:20:49`   | {"ok": true, "version": "1.1.0", "unchanged": true, "latest_tag": "202611b", "generated_at": "2026-12-21T15:10:24.041420+00:00"}
- `11:20:49`   | REPORT RequestId: ***	Duration: 9243.07 ms	Billed Duration: 9869 ms	Memory Size: 512 MB	Max Memory Used: 190 MB	Init Duration: 625.82 ms	
XRAY TraceId: ***	SegmentId: 2beb460455678c15	Sampled: true
- `11:20:49` verdict: RUNNING, NOT REWRITING (4 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:20:49` ---- justhodl-capital-inflows-countries
- `11:20:50` daily inv/err/thr (max duration s): 12-09 1/0/0 (0s), 12-10 1/0/0 (0s), 12-11 1/0/0 (0s), 12-12 1/0/0 (0s), 12-13 1/0/0 (0s), 12-14 1/0/0 (0s), 12-15 1/0/0 (5s), 12-16 1/0/0 (0s), 12-17 1/0/0 (0s), 12-18 1/0/0 (0s), 12-19 1/0/0 (0s), 12-20 1/0/0 (0s), 12-21 1/0/0 (0s), 12-22 1/0/0 (0s)
- `11:20:50` config: last modified 2026-11-29T20:35:24.000+0000 | runtime python3.12 | timeout 180s | memory 1024 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:20:50` eventbridge schedules (1): justhodl-capital-inflows-countries-daily ENABLED cron(41 23 * * ? *)
- `11:20:50` eventbridge rules (0): none by these name prefixes
- `11:20:50` newest log stream: last event 2026-12-22T23:41+00:00 (11.6 h ago)
- `11:20:51`   | UNCHANGED {"changed": false, "as_of": "2026-10-01", "countries": 81, "sha256": "766bb4922cc03a37", "seconds": 0.2}
- `11:20:51` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-22) - a by-design skip, an unchanged source, or a silent in-handler error
## D. summary

- `11:20:51` capital-inflows-countries: RUNNING, NOT REWRITING
- `11:20:51` equity-ftd: RUNNING, NOT REWRITING
- `11:20:51` nasdaq-datalink-agent: RUNNING, NOT REWRITING
- `11:20:51` portwatch: RUNNING, NOT REWRITING
- `11:20:51` te-feed: RUNNING, NOT REWRITING
- `11:20:51` trade-map: RUNNING, NOT REWRITING
- `11:20:51` ✅ owners behind the Dec 23 freshness findings read; nothing changed: portwatch RUNNING, NOT REWRITING; trade-map RUNNING, NOT REWRITING; nasdaq-datalink-agent RUNNING, NOT REWRITING; te-feed RUNNING, NOT REWRITING; equity-ftd RUNNING, NOT REWRITING; capital-inflows-countries RUNNING, NOT REWRITING
