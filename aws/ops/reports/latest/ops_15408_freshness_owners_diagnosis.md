# ops 15408 - owners behind the Dec 22 freshness findings: fundamental-census (7.2 d), institutions (60 h), ici-flows (retired yet written 64 h ago), nyfed-dealer-survey (163 h), cftc-futures-positioning-agent (throttled); metrics, schedules, rules, log tails; read-only)

**Status:** success  
**Duration:** 6.1s  
**Finished:** 2026-12-22T11:21:30+00:00  

## Data

| cftc-futures-positioning-agent | fundamental-census | ici-flows | institutions | nyfed-dealer-survey |
|---|---|---|---|---|
| RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | SWITCHED OFF | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING |

## Log
## B. the owners' declared keys: ages

- `11:21:24` data/fundamental-census.json: 172.7 h (7.2 d)
- `11:21:24` data/fundamental-census-matrix.json: 172.7 h (7.2 d)
- `11:21:24` data/fundamental-census-history.json: 172.7 h (7.2 d)
- `11:21:24` data/_state/fundamental-census-cursor.json: 172.8 h (7.2 d)
- `11:21:24` data/institutions.json: 59.9 h (2.5 d)
- `11:21:24` data/institutions/managers.json: 59.9 h (2.5 d)
- `11:21:24` data/institutions/stocks.json: 59.9 h (2.5 d)
- `11:21:24` data/warm/institutions/_state/state.json.gz: 59.9 h (2.5 d)
- `11:21:24` data/ici-flows.json: 64.1 h (2.7 d)
- `11:21:24` data/dealer-survey.json: 162.6 h (6.8 d)
- `11:21:24` data/cftc-all-cache.json: 13.4 h (0.6 d)
- `11:21:24` data/wl-engines.json: 60.7 h (2.5 d)
- `11:21:24` data/thesis-engine.json: 60.4 h (2.5 d)
- `11:21:24` data/forward-returns.json: 56.3 h (2.3 d)
- `11:21:24` data/symbol-dictionary.json: 54.3 h (2.3 d)
## C. owners: 14-day metrics, configuration, schedule, newest log stream

- `11:21:24` ---- justhodl-fundamental-census
- `11:21:25` daily inv/err/thr (max duration s): 12-15 4/0/0 (807s)
- `11:21:25` config: last modified 2026-11-03T05:52:13.000+0000 | runtime python3.12 | timeout 900s | memory 1536 MB | reserved concurrency None | state Active | layers [] | env var names []
- `11:21:25` eventbridge schedules (0): none by this name prefix
- `11:21:25` eventbridge rules (0): none by these name prefixes
- `11:21:25` newest log stream: last event 2026-12-15T06:40+00:00 (172.7 h ago)
- `11:21:25`   | REPORT RequestId: ***	Duration: 783865.10 ms	Billed Duration: 784395 ms	Memory Size: 1536 MB	Max Memory Used: 106 MB	Init Duration: 529.16 ms	
XRAY TraceId: ***	SegmentId: 579fd554fd859745	Sampled: true
- `11:21:25`   | REPORT RequestId: ***	Duration: 807402.69 ms	Billed Duration: 807403 ms	Memory Size: 1536 MB	Max Memory Used: 110 MB	
XRAY TraceId: ***	SegmentId: a42abee0810bf2b3	Sampled: true
- `11:21:25`   | [census] warm@400 status=200 err=None
- `11:21:25`   | [census] warm@408 status=200 err=None
- `11:21:25`   | REPORT RequestId: ***	Duration: 514945.60 ms	Billed Duration: 514946 ms	Memory Size: 1536 MB	Max Memory Used: 110 MB	
XRAY TraceId: ***	SegmentId: 400632f2d8f39e8f	Sampled: true
- `11:21:25`   | [census] board piotroski skipped — coverage 0
- `11:21:25`   | REPORT RequestId: ***	Duration: 319968.99 ms	Billed Duration: 319969 ms	Memory Size: 1536 MB	Max Memory Used: 169 MB	
XRAY TraceId: ***	SegmentId: 10ac97e6bf01dafd	Sampled: true
- `11:21:25` verdict: RUNNING, NOT REWRITING (4 invocations, 0 errors; last ran 12-15) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:21:25` ---- justhodl-institutions
- `11:21:26` daily inv/err/thr (max duration s): 12-08 1/0/0 (322s), 12-09 1/0/0 (312s), 12-10 1/0/0 (340s), 12-11 1/0/0 (331s), 12-12 1/0/0 (316s), 12-13 1/0/0 (1s), 12-14 1/0/0 (330s), 12-15 1/0/0 (332s), 12-16 1/0/0 (233s), 12-17 1/0/0 (237s), 12-18 1/0/0 (329s), 12-19 1/0/0 (311s), 12-20 1/0/0 (1s), 12-21 1/0/0 (1s)
- `11:21:26` config: last modified 2026-12-07T21:45:48.000+0000 | runtime python3.12 | timeout 900s | memory 6144 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:21:26` eventbridge schedules (1): justhodl-institutions-daily ENABLED cron(22 23 * * ? *)
- `11:21:26` eventbridge rules (0): none by these name prefixes
- `11:21:26` newest log stream: last event 2026-12-21T23:22+00:00 (12.0 h ago)
- `11:21:27`   | {"ok": true, "skipped": "inputs unchanged", "period": "2026-09-30", "quarters_read": 17}
- `11:21:27` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-21) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:21:27` ---- justhodl-ici-flows
- `11:21:27` daily inv/err/thr (max duration s): no datapoints in 14 days
- `11:21:27` config: last modified 2026-09-30T23:05:37.000+0000 | runtime python3.12 | timeout 120s | memory 256 MB | reserved concurrency None | state Active | layers [] | env var names []
- `11:21:27` eventbridge schedules (0): none by this name prefix
- `11:21:27` eventbridge rules (1): justhodl-ici-flows-weekly DISABLED cron(30 16 ? * WED,THU *)
- `11:21:27` newest log stream: last event 2026-10-15T22:28+00:00 (1620.9 h ago)
- `11:21:28`   (no DONE / UNCHANGED / ERROR line among the last 0 events)
- `11:21:28` verdict: SWITCHED OFF (0 invocations; config/retired-engines.json) - so data/ici-flows.json is written by another engine; expected
- `11:21:28` ---- justhodl-nyfed-dealer-survey
- `11:21:28` daily inv/err/thr (max duration s): 12-08 1/0/0 (2s), 12-15 1/0/0 (1s)
- `11:21:28` config: last modified 2026-09-09T03:26:01.000+0000 | runtime python3.12 | timeout 180s | memory 512 MB | reserved concurrency 1 | state Active | layers [['justhodl-core', '2']] | env var names ['FRED_API_KEY', 'S3_BUCKET']
- `11:21:28` eventbridge schedules (0): none by this name prefix
- `11:21:28` eventbridge rules (1): justhodl-nyfed-dealer-survey-weekly ENABLED rate(7 days)
- `11:21:28` newest log stream: last event 2026-12-15T16:44+00:00 (162.6 h ago)
- `11:21:29`   | REPORT RequestId: ***	Duration: 1095.14 ms	Billed Duration: 1353 ms	Memory Size: 512 MB	Max Memory Used: 94 MB	Init Duration: 257.38 ms	
XRAY TraceId: ***	SegmentId: 8042b5cd88b20b57	Sampled: true
- `11:21:29` verdict: RUNNING, NOT REWRITING (2 invocations, 0 errors; last ran 12-15) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:21:29` ---- cftc-futures-positioning-agent
- `11:21:30` daily inv/err/thr (max duration s): 12-08 9/0/2 (5s), 12-09 9/0/2 (5s), 12-10 7/0/1 (5s), 12-11 8/0/1 (5s), 12-12 7/0/1 (5s), 12-13 7/0/1 (5s), 12-14 5/0/0 (5s), 12-15 9/0/2 (5s), 12-16 12/0/2 (5s), 12-17 7/0/1 (5s), 12-18 7/0/1 (5s), 12-19 7/0/1 (5s), 12-20 9/0/2 (5s), 12-21 18/0/1 (5s), 12-22 13/0/13 (5s)
- `11:21:30` config: last modified 2026-12-22T10:00:39.000+0000 | runtime python3.12 | timeout 120s | memory 512 MB | reserved concurrency 2 | state Active | layers [] | env var names ['POLYGON_API_KEY']
- `11:21:30` eventbridge schedules (0): none by this name prefix
- `11:21:30` eventbridge rules (0): none by these name prefixes
- `11:21:30` newest log stream: last event 2026-12-22T09:50+00:00 (1.5 h ago)
- `11:21:30`   | REPORT RequestId: ***	Duration: 653.26 ms	Billed Duration: 1214 ms	Memory Size: 512 MB	Max Memory Used: 95 MB	Init Duration: 559.85 ms	
XRAY TraceId: ***	SegmentId: ee8582ac74fea784	Sampled: true
- `11:21:30`   | [OK] ES (S&P 500 E-Mini): 8 weeks via tff
- `11:21:30`   | REPORT RequestId: ***	Duration: 2644.76 ms	Billed Duration: 2645 ms	Memory Size: 512 MB	Max Memory Used: 108 MB	
XRAY TraceId: ***	SegmentId: 0d77a8dc2815c111	Sampled: true
- `11:21:30` verdict: RUNNING, NOT REWRITING (134 invocations, 0 errors; last ran 12-22) - a by-design skip, an unchanged source, or a silent in-handler error
## D. summary

- `11:21:30` cftc-futures-positioning-agent: RUNNING, NOT REWRITING
- `11:21:30` fundamental-census: RUNNING, NOT REWRITING
- `11:21:30` ici-flows: SWITCHED OFF
- `11:21:30` institutions: RUNNING, NOT REWRITING
- `11:21:30` nyfed-dealer-survey: RUNNING, NOT REWRITING
- `11:21:30` ✅ owners behind the Dec 22 freshness findings read; nothing changed: fundamental-census RUNNING, NOT REWRITING; institutions RUNNING, NOT REWRITING; ici-flows SWITCHED OFF; nyfed-dealer-survey RUNNING, NOT REWRITING; cftc-futures-positioning-agent RUNNING, NOT REWRITING
