# ops 13205 - why 11 outputs crossed the 7-day line since the Dec 19 health run (owners' metrics, schedules, log tails, the interpreter's own summary; read-only)

**Status:** success  
**Duration:** 9.6s  
**Finished:** 2026-12-20T11:27:04+00:00  

## Data

| data-library | early-warning | episode_reference_age_h | episode_reference_indicators | interp_err_kinds | interp_n_err | interp_n_ok | market-interpreter | sec-midas-agg |
|---|---|---|---|---|---|---|---|---|
| RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | 1.4 | 16 | {"claude returned no parseable JSON": 7} | 7 | 0 | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING |

## Log
## A. the interpreter's documents and its summary record

- `11:26:55` data/interpretations/_summary.json: 18.4 h (0.8 d)
- `11:26:55` data/interpretations/yield-curve.json: 186.4 h (7.8 d)
- `11:26:55` data/interpretations/vix-curve.json: 186.4 h (7.8 d)
- `11:26:55` data/interpretations/credit-spreads.json: 186.4 h (7.8 d)
- `11:26:55` data/interpretations/dollar.json: 186.4 h (7.8 d)
- `11:26:55` data/interpretations/eurodollar.json: 186.4 h (7.8 d)
- `11:26:55` data/interpretations/systemic-stress.json: 186.4 h (7.8 d)
- `11:26:55` data/interpretations/real-rates.json: 186.4 h (7.8 d)
- `11:26:55` data/episode-reference.json: 1.4 h (0.1 d)
- `11:26:55` summary generated_at 2026-12-19T17:00:41.644198+00:00 | n_ok 0 | n_err 7 | duration_s 1.1
- `11:26:55`   yield-curve: err claude returned no parseable JSON
- `11:26:55`   vix-curve: err claude returned no parseable JSON
- `11:26:55`   credit-spreads: err claude returned no parseable JSON
- `11:26:55`   dollar: err claude returned no parseable JSON
- `11:26:55`   eurodollar: err claude returned no parseable JSON
- `11:26:55`   systemic-stress: err claude returned no parseable JSON
- `11:26:55`   real-rates: err claude returned no parseable JSON
- `11:26:55` ⚠ market-interpreter: 7 of 7 contexts err at the last run (2026-12-19T17:00:41.644198+00:00): {"claude returned no parseable JSON": 7}
- `11:26:56` episode-reference: generated_at 2026-12-20T10:01:33.083321+00:00 | 16 indicators | sample ids ['BAMLC0A0CM', 'BAMLH0A0HYM2', 'BAMLH0A0HYM2EY', 'DEXUSEU', 'DFF', 'DFII10', 'DGS10', 'DGS2', 'DTB3', 'DTWEXBGS', 'NFCI', 'STLFSI4']
## B. the other newly-dead documents

- `11:26:56` data/sec-midas-agg.json: 174.4 h (7.3 d)
- `11:26:56` data/sec-midas-agg/series.json.gz: 174.4 h (7.3 d)
- `11:26:56` data/warm/sec-midas-agg/_state.json: 1.8 h (0.1 d)
- `11:26:56` data/library/_reviewed.json.gz: 174.2 h (7.3 d)
- `11:26:56` data/warm/early-warning/oil-flows.json.gz: 174.9 h (7.3 d)
- `11:26:56` data/warm/early-warning/private-raises.json.gz: 198.9 h (8.3 d)
## C. owners: 14-day metrics, configuration, schedule, newest log stream

- `11:26:56` ---- justhodl-market-interpreter
- `11:26:57` daily inv/err/thr (max duration s): 12-06 1/0/0 (73s), 12-07 1/0/0 (72s), 12-08 1/0/0 (73s), 12-09 1/0/0 (68s), 12-10 1/0/0 (72s), 12-11 1/0/0 (69s), 12-12 1/0/0 (70s), 12-13 1/0/0 (1s), 12-14 1/0/0 (1s), 12-15 1/0/0 (1s), 12-16 1/0/0 (1s), 12-17 1/0/0 (1s), 12-18 1/0/0 (1s), 12-19 1/0/0 (1s)
- `11:26:58` config: last modified 2026-09-21T23:03:22.000+0000 | runtime python3.12 | timeout 180s | memory 1024 MB | reserved concurrency None | state Active | layers [['justhodl-core', '2']] | env var names ['ANTHROPIC_API_KEY', 'FRED_API_KEY', 'S3_BUCKET']
- `11:26:58` eventbridge schedules (0): none by this name prefix
- `11:26:58` newest log stream: last event 2026-12-19T17:00+00:00 (18.4 h ago)
- `11:26:59`   | [jhcore.claude] err: HTTP Error 401: Unauthorized
- `11:26:59`   | [interpreter] credit-spreads: ERR claude returned no parseable JSON
- `11:26:59`   | [jhcore.claude] err: HTTP Error 401: Unauthorized
- `11:26:59`   | [interpreter] dollar: ERR claude returned no parseable JSON
- `11:26:59`   | [jhcore.claude] err: HTTP Error 401: Unauthorized
- `11:26:59`   | [interpreter] eurodollar: ERR claude returned no parseable JSON
- `11:26:59`   | [jhcore.claude] err: HTTP Error 401: Unauthorized
- `11:26:59`   | [interpreter] systemic-stress: ERR claude returned no parseable JSON
- `11:26:59`   | [jhcore.claude] err: HTTP Error 401: Unauthorized
- `11:26:59`   | [interpreter] real-rates: ERR claude returned no parseable JSON
- `11:26:59` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-19) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:26:59` ---- justhodl-sec-midas-agg
- `11:26:59` daily inv/err/thr (max duration s): 12-13 8/0/0 (689s), 12-14 1/0/0 (0s), 12-15 1/0/0 (0s), 12-16 1/0/0 (0s), 12-17 1/0/0 (0s), 12-18 1/0/0 (0s), 12-19 1/0/0 (0s), 12-20 1/0/0 (0s)
- `11:27:00` config: last modified 2026-12-13T04:52:37.000+0000 | runtime python3.12 | timeout 900s | memory 3008 MB | reserved concurrency None | state Active | layers [] | env var names ['MIDAS_AGG_BUDGET_S', 'S3_BUCKET']
- `11:27:00` eventbridge schedules (1): justhodl-sec-midas-agg-daily ENABLED cron(40 9 * * ? *)
- `11:27:00` newest log stream: last event 2026-12-20T09:40+00:00 (1.8 h ago)
- `11:27:00`   (no DONE / UNCHANGED / ERROR line among the last 4 events)
- `11:27:00` verdict: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-20) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:27:00` ---- justhodl-data-library
- `11:27:01` daily inv/err/thr (max duration s): 12-12 3/0/0 (53s), 12-13 13/0/0 (166s), 12-14 1/0/0 (46s), 12-15 1/0/0 (49s), 12-16 1/0/0 (55s), 12-17 1/0/0 (53s), 12-18 1/0/0 (53s), 12-19 1/0/0 (53s), 12-20 1/0/0 (55s)
- `11:27:01` config: last modified 2026-12-13T01:05:12.000+0000 | runtime python3.12 | timeout 900s | memory 3008 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:27:02` eventbridge schedules (1): justhodl-data-library-daily ENABLED cron(30 6 * * ? *)
- `11:27:02` newest log stream: last event 2026-12-20T06:31+00:00 (4.9 h ago)
- `11:27:02`   | {"engine": "justhodl-data-library", "version": "1.2.1", "generated_at": "2026-12-20T06:30:36+00:00", "providers": 115, "totals": {"providers": 115, "series": 2412237, "datasets": 48318, "symbols": 18072, "series_in_datasets": 576244600, "wi
- `11:27:02`   | REPORT RequestId: ***	Duration: 55267.30 ms	Billed Duration: 55421 ms	Memory Size: 3008 MB	Max Memory Used: 2549 MB	Init Duration: 153.67 ms	
XRAY TraceId: ***	SegmentId: 83712c82c9511948	Sampled: true
- `11:27:02` verdict: RUNNING, NOT REWRITING (23 invocations, 0 errors; last ran 12-20) - a by-design skip, an unchanged source, or a silent in-handler error
- `11:27:02` ---- justhodl-early-warning
- `11:27:03` daily inv/err/thr (max duration s): 12-10 3/0/0 (141s), 12-11 1/0/0 (104s), 12-12 1/0/0 (71s), 12-13 1/0/0 (74s), 12-14 2/0/0 (100s), 12-15 1/0/0 (68s), 12-16 1/0/0 (85s), 12-17 1/0/0 (62s), 12-18 1/0/0 (37s), 12-19 1/0/0 (79s), 12-20 1/0/0 (88s)
- `11:27:03` config: last modified 2026-12-14T00:25:13.000+0000 | runtime python3.12 | timeout 900s | memory 1024 MB | reserved concurrency None | state Active | layers [] | env var names ['S3_BUCKET']
- `11:27:04` eventbridge schedules (1): justhodl-early-warning-daily ENABLED cron(30 4 * * ? *)
- `11:27:04` newest log stream: last event 2026-12-20T04:32+00:00 (6.9 h ago)
- `11:27:04`   | [early-warning] disasters not read: status 400 from www.gdacs.org
- `11:27:04`   | [early-warning] {"waiting": [], "ok": true, "engine": "justhodl-early-warning", "version": "1.2.0", "dry_run": false, "at": "2026-12-20T04:30:46Z", "sections_ok": 12, "sections": 13, "flags": {"alert": 0, "warn": 3, "boom": 5}, "problems": 
- `11:27:04`   | REPORT RequestId: ***	Duration: 87572.35 ms	Billed Duration: 87777 ms	Memory Size: 1024 MB	Max Memory Used: 149 MB	Init Duration: 204.06 ms	
XRAY TraceId: ***	SegmentId: 0cca1885c91cf51d	Sampled: true
- `11:27:04` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-20) - a by-design skip, an unchanged source, or a silent in-handler error
## D. summary

- `11:27:04` data-library: RUNNING, NOT REWRITING
- `11:27:04` early-warning: RUNNING, NOT REWRITING
- `11:27:04` episode_reference_age_h: 1.4
- `11:27:04` episode_reference_indicators: 16
- `11:27:04` interp_err_kinds: {"claude returned no parseable JSON": 7}
- `11:27:04` interp_n_err: 7
- `11:27:04` interp_n_ok: 0
- `11:27:04` market-interpreter: RUNNING, NOT REWRITING
- `11:27:04` sec-midas-agg: RUNNING, NOT REWRITING
- `11:27:04` ✅ owners of the 11 newly-dead outputs read; nothing changed: market-interpreter RUNNING, NOT REWRITING; sec-midas-agg RUNNING, NOT REWRITING; data-library RUNNING, NOT REWRITING; early-warning RUNNING, NOT REWRITING
