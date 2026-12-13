# ops 7698 - why 13 engines' outputs crossed the 7-day line since Dec 7 (CloudWatch metrics, schedules, log tails; read-only)

**Status:** success  
**Duration:** 18.3s  
**Finished:** 2026-12-13T11:22:03+00:00  

## Data

| 13f-book | brain-sync | credit-before-equity | cryptoquant | damodaran | equity-ftd | etf-census | factor-decomposition | fi-census | fund-owners | fundamental-census | warroom-weights | world-data |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING AND FAILING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING | RUNNING, NOT REWRITING |

## Log
## justhodl-fund-owners

- `11:21:46` daily inv/err/thr (max duration s): 11-30 2/0/0 (150s), 12-01 1/0/0 (0s), 12-02 1/0/0 (0s), 12-03 1/0/0 (0s), 12-04 1/0/0 (0s), 12-05 1/0/0 (0s), 12-06 1/0/0 (0s), 12-07 1/0/0 (0s), 12-08 1/0/0 (0s), 12-09 1/0/0 (0s), 12-10 1/0/0 (0s), 12-11 1/0/0 (0s), 12-12 1/0/0 (0s)
- `11:21:46` config: last modified 2026-12-07T21:37:00.000+0000 | timeout 900s | memory 4096 MB | reserved concurrency None | state Active
- `11:21:46` eventbridge schedules (1): justhodl-fund-owners-daily ENABLED cron(52 23 * * ? *)
- `11:21:46` newest log stream: last event 2026-12-12T23:52+00:00 (11.5 h ago)
- `11:21:47`   (no DONE / UNCHANGED / ERROR line among the last 5 events)
- `11:21:47` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-12) - a by-design skip or an unchanged-source path
## justhodl-fundamental-census

- `11:21:47` daily inv/err/thr (max duration s): 12-01 4/0/0 (797s)
- `11:21:47` config: last modified 2026-11-03T05:52:13.000+0000 | timeout 900s | memory 1536 MB | reserved concurrency None | state Active
- `11:21:48` eventbridge schedules (0): none by this name prefix
- `11:21:48` newest log stream: last event 2026-12-01T06:41+00:00 (292.7 h ago)
- `11:21:48`   | [census] board piotroski skipped — coverage 0
- `11:21:48` verdict: RUNNING, NOT REWRITING (4 invocations, 0 errors; last ran 12-01) - a by-design skip or an unchanged-source path
## justhodl-warroom-weights

- `11:21:49` daily inv/err/thr (max duration s): 12-01 1/0/0 (157s)
- `11:21:49` config: last modified 2026-12-07T22:35:23.000+0000 | timeout 900s | memory 1024 MB | reserved concurrency None | state Active
- `11:21:49` eventbridge schedules (1): justhodl-warroom-weights-monthly ENABLED cron(10 7 1 * ? *)
- `11:21:49` newest log stream: last event 2026-12-01T07:13+00:00 (292.1 h ago)
- `11:21:50`   | [fmp-bankfirst] first hit: hits=1 stale=1 misses=0 unshaped=0 passthrough=10 bypassed=0 errors=0 bank_time=0.4s
- `11:21:50`   | [weights] wrote data/warroom-weights.json: 10 learned / 12 mechanisms
- `11:21:50`   | [record] warehouse did not answer for LRUNTTTTCHM156S: HTTPError
- `11:21:50`   | [record] warehouse did not answer for LRHUTTTTCHM156S: HTTPError
- `11:21:50`   | [record] {"ok": true, "tested": 164, "defined": 192, "verdicts": {"no edge shown": 130, "no record": 28, "wrong way": 6, "leads": 16, "short record": 5, "stuck": 7}, "months": 653, "missing": ["LRUNTT
- `11:21:50` verdict: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-01) - a by-design skip or an unchanged-source path
## justhodl-brain-sync

- `11:21:50` daily inv/err/thr (max duration s): 12-01 1/0/0 (13s)
- `11:21:50` config: last modified 2026-10-01T20:47:25.000+0000 | timeout 120s | memory 512 MB | reserved concurrency None | state Active
- `11:21:50` eventbridge schedules (0): none by this name prefix
- `11:21:50` newest log stream: last event 2026-12-01T09:00+00:00 (290.4 h ago)
- `11:21:51`   | [brain-sync] DONE 13.1s — 13075 notes (1 pinned), directive=none
- `11:21:51` verdict: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-01) - a by-design skip or an unchanged-source path
## justhodl-world-data

- `11:21:51` daily inv/err/thr (max duration s): 11-29 1/0/0 (414s), 11-30 1/0/0 (1s), 12-01 1/0/0 (30s), 12-02 1/0/0 (2s), 12-03 1/0/0 (1s), 12-04 1/0/0 (1s), 12-05 1/0/0 (1s), 12-06 1/0/0 (1s), 12-07 1/0/0 (1s), 12-08 1/0/0 (1s), 12-09 1/0/0 (1s), 12-10 1/0/0 (1s), 12-11 1/0/0 (1s), 12-12 1/0/0 (1s), 12-13 1/0/0 (1s)
- `11:21:52` config: last modified 2026-11-29T21:30:42.000+0000 | timeout 900s | memory 3008 MB | reserved concurrency None | state Active
- `11:21:52` eventbridge schedules (1): justhodl-world-data-daily ENABLED cron(40 4 * * ? *)
- `11:21:52` newest log stream: last event 2026-12-13T04:40+00:00 (6.7 h ago)
- `11:21:52`   | UNCHANGED {"version": "1.0.0", "bank_indicators": 29468, "waiting": 0, "converted": 0, "left": 0, "empty": 0, "errors": 0, "to_try_again": 0, "imf": {"read": false}, "indexed": 28041, "wb_indexed": 27
- `11:21:52` verdict: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-13) - a by-design skip or an unchanged-source path
## justhodl-etf-census

- `11:21:53` daily inv/err/thr (max duration s): 12-02 1/0/0 (120s)
- `11:21:53` config: last modified 2026-12-07T21:28:58.000+0000 | timeout 900s | memory 1024 MB | reserved concurrency None | state Active
- `11:21:53` eventbridge schedules (0): none by this name prefix
- `11:21:53` newest log stream: last event 2026-12-02T06:32+00:00 (268.8 h ago)
- `11:21:53`   | [fmp-bankfirst] hits=50 stale=78 misses=22 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=11.4s
- `11:21:53`   | [fmp-bankfirst] hits=50 stale=122 misses=28 unshaped=0 passthrough=0 bypassed=37 errors=0 bank_time=17.4s
- `11:21:53`   | [fmp-bankfirst] hits=66 stale=156 misses=28 unshaped=0 passthrough=0 bypassed=87 errors=0 bank_time=23.5s
- `11:21:53`   | [fmp-bankfirst] hits=116 stale=156 misses=28 unshaped=0 passthrough=0 bypassed=137 errors=0 bank_time=30.5s
- `11:21:53`   | [fmp-bankfirst] hits=164 stale=158 misses=28 unshaped=0 passthrough=0 bypassed=187 errors=0 bank_time=37.5s
- `11:21:53`   | [etf-census] DONE n=303 info=303 120.0s
- `11:21:53` verdict: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-02) - a by-design skip or an unchanged-source path
## justhodl-fi-census

- `11:21:54` daily inv/err/thr (max duration s): 12-02 1/0/0 (44s)
- `11:21:54` config: last modified 2026-12-07T21:33:09.000+0000 | timeout 900s | memory 768 MB | reserved concurrency None | state Active
- `11:21:54` eventbridge schedules (0): none by this name prefix
- `11:21:54` newest log stream: last event 2026-12-02T07:01+00:00 (268.3 h ago)
- `11:21:55`   | [fmp-bankfirst] first hit: hits=1 stale=0 misses=0 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=0.2s
- `11:21:55`   | [fmp-bankfirst] hits=14 stale=7 misses=29 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=3.3s
- `11:21:55`   | [fmp-bankfirst] hits=27 stale=17 misses=56 unshaped=0 passthrough=0 bypassed=11 errors=0 bank_time=6.8s
- `11:21:55`   | [fi-census] DONE n=45 43.8s
- `11:21:55` verdict: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-02) - a by-design skip or an unchanged-source path
## justhodl-credit-before-equity

- `11:21:56` daily inv/err/thr (max duration s): 11-29 1/0/0 (27s), 11-30 1/0/0 (23s), 12-01 1/0/0 (178s), 12-02 1/0/0 (178s), 12-03 1/0/0 (28s), 12-04 1/0/0 (27s), 12-05 1/0/0 (27s), 12-06 1/0/0 (27s), 12-07 1/0/0 (26s), 12-08 3/3/0 (0s), 12-09 1/0/0 (27s), 12-10 1/0/0 (28s), 12-11 1/0/0 (26s), 12-12 1/0/0 (26s)
- `11:21:56` config: last modified 2026-12-11T15:38:50.000+0000 | timeout 900s | memory 3008 MB | reserved concurrency None | state Active
- `11:21:56` eventbridge schedules (0): none by this name prefix
- `11:21:56` newest log stream: last event 2026-12-12T22:36+00:00 (12.8 h ago)
- `11:21:56`   | [cbe] 2026-12-10: 4197 companies (1108 listed), 41 leads, 406 CDS levels, 1081 forecasts, 3220047 bytes; ledger days written ['2026-12-10']; study not due
- `11:21:56` verdict: RUNNING, NOT REWRITING (16 invocations, 3 errors; last ran 12-12) - a by-design skip or an unchanged-source path
## justhodl-damodaran

- `11:21:57` daily inv/err/thr (max duration s): 11-29 1/0/0 (5s), 11-30 1/0/0 (6s), 12-01 1/0/0 (5s), 12-02 1/0/0 (5s), 12-03 1/0/0 (5s), 12-04 1/0/0 (5s), 12-05 1/0/0 (78s), 12-06 1/0/0 (4s), 12-07 1/0/0 (5s), 12-08 1/0/0 (5s), 12-09 1/0/0 (5s), 12-10 1/0/0 (5s), 12-11 1/0/0 (4s), 12-12 1/0/0 (77s)
- `11:21:57` config: last modified 2026-11-28T17:05:29.000+0000 | timeout 600s | memory 512 MB | reserved concurrency None | state Active
- `11:21:57` eventbridge schedules (1): justhodl-damodaran-daily ENABLED cron(17 23 * * ? *)
- `11:21:57` newest log stream: last event 2026-12-12T23:18+00:00 (12.1 h ago)
- `11:21:58`   | [damodaran] {"ok": true, "version": "1.2.0", "dry_run": false, "at": "2026-12-12T23:17:17+00:00", "seconds": 75.9, "listed": 252, "asked": 252, "sweep": "7 days since the last sweep", "swept": true, "
- `11:21:58` verdict: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-12) - a by-design skip or an unchanged-source path
## justhodl-equity-ftd

- `11:21:58` daily inv/err/thr (max duration s): 11-30 1/0/0 (54s), 12-03 1/0/0 (9s), 12-07 1/0/0 (8s), 12-10 1/0/0 (9s)
- `11:21:58` config: last modified 2026-12-07T21:26:49.000+0000 | timeout 600s | memory 512 MB | reserved concurrency None | state Active
- `11:21:58` eventbridge schedules (0): none by this name prefix
- `11:21:58` newest log stream: last event 2026-12-10T15:10+00:00 (68.2 h ago)
- `11:21:59`   | [ftd] 202612b: HTTP Error 404: Not Found
- `11:21:59`   | [ftd] 202612a: HTTP Error 404: Not Found
- `11:21:59`   | [ftd] 202611b: HTTP Error 404: Not Found
- `11:21:59`   | {"ok": true, "version": "1.1.0", "unchanged": true, "latest_tag": "202611a", "generated_at": "2026-12-10T15:10:23.932892+00:00"}
- `11:21:59` verdict: RUNNING, NOT REWRITING (4 invocations, 0 errors; last ran 12-10) - a by-design skip or an unchanged-source path
## justhodl-cryptoquant

- `11:21:59` daily inv/err/thr (max duration s): 11-29 3/3/0 (120s), 11-30 3/3/0 (125s), 12-01 3/3/0 (121s), 12-02 3/3/0 (182s)
- `11:21:59` config: last modified 2026-10-25T15:42:53.000+0000 | timeout 900s | memory 1024 MB | reserved concurrency None | state Active
- `11:21:59` eventbridge schedules (0): none by this name prefix
- `11:21:59` newest log stream: last event 2026-12-02T21:17+00:00 (254.1 h ago)
- `11:22:00`   | [derived puell] HTTP Error 403: Forbidden
- `11:22:00`   | [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.*** :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'H
- `11:22:00`   | [derived puell] HTTP Error 403: Forbidden
- `11:22:00`   | [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.*** :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'H
- `11:22:00`   | [derived puell] HTTP Error 403: Forbidden
- `11:22:00`   | [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.*** :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'H
- `11:22:00` ⚠ verdict: RUNNING AND FAILING (12 errors of 12 invocations)
## justhodl-13f-book

- `11:22:01` daily inv/err/thr (max duration s): 11-29 3/0/0 (22s), 11-30 3/0/0 (23s), 12-01 2/0/0 (25s), 12-02 3/0/0 (21s), 12-03 3/0/0 (27s), 12-04 3/0/0 (26s), 12-05 3/0/0 (26s), 12-06 3/0/0 (23s), 12-07 3/0/0 (21s), 12-08 3/0/0 (21s), 12-09 3/0/0 (21s), 12-10 3/0/0 (21s), 12-11 3/0/0 (21s), 12-12 3/0/0 (20s)
- `11:22:01` config: last modified 2026-12-07T20:53:23.000+0000 | timeout 300s | memory 2048 MB | reserved concurrency None | state Active
- `11:22:01` eventbridge schedules (1): justhodl-13f-book-daily ENABLED cron(37 16 * * ? *)
- `11:22:01` newest log stream: last event 2026-12-12T16:37+00:00 (18.7 h ago)
- `11:22:01`   | profiles: 96580 rows, 96579 symbols, 31117 cusips, bank as_of 2026-12-11T23:25:36.402169+00:00, 7.5s
- `11:22:01`   | etf classes learned: 0 fund-like tickers unknown to the table, looked up 0, banked 0, classed 0, unknown label 0, errors 0, 0.0s
- `11:22:01`   | 13f-book: 18 managers, cohort 15, concentrated 6, cohort equity $1551.1B, master 9111/9259 resolved (99.9% of value), 2438761 bytes, 20.0s, errors 0
- `11:22:01` verdict: RUNNING, NOT REWRITING (41 invocations, 0 errors; last ran 12-12) - a by-design skip or an unchanged-source path
## justhodl-factor-decomposition

- `11:22:02` daily inv/err/thr (max duration s): 11-29 1/0/0 (15s), 12-06 1/0/0 (16s), 12-13 1/0/0 (15s)
- `11:22:02` config: last modified 2026-12-07T21:31:50.000+0000 | timeout 600s | memory 1024 MB | reserved concurrency None | state Active
- `11:22:03` eventbridge schedules (1): justhodl-factor-decomposition-weekly ENABLED cron(0 6 ? * SUN *)
- `11:22:03` newest log stream: last event 2026-12-13T06:00+00:00 (5.3 h ago)
- `11:22:03`   | [fmp-bankfirst] first hit: hits=1 own=0 stale=0 misses=0 unshaped=0 passthrough=0 bypassed=0 errors=0 bank_time=0.1s
- `11:22:03` verdict: RUNNING, NOT REWRITING (3 invocations, 0 errors; last ran 12-13) - a by-design skip or an unchanged-source path
## summary

- `11:22:03` fund-owners: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-12) - a by-design skip or an unchanged-source path
- `11:22:03` fundamental-census: RUNNING, NOT REWRITING (4 invocations, 0 errors; last ran 12-01) - a by-design skip or an unchanged-source path
- `11:22:03` warroom-weights: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-01) - a by-design skip or an unchanged-source path
- `11:22:03` brain-sync: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-01) - a by-design skip or an unchanged-source path
- `11:22:03` world-data: RUNNING, NOT REWRITING (15 invocations, 0 errors; last ran 12-13) - a by-design skip or an unchanged-source path
- `11:22:03` etf-census: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-02) - a by-design skip or an unchanged-source path
- `11:22:03` fi-census: RUNNING, NOT REWRITING (1 invocations, 0 errors; last ran 12-02) - a by-design skip or an unchanged-source path
- `11:22:03` credit-before-equity: RUNNING, NOT REWRITING (16 invocations, 3 errors; last ran 12-12) - a by-design skip or an unchanged-source path
- `11:22:03` damodaran: RUNNING, NOT REWRITING (14 invocations, 0 errors; last ran 12-12) - a by-design skip or an unchanged-source path
- `11:22:03` equity-ftd: RUNNING, NOT REWRITING (4 invocations, 0 errors; last ran 12-10) - a by-design skip or an unchanged-source path
- `11:22:03` cryptoquant: RUNNING AND FAILING (12 errors of 12 invocations)
- `11:22:03` 13f-book: RUNNING, NOT REWRITING (41 invocations, 0 errors; last ran 12-12) - a by-design skip or an unchanged-source path
- `11:22:03` factor-decomposition: RUNNING, NOT REWRITING (3 invocations, 0 errors; last ran 12-13) - a by-design skip or an unchanged-source path
- `11:22:03` ⚠ 1 engine(s) need a build session or Khalid: justhodl-cryptoquant
- `11:22:03` ✅ read-only; nothing invoked, nothing changed
