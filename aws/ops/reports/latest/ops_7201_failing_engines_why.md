# ops 7201 - why these engines fail or write nothing (read-only)

**Status:** success  
**Duration:** 5.7s  
**Finished:** 2026-12-03T13:29:20+00:00  

## Log
## A. engines whose runs fail

- `13:29:17` justhodl-share-flows | code deployed 2026-09-26T01:13 | limit 900 s, 4096 MB | last log 12-02 13:38 | last run (0.1, 123) (s, MB) | {'lines': 6, 'tracebacks': 6, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:3/3 11-20:3/3 11-21:3/3 11-22:3/3 11-23:3/3 11-24:3/3 11-25:3/3 11-26:3/3 11-27:3/3 11-28:3/3 11-29:3/3 11-30:3/3 12-01:3/3 12-02:3/3
- `13:29:17`     stopped at: capital_structure_producer.py:106 run <- lambda_function.py:86 lambda_handler <- capital_structure_producer.py:106 run <- lambda_function.py:86 lambda_handler <- capital_structure_producer.py:130 run <- lambda_function.py:86 lambda_handler <- capital_structure_producer.py:106 run
- `13:29:17`     says: [ERROR] ValueError: Underlying capital-structure or SEC acquisition is future-dated or older than 48 hours
- `13:29:17`     says: [ERROR] ValueError: Request already attempted; inspect its retained failure or ambiguous state
- `13:29:17`     says: [ERROR] ValueError: Request already attempted; inspect its retained failure or ambiguous state
- `13:29:17` justhodl-estimate-revisions | code deployed 2026-11-21T18:14 | limit 120 s, 512 MB | last log 12-03 12:04 | last run (0.5, 130) (s, MB) | {'lines': 6, 'tracebacks': 6, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:6/6 11-20:6/6 11-21:6/6 11-22:6/6 11-23:6/6 11-24:6/6 11-25:6/6 11-26:6/6 11-27:6/6 11-28:6/6 11-29:6/6 11-30:6/6 12-01:6/6 12-02:6/6 12-03:3/3
- `13:29:17`     stopped at: estimate_observations.py:158 calendar_original <- estimate_observations.py:177 calendar_projection <- lambda_function.py:440 lambda_handler <- estimate_observations.py:158 calendar_original <- estimate_observations.py:177 calendar_projection <- lambda_function.py:440 lambda_handler <- estimate_observations.py:158 calendar_original
- `13:29:17`     says: [ERROR] ValueError: Original received calendar required
- `13:29:17`     says: [ERROR] ValueError: Original received calendar required
- `13:29:17`     says: [ERROR] ValueError: Original received calendar required
- `13:29:17` justhodl-research-backtest | code deployed 2026-10-25T21:23 | limit 900 s, 2048 MB | last log 12-03 11:47 | last run (855.2, 244) (s, MB) | {'lines': 596, 'tracebacks': 2, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:3/3 11-20:3/3 11-21:3/3 11-22:3/3 11-23:3/3 11-24:3/3 11-25:3/3 11-26:3/3 11-27:3/3 11-28:3/3 11-29:3/3 11-30:3/3 12-01:3/3 12-02:3/3 12-03:3/3
- `13:29:17`     stopped at: lambda_function.py:55 require_time <- lambda_function.py:118 read_s3_json <- /var/lang/lib/python3.12/concurrent/futures/thread.py:59 run <- /var/lang/lib/python3.12/concurrent/futures/_base.py:401 __get_result <- /var/lang/lib/python3.12/concurrent/futures/_base.py:449 result <- /var/lang/lib/python3.12/concurrent/futures/_base.py:317 _result_or_cancel <- /var/lang/lib/python3.12/concurrent/futures/_base.py:619 result_iterator
- `13:29:17`     says: [ERROR] RuntimeError: <long token>
- `13:29:17`     says: [ERROR] RuntimeError: <long token>
- `13:29:17` justhodl-dark-pool | code deployed 2026-09-25T03:22 | limit 300 s, 1024 MB | last log 12-02 23:34 | last run (0.1, 179) (s, MB) | {'lines': 6, 'tracebacks': 6, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:6/6 11-20:6/6 11-21:3/3 11-22:3/3 11-23:6/6 11-24:6/6 11-25:6/6 11-26:6/6 11-27:6/6 11-28:3/3 11-29:3/3 11-30:6/6 12-01:6/6 12-02:6/6
- `13:29:17`     stopped at: offexchange_producer.py:155 run <- lambda_function.py:46 lambda_handler <- offexchange_producer.py:155 run <- lambda_function.py:46 lambda_handler <- offexchange_producer.py:183 run <- lambda_function.py:46 lambda_handler <- offexchange_producer.py:155 run
- `13:29:17`     says: [ERROR] ValueError: One or more planned sources failed; current head retained
- `13:29:17`     says: [ERROR] ValueError: Request already attempted; inspect retained status instead of recollecting
- `13:29:17`     says: [ERROR] ValueError: Request already attempted; inspect retained status instead of recollecting
- `13:29:17` justhodl-causality-scanner | code deployed 2026-09-09T03:24 | limit 600 s, 2048 MB | last log 12-02 14:41 | last run (600.0, 1943) (s, MB) | {'lines': 12, 'tracebacks': 0, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:3/3 11-20:3/3 11-21:3/3 11-22:3/3 11-23:3/3 11-24:3/3 11-25:3/3 11-26:3/3 11-27:3/3 11-28:3/3 11-29:3/3 11-30:3/3 12-01:3/3 12-02:3/3
- `13:29:17`     stopped at: no traceback in the last runs
- `13:29:17`     last lines: [INFO]	2026-12-02T14:19:27.759Z	<long token>	causality-scanner starting
- `13:29:17`     last lines: [INFO]	2026-12-02T14:31:40.850Z		Found credentials in environment variables.
- `13:29:17`     last lines: [INFO]	2026-12-02T14:31:40.957Z	<long token>	causality-scanner starting
- `13:29:17` justhodl-cryptoquant | code deployed 2026-10-25T15:42 | limit 900 s, 1024 MB | last log 12-02 21:17 | last run (180.9, 131) (s, MB) | {'lines': 12, 'tracebacks': 6, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:0/1 11-20:0/1 11-21:0/1 11-22:0/1 11-23:0/1 11-24:0/1 11-25:3/3 11-26:3/3 11-27:3/3 11-28:3/3 11-29:3/3 11-30:3/3 12-01:3/3 12-02:3/3
- `13:29:17`     stopped at: lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler
- `13:29:17`     says: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 403 https://api.cryptoquan
- `13:29:17`     says: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 403 https://api.cryptoquan
- `13:29:17`     says: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 403 https://api.cryptoquan
- `13:29:17` justhodl-families-feed | code deployed 2026-07-31T19:41 | limit 120 s, 256 MB | last log 12-03 11:16 | last run (46.8, 104) (s, MB) | {'lines': 1, 'tracebacks': 0, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:0/1 11-20:0/1 11-21:0/1 11-22:2/3 11-23:0/1 11-24:0/1 11-25:0/1 11-26:0/1 11-27:0/1 11-28:0/1 11-29:0/1 11-30:3/3 12-01:3/3 12-02:3/3 12-03:0/1
- `13:29:17`     stopped at: no traceback in the last runs
- `13:29:17`     last lines: [families-feed] {'INTR': 46, 'FER': 183, 'GDPYY': 262, 'IRYY': 241, 'UR': 235, 'LG': 146, 'CBBS': 146, 'M0': 146, 'BM': 146, 'GDG': 120, 'BOT': 201, 'DIR': 152, 'LIR': 148, 'TOT': 0, 'CA': 201, 'IPYY'
- `13:29:17` justhodl-port-cargo | code deployed 2026-09-27T07:10 | limit 780 s, 1536 MB | last log 12-03 12:42 | last run (134.7, 343) (s, MB) | {'lines': 4, 'tracebacks': 3, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:3/3 11-20:3/3 11-21:0/1 11-22:0/1 11-23:3/3 11-24:3/3 11-25:3/3 11-26:2/3 11-27:3/3 11-28:0/1 11-29:0/1 11-30:3/3 12-01:3/3 12-02:3/3 12-03:0/1
- `13:29:17`     stopped at: cargo_store.py:149 ready <- cargo_store.py:160 put_object <- lambda_function.py:526 _native_calculation <- cargo_store.py:222 calculate <- cargo_store.py:256 run <- lambda_function.py:536 lambda_handler <- cargo_store.py:149 ready
- `13:29:17`     says: [ERROR] CaptureError: Whole provider acquisition failed
- `13:29:17`     says: [ERROR] CaptureError: Whole provider acquisition failed
- `13:29:17`     says: [ERROR] CaptureError: Whole provider acquisition failed
- `13:29:17` justhodl-signal-fabric | code deployed 2026-10-02T11:26 | limit 300 s, 512 MB | last log 12-03 00:14 | last run (17.1, 394) (s, MB) | {'lines': 6, 'tracebacks': 6, 'timeouts': 0}
- `13:29:17`     failed/runs by day: 11-19:0/1 11-20:0/1 11-21:0/1 11-22:0/1 11-23:0/1 11-24:0/1 11-25:0/1 11-26:0/1 11-27:0/1 11-28:0/1 11-29:0/1 11-30:0/1 12-01:0/1 12-02:3/3 12-03:3/3
- `13:29:17`     stopped at: lambda_function.py:376 lambda_handler <- lambda_function.py:376 lambda_handler <- lambda_function.py:376 lambda_handler <- lambda_function.py:376 lambda_handler <- lambda_function.py:376 lambda_handler <- lambda_function.py:376 lambda_handler
- `13:29:17`     says: [ERROR] ValueError: Complete Fabric output exceeds bound; no partial population published
- `13:29:17`     says: [ERROR] ValueError: Complete Fabric output exceeds bound; no partial population published
- `13:29:17`     says: [ERROR] ValueError: Complete Fabric output exceeds bound; no partial population published
## B. engines that run without failing yet leave the main document unwritten

- `13:29:19` justhodl-crypto-funding | code deployed 2026-09-09T05:10 | last log 12-03 04:57 | last run (0.8, 107) (s, MB) | {'lines': 22, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/2 11-30:0/2 12-01:0/2 12-02:0/2 12-03:0/1
- `13:29:19`     last lines: AVAX err: name 'math' is not defined
- `13:29:19`     last lines: BNB err: name 'math' is not defined
- `13:29:19`     last lines: DOGE err: name 'math' is not defined
- `13:29:19`     last lines: XRP err: name 'math' is not defined
- `13:29:19`     last lines: fetched 0/10 coins
- `13:29:19` justhodl-catalyst-clusters | code deployed 2026-09-28T04:22 | last log 12-02 14:15 | last run (0.8, 105) (s, MB) | {'lines': 4, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-28:0/1 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1
- `13:29:19`     last lines: [clusters] start 2026-12-01T14:15:10.794782+00:00
- `13:29:19`     last lines: [clusters] ERROR: No aggressive basket positions
- `13:29:19`     last lines: [clusters] start 2026-12-02T14:15:10.967423+00:00
- `13:29:19`     last lines: [clusters] ERROR: No aggressive basket positions
- `13:29:19` justhodl-ai-brief-router | code deployed 2026-10-01T20:43 | last log 12-03 12:00 | last run (2.9, 97) (s, MB) | {'lines': 6, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/6 11-30:0/6 12-01:0/6 12-02:0/6 12-03:0/3
- `13:29:19`     last lines: [ai-brief-router] frontrun-skill-aggregator: OK 1.06s
- `13:29:19`     last lines: [ai-brief-router] done: 1/1 OK in 1.28s
- `13:29:19`     last lines: [ai-brief-router] running 1 contexts in parallel: ['system-uptime-monitor']
- `13:29:19`     last lines: [ai-brief-router] system-uptime-monitor: OK 2.67s
- `13:29:19`     last lines: [ai-brief-router] done: 1/1 OK in 2.88s
- `13:29:19` justhodl-nyfed-dealer-survey | code deployed 2026-09-09T03:26 | last log 12-01 16:44 | last run (1.4, 94) (s, MB) | {'lines': 0, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-24:0/1 12-01:0/1
- `13:29:19` justhodl-sovereign-fiscal | code deployed 2026-09-09T01:57 | last log 12-03 07:11 | last run (19.5, 99) (s, MB) | {'lines': 0, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1 12-03:0/1
- `13:29:19` justhodl-retail-sentiment | code deployed 2026-11-21T18:50 | last log 12-02 19:11 | last run (26.6, 134) (s, MB) | {'lines': 0, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-28:0/1 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1
- `13:29:19` justhodl-sec-10kq | code deployed 2026-09-27T16:16 | last log 12-03 05:07 | last run (3.5, 144) (s, MB) | {'lines': 2, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1 12-03:0/1
- `13:29:19`     last lines: SEC Atom publication refused: ValueError
- `13:29:19`     last lines: SEC Atom publication refused: ValueError
- `13:29:19` justhodl-china-liquidity | code deployed 2026-09-30T22:51 | last log 12-02 14:31 | last run (83.6, 124) (s, MB) | {'lines': 4, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-28:0/1 11-29:0/1 11-30:0/2 12-01:0/2 12-02:0/2
- `13:29:19`     last lines: [china-research] retained publication refused: EvidenceError
- `13:29:19`     last lines: [china-research] failure context: {"contract": "china-publication-failure.v1", "exception_class": "EvidenceError", "last_attempt_sha256": "<long token>", "reason": "Undeclared provider request", "reta
- `13:29:19`     last lines: [china-research] retained publication refused: EvidenceError
- `13:29:19`     last lines: [china-research] failure context: {"contract": "china-publication-failure.v1", "exception_class": "EvidenceError", "last_attempt_sha256": "<long token>", "reason": "Undeclared provider request", "reta
- `13:29:19` justhodl-sec-filing-diff | code deployed 2026-10-01T21:08 | last log 12-03 12:01 | last run (16.2, 130) (s, MB) | {'lines': 4, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1 12-03:0/1
- `13:29:19`     last lines: [sec-filing-diff] start v1.0.0
- `13:29:19`     last lines: [sec-filing-diff] state=STATIC ok=0/20 alerts=0
- `13:29:19`     last lines: [sec-filing-diff] start v1.0.0
- `13:29:19`     last lines: [sec-filing-diff] state=STATIC ok=0/20 alerts=0
- `13:29:19` justhodl-backfill-orchestrator | code deployed 2026-09-18T21:28 | last log 12-03 06:44 | last run (2.2, 127) (s, MB) | {'lines': 0, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1 12-03:0/1
## C. the two engines with private figures: counts only

- `13:29:20` justhodl-position-sizer | code deployed 2026-09-29T22:45 | last log 12-03 06:09 | last run (0.5, 92) (s, MB) | {'lines': 0, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1 12-03:0/1
- `13:29:20` justhodl-ticket-ai-rationale | code deployed 2026-10-01T21:11 | last log 12-02 15:05 | last run (0.1, 98) (s, MB) | {'lines': 4, 'tracebacks': 0, 'timeouts': 0} | failed/runs last days: 11-28:0/1 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1
- `13:29:20` ✅ read complete
