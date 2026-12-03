# ops 7219 - why the last failing engines fail (read-only)

**Status:** success  
**Duration:** 2.0s  
**Finished:** 2026-12-03T16:27:22+00:00  

## Log
## A. engines whose runs fail

- `16:27:22` justhodl-signal-genealogy | code deployed 2026-10-26T15:59 | limit 600 s, 2048 MB | last log 12-03 13:47 | last run (270.0, 561) (s, MB) | {'lines': 6, 'tracebacks': 6, 'timeouts': 0}
- `16:27:22`     failed/runs by day: 11-19:6/6 11-20:6/6 11-21:6/6 11-22:6/6 11-23:6/6 11-24:6/6 11-25:6/6 11-26:6/6 11-27:6/6 11-28:6/6 11-29:6/6 11-30:6/6 12-01:6/6 12-02:6/6 12-03:6/6
- `16:27:22`     stopped at: genealogy_public_archive.py:31 require <- genealogy_streamed_pipeline.py:41 write_fragments <- genealogy_streamed_pipeline.py:127 collect <- genealogy_native_runtime.py:105 run <- lambda_function.py:33 lambda_handler <- genealogy_public_archive.py:31 require <- genealogy_streamed_pipeline.py:41 write_fragments
- `16:27:22`     says: [ERROR] ValueError: <long token>
- `16:27:22`     says: [ERROR] ValueError: <long token>
- `16:27:22`     says: [ERROR] ValueError: <long token>
- `16:27:22`     says: [ERROR] ValueError: <long token>
- `16:27:22`     says: [ERROR] ValueError: <long token>
- `16:27:22`     says: [ERROR] ValueError: <long token>
- `16:27:22`     last lines: [ERROR] ValueError: <long token>
- `16:27:22`     last lines: Traceback (most recent call last):
- `16:27:22`     last lines: File "/var/task/lambda_function.py", line 33, in lambda_handler
- `16:27:22`     last lines: result=run(client,client,cutoff,Path(directory)/'run',guard)
- `16:27:22`     last lines: File "/var/task/genealogy_native_runtime.py", line 105, in run
- `16:27:22`     last lines: proof=pipeline.collect(bound,inventories,root/'calculated')
- `16:27:22`     last lines: File "/var/task/genealogy_streamed_pipeline.py", line 127, in collect
- `16:27:22`     last lines: inputs = write_fragments(directory/'inputs.json', object_fragments(
- `16:27:22`     last lines: File "/var/task/genealogy_streamed_pipeline.py", line 41, in write_fragments
- `16:27:22`     last lines: archive.require(size <= limit, '<long token>')
- `16:27:22`     last lines: File "/var/task/genealogy_public_archive.py", line 31, in require
- `16:27:22`     last lines: raise ValueError(code)
- `16:27:22` justhodl-outcome-checker | code deployed 2026-12-03T03:48 | limit 900 s, 1024 MB | last log 12-02 22:16 | last run (900.0, 400) (s, MB) | {'lines': 596, 'tracebacks': 0, 'timeouts': 0}
- `16:27:22`     failed/runs by day: 11-19:0/1 11-20:3/3 11-21:3/3 11-22:3/3 11-23:3/3 11-24:3/3 11-25:3/3 11-26:3/3 11-27:0/1 11-28:1/2 11-29:0/1 11-30:3/3 12-01:3/3 12-02:3/3
- `16:27:22`     stopped at: no traceback in the last runs
- `16:27:22`     last lines: [CHECKER v4] MOD day_30 pending (1/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-11-15
- `16:27:22`     last lines: [CHECKER v4] LLY day_14 pending (5/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-09-28
- `16:27:22`     last lines: [CHECKER v4] LLY day_7 pending (5/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-09-21
- `16:27:22`     last lines: [CHECKER v4] LLY day_30 pending (2/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-10-14
- `16:27:22`     last lines: [CHECKER v4] SPY day_30 pending (8/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-09-17
- `16:27:22`     last lines: [CHECKER v4] AER day_30 pending (11/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-09-14
- `16:27:22`     last lines: [CHECKER v4] AER day_90 pending (1/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-11-13
- `16:27:22`     last lines: [CHECKER v4] AER day_60 pending (2/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-10-14
- `16:27:22`     last lines: [CHECKER v4] VXX day_14 pending (1/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-11-29
- `16:27:22`     last lines: [CHECKER v4] VXX day_3 pending (1/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-11-18
- `16:27:22`     last lines: [CHECKER v4] VXX day_5 pending (1/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-11-20
- `16:27:22`     last lines: [CHECKER v4] TLK day_14 pending (1/12): no baseline adjustment provenance compatible with endpoint marks mark for 2026-10-16
- `16:27:22` justhodl-cryptoquant | code deployed 2026-10-25T15:42 | limit 900 s, 1024 MB | last log 12-02 21:17 | last run (180.9, 131) (s, MB) | {'lines': 12, 'tracebacks': 6, 'timeouts': 0}
- `16:27:22`     failed/runs by day: 11-19:0/1 11-20:0/1 11-21:0/1 11-22:0/1 11-23:0/1 11-24:0/1 11-25:3/3 11-26:3/3 11-27:3/3 11-28:3/3 11-29:3/3 11-30:3/3 12-01:3/3 12-02:3/3
- `16:27:22`     stopped at: lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler <- lambda_function.py:410 lambda_handler
- `16:27:22`     says: [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"payment":{"accepts":[{"schem'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquan
- `16:27:22`     says: [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"payment":{"error":"CREDIT_EX'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquan
- `16:27:22`     says: [ERROR] AssertionError: core live 0/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 402 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"payment":{"accepts":[{"schem'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 402 https://api.cryptoquan
- `16:27:22`     says: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 403 https://api.cryptoquan
- `16:27:22`     says: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 403 https://api.cryptoquan
- `16:27:22`     says: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'btc_exchange_inflow', 'err': 'HTTP 403 https://api.cryptoquan
- `16:27:22`     last lines: File "/var/task/lambda_function.py", line 410, in lambda_handler
- `16:27:22`     last lines: assert n_core_live >= 40, \
- `16:27:22`     last lines: [derived puell] HTTP Error 403: Forbidden
- `16:27:22`     last lines: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'b
- `16:27:22`     last lines: Traceback (most recent call last):
- `16:27:22`     last lines: File "/var/task/lambda_function.py", line 410, in lambda_handler
- `16:27:22`     last lines: assert n_core_live >= 40, \
- `16:27:22`     last lines: [derived puell] HTTP Error 403: Forbidden
- `16:27:22`     last lines: [ERROR] AssertionError: core live 7/54 [{'metric': 'btc_exchange_netflow', 'err': 'HTTP 403 https://api.cryptoquant.com/v1/btc/exchange-flows/netflow :: {"result":{},"status":{"code":'}, {'metric': 'b
- `16:27:22`     last lines: Traceback (most recent call last):
- `16:27:22`     last lines: File "/var/task/lambda_function.py", line 410, in lambda_handler
- `16:27:22`     last lines: assert n_core_live >= 40, \
- `16:27:22` justhodl-sec-10kq | code deployed 2026-09-27T16:16 | limit 300 s, 768 MB | last log 12-03 05:07 | last run (3.5, 144) (s, MB) | {'lines': 2, 'tracebacks': 0, 'timeouts': 0}
- `16:27:22`     failed/runs by day: 11-19:0/1 11-20:0/1 11-21:0/1 11-22:0/1 11-23:0/1 11-24:0/1 11-25:0/1 11-26:0/1 11-27:0/1 11-28:0/1 11-29:0/1 11-30:0/1 12-01:0/1 12-02:0/1 12-03:0/1
- `16:27:22`     stopped at: no traceback in the last runs
- `16:27:22`     last lines: SEC Atom publication refused: ValueError
- `16:27:22`     last lines: SEC Atom publication refused: ValueError
- `16:27:22` justhodl-estimate-revisions | code deployed 2026-11-21T18:14 | limit 120 s, 512 MB | last log 12-03 13:33 | last run (0.5, 130) (s, MB) | {'lines': 6, 'tracebacks': 6, 'timeouts': 0}
- `16:27:22`     failed/runs by day: 11-19:6/6 11-20:6/6 11-21:6/6 11-22:6/6 11-23:6/6 11-24:6/6 11-25:6/6 11-26:6/6 11-27:6/6 11-28:6/6 11-29:6/6 11-30:6/6 12-01:6/6 12-02:6/6 12-03:6/6
- `16:27:22`     stopped at: estimate_observations.py:158 calendar_original <- estimate_observations.py:177 calendar_projection <- lambda_function.py:440 lambda_handler <- estimate_observations.py:158 calendar_original <- estimate_observations.py:177 calendar_projection <- lambda_function.py:440 lambda_handler <- estimate_observations.py:158 calendar_original
- `16:27:22`     says: [ERROR] ValueError: Original received calendar required
- `16:27:22`     says: [ERROR] ValueError: Original received calendar required
- `16:27:22`     says: [ERROR] ValueError: Original received calendar required
- `16:27:22`     says: [ERROR] ValueError: Original received calendar required
- `16:27:22`     says: [ERROR] ValueError: Original received calendar required
- `16:27:22`     says: [ERROR] ValueError: Original received calendar required
- `16:27:22`     last lines: File "/var/task/estimate_observations.py", line 177, in calendar_projection
- `16:27:22`     last lines: p=calendar_original(a);rows=[];excluded=[];start,end=day(a['start_date']),day(a['end_date'])
- `16:27:22`     last lines: File "/var/task/estimate_observations.py", line 158, in calendar_original
- `16:27:22`     last lines: raise ValueError('Original received calendar required')
- `16:27:22`     last lines: [ERROR] ValueError: Original received calendar required
- `16:27:22`     last lines: Traceback (most recent call last):
- `16:27:22`     last lines: File "/var/task/lambda_function.py", line 440, in lambda_handler
- `16:27:22`     last lines: calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['rows']
- `16:27:22`     last lines: File "/var/task/estimate_observations.py", line 177, in calendar_projection
- `16:27:22`     last lines: p=calendar_original(a);rows=[];excluded=[];start,end=day(a['start_date']),day(a['end_date'])
- `16:27:22`     last lines: File "/var/task/estimate_observations.py", line 158, in calendar_original
- `16:27:22`     last lines: raise ValueError('Original received calendar required')
## B. engines that run without failing yet leave the main document unwritten

## C. the two engines with private figures: counts only

- `16:27:22` ✅ read complete
