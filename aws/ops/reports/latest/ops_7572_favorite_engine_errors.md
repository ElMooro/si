# ops 7572 - favourite engines: latest errors

**Status:** success  
**Duration:** 6.2s  
**Finished:** 2026-12-12T05:41:55+00:00  

## Log
## justhodl-estimate-revisions

- `05:41:49` hours (UTC day hour: runs/errors): 11 11: 3/3, 11 12: 3/3, 11 15: 1/0, 11 16: 1/0
- `05:41:50` 11 12:01:01 [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['ro
- `05:41:50` 11 12:01:58 [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['ro
- `05:41:50` 11 12:04:12 [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['ro
- `05:41:50` 11 13:30:56 [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['ro
- `05:41:50` 11 13:31:50 [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['ro
- `05:41:50` 11 13:33:52 [ERROR] ValueError: Original received calendar required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 440, in lambda_handler
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['ro
## justhodl-sector-rotation

- `05:41:50` hours (UTC day hour: runs/errors): 10 17: 2/1, 11 12: 2/1, 11 14: 1/1, 11 17: 2/1, 11 18: 1/0
- `05:41:51` 10 18:38:22 [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 31, in lambda_handler
    result=run(client,bucket,event.get('request_id',execution_id),execution_id)
  File "/var/task/sector_rese
## justhodl-sector-tilt

- `05:41:52` hours (UTC day hour: runs/errors): 10 17: 1/0, 11 17: 2/1, 11 18: 1/0
- `05:41:52` no error lines in 36 h
## justhodl-credit-before-equity

- `05:41:53` hours (UTC day hour: runs/errors): 10 21: 1/0, 11 21: 1/0
- `05:41:53` no error lines in 36 h
## justhodl-forensic-screen

- `05:41:54` hours (UTC day hour: runs/errors): 11 16: 1/0
- `05:41:54` no error lines in 36 h
## bls-labor-agent

- `05:41:55` hours (UTC day hour: runs/errors): 10 17: 1/0, 10 19: 1/0, 10 21: 1/0, 11 00: 1/0, 11 03: 1/0, 11 10: 2/0, 11 13: 1/0, 11 15: 1/0, 11 21: 1/0, 12 03: 1/0
- `05:41:55` no error lines in 36 h
- `05:41:55` ✅ read
