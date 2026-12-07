# 7139 - the fleet lane's importers running by themselves, 2026-12-07T00:17+00:00 (read-only)

**Status:** success  
**Duration:** 106.8s  
**Finished:** 2026-12-07T00:19:26+00:00  

## Data

| failed_checks | failing_now | fresh | importers | new_failures | ran | ran_off | refused_kinds_off | still_massive_kinds | stood_in | warehouse_first |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1 | 120 | 120 | 0 | 11 | 0 | 0 | 10 | 4 | 2 |

## Log
## 1. the code they carry

- `00:18:33` ✅ 120 of 120 importers carry code changed after the push of 2026-12-06 22:59 UTC; not changed: []; no such function: []
## 2. their own runs since the deploy

- `00:19:25` 11 of 120 importers have run since the deploy
- `00:19:25`    justhodl-cycle-clock: 1 failure line(s) in 2 run(s) (it failed the day before the deploy too) - [ERROR] RuntimeError: Native cycle publication failed; inspect reviewed request evidence
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 29, in lambda_handler
    result
- `00:19:25` ✅ no failure names the shim or the stand-in: []
- `00:19:25` engines failing now that did not fail the day before: [] (read each: a failure of its own, or ours?)
- `00:19:25` engines that failed the day before the deploy: 1; failing since: 1
## 3. where the stand-in spoke

- `00:19:25`    justhodl-crypto-emergence: 1 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `00:19:25`    justhodl-industry-rotation: 8 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/6752.T/range/1/day/<day>/<day> - Massive asked
- `00:19:25`    justhodl-phase-detector: 2 line(s) - [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `00:19:25`    justhodl-signal-harvester: 1 line(s) - [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/<name>/prev - Massive asked
- `00:19:25` 4 engines carry stand-in lines since the deploy
## 3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive

- `00:19:26` answered from the warehouse first (2): crypto-emergence, phase-detector
- `00:19:26` answered from the warehouse after a refusal from Massive (0): 
- `00:19:26`    still Massive's: /v2/aggs/grouped/locale/us/market/stocks/<day>  <- phase-detector
- `00:19:26`    still Massive's: /v2/aggs/ticker/002371.SZ/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/006400.KS/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/2899.HK/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/300014.SZ/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/603799.SS/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/6752.T/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/6762.T/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26`    still Massive's: /v2/aggs/ticker/<name>/prev  <- signal-harvester
- `00:19:26`    still Massive's: /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- industry-rotation
- `00:19:26` 10 kinds of request were sent on to Massive by engines on the warehouse first
- `00:19:26` ran with Massive OFF (0): 
- `00:19:26` ran with Massive off and were refused nothing (0): 
## 4. the switch

- `00:19:26` the switch object says: b'{\n "massive": "first",\n "except": [\n  "justhodl-daily-report-v3"\n ],\n "set_at": "2026-12-04T01:00:46+00:00",\n "set_by": "ops_7205_warehouse_first_whole_fleet",\n "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what the warehouse does not hold; the engine named in except stays as it was (Massive first, the warehouse on a refusal)",\n "first_group_since": "2026-12-03T01:37:29+00:00",\n "to_go_back": {\n  "massive": "auto"\n }\n}'
- `00:19:26` ✅ read
