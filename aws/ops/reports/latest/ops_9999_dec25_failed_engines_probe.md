# ops 9999 - why six engines failed or dead-lettered on Dec 24-25

**Status:** success  
**Duration:** 8.4s  
**Finished:** 2026-12-25T09:47:53+00:00  

## Data

| arch | bytes | error_lines | fn | handler | key | layers | memory | modified | runs | runtime | state | timeout | written |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| x86_64 |  |  | justhodl-trade-nowcast | lambda_function.lambda_handler |  | 0 | 512 | 2026-12-25T04:31:58.000+0000 |  | python3.12 | Active | 180 |  |
|  | 3763889 |  | justhodl-trade-nowcast |  | data/trade-nowcast.json |  |  |  |  |  |  |  | 2026-12-23T14:04:22+00:00 |
|  |  | 3 | justhodl-trade-nowcast |  |  |  |  |  | 3 |  |  |  |  |
| x86_64 |  |  | justhodl-bis-xru | lambda_function.lambda_handler |  | 0 | 512 | 2026-11-29T18:02:53.000+0000 |  | python3.12 | Active | 120 |  |
|  |  | 1 | justhodl-bis-xru |  |  |  |  |  | 1 |  |  |  |  |
| arm64 |  |  | justhodl-port-cargo | lambda_function.lambda_handler |  | 0 | 1536 | 2026-12-24T15:09:58.000+0000 |  | python3.12 | Active | 780 |  |
|  | 15116999 |  | justhodl-port-cargo |  | data/port-cargo.json |  |  |  |  |  |  |  | 2026-12-23T12:57:56+00:00 |
|  |  | 3 | justhodl-port-cargo |  |  |  |  |  | 3 |  |  |  |  |
| x86_64 |  |  | justhodl-boom-stage | lambda_function.lambda_handler |  | 0 | 512 | 2026-12-25T02:06:15.000+0000 |  | python3.12 | Active | 300 |  |
|  | 55515 |  | justhodl-boom-stage |  | data/boom-stage.json |  |  |  |  |  |  |  | 2026-12-24T03:05:08+00:00 |
|  |  | 4 | justhodl-boom-stage |  |  |  |  |  | 5 |  |  |  |  |
| arm64 |  |  | justhodl-fifx-vol-migration | lambda_function.lambda_handler |  | 0 | 2048 | 2026-12-24T15:09:34.000+0000 |  | python3.12 | Active | 900 |  |
|  |  | 3 | justhodl-fifx-vol-migration |  |  |  |  |  | 4 |  |  |  |  |
| arm64 |  |  | justhodl-ka-metrics | door_guard.lambda_function |  | 1 | 512 | 2026-12-25T03:42:06.000+0000 |  | python3.12 | Active | 300 |  |
|  | 12758 |  | justhodl-ka-metrics |  | data/ka-metrics.json |  |  |  |  |  |  |  | 2026-12-23T23:21:49+00:00 |
|  | 384 |  | justhodl-ka-metrics |  | data/ka-analysis.json |  |  |  |  |  |  |  | 2026-12-23T23:21:49+00:00 |
|  |  | 0 | justhodl-ka-metrics |  |  |  |  |  | 6 |  |  |  |  |

## Log
## justhodl-trade-nowcast

- `09:47:46` 12-24 14:04 REPORT ('9123.30', '120')
- `09:47:46` 12-24 14:05 REPORT ('11192.15', '130')
- `09:47:46` 12-24 14:07 REPORT ('8185.88', '135')
- `09:47:46` 12-24 14:04 [ERROR] MeasurementError: Same-period official workbook link required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 219, in lambda_handler
    return run(client, BUCKET, FRED_KEY, event, context)
  File "/var/task/trade_store.py", line 282, in run
    review = calcul
## justhodl-bis-xru

- `09:47:46` data/bis-xru.json: ClientError
- `09:47:46` data/bis-xru/latest.json: ClientError
- `09:47:46` 12-24 21:37 REPORT ('397.70', '93')
- `09:47:46` 12-24 21:37 [ERROR] HTTPError: HTTP Error 503: Service Unavailable
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 61, in lambda_handler
    text = ask()
  File "/var/task/lambda_function.py", line 44, in ask
    with urllib.request.urlopen(req, timeout=timeout) as resp:
  File "/
## justhodl-port-cargo

- `09:47:47` 12-24 12:41 REPORT ('58432.06', '182')
- `09:47:47` 12-24 12:43 REPORT ('58334.07', '233')
- `09:47:47` 12-24 12:46 REPORT ('58499.72', '262')
- `09:47:47` 12-24 12:41 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 291, in run
    result = calculate(m
## justhodl-boom-stage

- `09:47:49` 12-24 14:07 REPORT ('8623.15', '166')
- `09:47:49` 12-24 14:09 REPORT ('7957.48', '196')
- `09:47:49` 12-24 14:11 REPORT ('7701.82', '215')
- `09:47:49` 12-24 07:13 [ERROR] IntegrityError: This research date already exists; preserve it unchanged
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 662, in lambda_handler
    ledger.append(pairs)
  File "/var/task/boom_history.py", line 144, in append
    raise IntegrityError('This resea
## justhodl-fifx-vol-migration

- `09:47:49` data/fifx-vol-migration.json: ClientError
- `09:47:50` 12-24 21:51 REPORT ('249.08', '97')
- `09:47:50` 12-24 21:52 REPORT ('82.62', '101')
- `09:47:50` 12-24 21:54 REPORT ('78.47', '101')
- `09:47:50` 12-24 21:51 [ERROR] ClientError: An error occurred (PreconditionFailed) when calling the PutObject operation: At least one of the pre-conditions you specified did not hold
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 21, in lambda_handler
    result=run(client,BUCKET,request)
 
## justhodl-ka-metrics

- `09:47:53` 12-24 13:57 REPORT ('300000.00', '103')
- `09:47:53` 12-24 14:04 REPORT ('300000.00', '102')
- `09:47:53` 12-25 01:27 REPORT ('414.23', '102')
