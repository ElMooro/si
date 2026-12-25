# ops 18400 - causes behind the Dec 24-25 failures

**Status:** success  
**Duration:** 6.1s  
**Finished:** 2026-12-25T09:52:41+00:00  

## Data

| bis_error | engine | entries | expr | first_start | fn | links | page | retries | schedule | sitemap_status | starts | state | status | workbook_links | wtm_entries |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  | 3823 |  |  |  |  |  |  |  | 200 |  |  |  |  | 228 |
|  |  |  |  |  |  | 82 | https://www.cpb.nl/wereldhandelsmonitor/cpb-wereldhandelsmonitor-oktober-2026 |  |  |  |  |  | 200 | 5 |  |
| HTTPError HTTP Error 503: Service Unavailable |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  | justhodl-trade-nowcast |  | cron(4 14 * * ? *) |  |  |  |  | {'MaximumEventAgeInSeconds': 86400, 'MaximumRetryAttempts': 185} | justhodl-trade-nowcast-daily |  |  | ENABLED |  |  |  |
|  | justhodl-port-cargo |  | cron(40 12 * * ? *) |  |  |  |  | {'MaximumEventAgeInSeconds': 86400, 'MaximumRetryAttempts': 185} | justhodl-port-cargo-daily |  |  | ENABLED |  |  |  |
|  | justhodl-bis-xru |  | cron(37 21 * * ? *) |  |  |  |  | {'MaximumEventAgeInSeconds': 3600, 'MaximumRetryAttempts': 2} | justhodl-bis-xru-daily |  |  | ENABLED |  |  |  |
|  | justhodl-boom-stage |  | cron(7 14 * * ? *) |  |  |  |  | {'MaximumEventAgeInSeconds': 86400, 'MaximumRetryAttempts': 185} | justhodl-boom-stage-daily |  |  | ENABLED |  |  |  |
|  | justhodl-ka-metrics |  | cron(46 13 * * ? *) |  |  |  |  | {'MaximumEventAgeInSeconds': 3600, 'MaximumRetryAttempts': 2} | justhodl-ka-metrics-hourly |  |  | ENABLED |  |  |  |
|  |  |  |  | 12-24 14:04 | justhodl-trade-nowcast |  |  |  |  |  | 3 |  |  |  |  |
|  |  |  |  | 12-24 12:40 | justhodl-port-cargo |  |  |  |  |  | 3 |  |  |  |  |
|  |  |  |  | 12-23 21:51 | justhodl-fifx-vol-migration |  |  |  |  |  | 1 |  |  |  |  |
|  |  |  |  | 12-24 03:05 | justhodl-boom-stage |  |  |  |  |  | 1 |  |  |  |  |
|  |  |  |  | 12-23 18:07 | justhodl-ka-metrics |  |  |  |  |  | 3 |  |  |  |  |

## Log
## CPB World Trade Monitor

- `09:52:38` sitemap https://www.cpb.nl/publicatiedatum-eerstvolgende-wereldhandelsmonitor-41 2026-10-28T14:15Z
- `09:52:38` sitemap https://www.cpb.nl/agenda/wereldhandelsmonitor-augustus-verslagmaand-juni-2025 2026-10-28T14:15Z
- `09:52:38` sitemap https://www.cpb.nl/agenda/publicatie-wereldhandelsmonitor-verslagmaand-juli-2025 2026-10-28T14:15Z
- `09:52:38` sitemap https://www.cpb.nl/wereldhandelsmonitor/cpb-wereldhandelsmonitor-september-2026 2026-11-25T11:05Z
- `09:52:38` sitemap https://www.cpb.nl/agenda/maandelijkse-publicatie-wereldhandelsmonitor 2026-12-17T15:20Z
- `09:52:38` sitemap https://www.cpb.nl/wereldhandelsmonitor/cpb-wereldhandelsmonitor-oktober-2026 2026-12-24T11:05Z
- `09:52:38` workbook link: /system/files/cpbmedia/CPB-Background-Document-July2024-The-CPB-World-Trade-Monitor-technical-description.pdf
- `09:52:38` workbook link: /system/files/cpbmedia/CPB-Memo-July2024-Technical-changes-to-WTM_3.pdf
- `09:52:38` workbook link: /system/files/cpbmedia/cpb-data-world-trade-monitor_18.csv
- `09:52:38` workbook link: /system/files/cpbmedia/cpb-world-trade-monitor-october-2026.pdf
- `09:52:38` workbook link: /system/files/cpbmedia/cpb-world-trade-monitor-october-2026.xlsx
- `09:52:38` meta contenttype = world_trade_monitor
- `09:52:38` meta publicationdatetime = 2026-12-24T11:00:00+00:00
- `09:52:38` meta og:url = https://www.cpb.nl/wereldhandelsmonitor/cpb-wereldhandelsmonitor-oktober-2026
## BIS now

## Schedules

## justhodl-trade-nowcast errors

- `09:52:40` start 12-24 14:04:05
- `09:52:40` start 12-24 14:05:10
- `09:52:40` start 12-24 14:07:14
- `09:52:40` 12-24 14:04 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:52:40` 12-24 14:04 [ERROR] MeasurementError: Same-period official workbook link required | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 219, in lambda_handler |     return run(client, BUCKET, FRED_KEY, event, context) |   File "/var/task/trade_store.py", line 282, in run |     review = calculate(acquisition.fetch, credential, at); compilers = compiler_hashes() |   File "/var/task/trade_store.py", line 209, in calculate |     report = measurements.cpb_report(fetch(discovery['selected_url']), discovery, at) |   File "/var/task/trade_measurements.py", line 201, in cpb_report |     raise MeasurementError('Same-period official workbook link required')
## justhodl-port-cargo errors

- `09:52:40` start 12-24 12:40:37
- `09:52:40` start 12-24 12:42:40
- `09:52:40` start 12-24 12:45:30
- `09:52:40` 12-24 12:40 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:52:40` 12-24 12:41 [ERROR] CaptureError: Whole provider acquisition failed | Traceback (most recent call last): |   File "/var/task/lambda_function.py", line 536, in lambda_handler |     return cargo_store.run(sys.modules[__name__], event, context) |   File "/var/task/cargo_store.py", line 291, in run |     result = calculate(module, session) |   File "/var/task/cargo_store.py", line 257, in calculate |     result = module._native_calculation() |   File "/var/task/lambda_function.py", line 526, in _native_calculation |     s3.put_object(Bucket=BUCKET, Key=REDACTED Body=json.dumps(out, default=str).encode(), |   File "/var/task/cargo_store.py", line 167, in put_object |     self.ready() |   File "/var/task/cargo_store.py", line 156, in ready |     raise CaptureError(self.failure)
## justhodl-fifx-vol-migration errors

- `09:52:40` start 12-23 21:51:13
- `09:52:40` 12-23 21:51 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
## justhodl-boom-stage errors

- `09:52:41` start 12-24 03:05:00
- `09:52:41` 12-24 03:05 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:52:41` 12-24 03:05 [boom-stage] live=20/20 stages=[('KR-semis', 'EARLY_PRICE_LED'), ('CN-broad', 'CONTRACTION'), ('UAE-energy', 'EARLY_PRICE_LED'), ('BR-commodities', 'MIXED'), ('US-freight', 'MIXED'), ('CL-copper', 'MIXED'), ('PE-copper', 'MIXED'), ('FI-pulp', 'MIXED'), ('SA-oil', 'SUPPLY_SHOCK_PRICING'), ('TW-semis', 'BROADENING'), ('AU-iron', 'MIXED'), ('ID-nickel', 'VALUE_LED_DOWNTURN'), ('QA-lng', 'VALUE_LED_DOWNTURN'), ('DE-machinery', 'MIXED'), ('JP-autos', 'MIXED'), ('VN-electronics', 'BROADENING'), ('MX-manufacturing', 'PLATEAU_FORMING'), ('MY-semis', 'EARLY_PRICE_LED'), ('TH-electronics', 'EARLY_PRICE_LED'), ('NL-hightech', 'EARLY_PRICE_LED')]
## justhodl-ka-metrics errors

- `09:52:41` start 12-23 18:07:08
- `09:52:41` start 12-23 18:09:01
- `09:52:41` start 12-23 18:27:40
- `09:52:41` 12-23 18:07 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:528a1f62ceab48183d548f944f99fe9d473db6131852b6f56d94482c6f07c61d
- `09:52:41` 12-23 18:09 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
