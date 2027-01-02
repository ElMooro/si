# ops 7151 - three quiet engines (cryptoquant, sec-8k-enrich, imf-full) and the openbb-websocket-handler burst (read-only)

**Status:** success  
**Duration:** 6.8s  
**Finished:** 2026-12-02T11:22:45+00:00  

## Data

| cryptoquant_err_10d | cryptoquant_failure_lines_9d | cryptoquant_inv_10d | cryptoquant_modified | cryptoquant_reserved | cryptoquant_rule_dl-cryptoquant-daily | imf-full_err_10d | imf-full_failure_lines_9d | imf-full_inv_10d | imf-full_modified | imf-full_reserved | openbb-websocket-handler_failure_lines_9d | openbb-websocket-handler_modified | openbb-websocket-handler_reserved | openbb_ws_inv_72h | openbb_ws_meter_trail | sec-8k-enrich_err_10d | sec-8k-enrich_failure_lines_9d | sec-8k-enrich_inv_10d | sec-8k-enrich_modified | sec-8k-enrich_reserved | sec-8k-enrich_rule_c-8k-enrich-schedule |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 21 | 0 | 24 | 2026-10-25T15:42:53.000+0000 | None | ENABLED | 3 | 0 | 4 | 2026-11-03T05:54:12.000+0000 | None | 0 | 2026-09-09T05:59:18.000+0000 | None | 3868 | {"2026-12-02": [44.0, 1.4e-05]} | 0 | 0 | 10 | 2026-10-02T01:07:08.000+0000 | None | DISABLED |

## Log
## justhodl-cryptoquant - declared output data/cryptoquant-onchain.json went quiet

- `11:22:38` data/cryptoquant-onchain.json: 182.3 h old, 200387 B
- `11:22:38` justhodl-cryptoquant: state Active | last update Successful | modified 2026-10-25T15:42:53.000+0000 | timeout 900 s | memory 1024 MB | reserved concurrency None | env keys []
- `11:22:38`   rule justhodl-cryptoquant-daily: ENABLED | cron(5 21 * * ? *)
- `11:22:38` CloudWatch per day, last 10 days:
- `11:22:39`   11-22: {"dur_max_s": 137.0, "err": 0, "inv": 1, "thr": 0}
- `11:22:39`   11-23: {"dur_max_s": 129.5, "err": 0, "inv": 1, "thr": 0}
- `11:22:39`   11-24: {"dur_max_s": 128.4, "err": 0, "inv": 1, "thr": 0}
- `11:22:39`   11-25: {"dur_max_s": 122.2, "err": 3, "inv": 3, "thr": 0}
- `11:22:39`   11-26: {"dur_max_s": 121.5, "err": 3, "inv": 3, "thr": 0}
- `11:22:39`   11-27: {"dur_max_s": 120.8, "err": 3, "inv": 3, "thr": 0}
- `11:22:39`   11-28: {"dur_max_s": 119.9, "err": 3, "inv": 3, "thr": 0}
- `11:22:39`   11-29: {"dur_max_s": 120.1, "err": 3, "inv": 3, "thr": 0}
- `11:22:39`   11-30: {"dur_max_s": 124.5, "err": 3, "inv": 3, "thr": 0}
- `11:22:39`   12-01: {"dur_max_s": 121.3, "err": 3, "inv": 3, "thr": 0}
- `11:22:39` ⚠   justhodl-cryptoquant: 21 error(s) in 24 invocation(s) over 10 days - the failure lines below say what
- `11:22:39`   failure lines in the last 9 days: 0
## justhodl-sec-8k-enrich - declared output data/sec-cik-ticker-map.json went quiet

- `11:22:39` data/sec-cik-ticker-map.json: 191.2 h old, 150136 B
- `11:22:40` justhodl-sec-8k-enrich: state Active | last update Successful | modified 2026-10-02T01:07:08.000+0000 | timeout 600 s | memory 512 MB | reserved concurrency None | env keys ['S3_BUCKET', 'S3_INPUT_KEY']
- `11:22:40`   rule justhodl-sec-8k-enrich-schedule: DISABLED | cron(10 12 * * ? *)
- `11:22:40` ⚠   justhodl-sec-8k-enrich: rule justhodl-sec-8k-enrich-schedule is DISABLED
- `11:22:40` CloudWatch per day, last 10 days:
- `11:22:40`   11-22: {"dur_max_s": 15.8, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-23: {"dur_max_s": 15.7, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-24: {"dur_max_s": 16.7, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-25: {"dur_max_s": 17.5, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-26: {"dur_max_s": 17.6, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-27: {"dur_max_s": 15.5, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-28: {"dur_max_s": 15.9, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-29: {"dur_max_s": 15.2, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   11-30: {"dur_max_s": 16.3, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   12-01: {"dur_max_s": 16.8, "err": 0, "inv": 1, "thr": 0}
- `11:22:40`   justhodl-sec-8k-enrich ran 10 time(s) in 10 days with no error metric - it ran and chose not to rewrite data/sec-cik-ticker-map.json (write-if-changed, or an early return)
- `11:22:41`   failure lines in the last 9 days: 0
## justhodl-imf-full - declared output data/warm/imf-full/manifest.json went quiet

- `11:22:41` data/warm/imf-full/manifest.json: 215.9 h old, 462 B
- `11:22:41` justhodl-imf-full: state Active | last update Successful | modified 2026-11-03T05:54:12.000+0000 | timeout 850 s | memory 1024 MB | reserved concurrency None | env keys ['S3_BUCKET']
- `11:22:41`   no EventBridge rule targets justhodl-imf-full
- `11:22:41` CloudWatch per day, last 10 days:
- `11:22:41`   11-23: {"dur_max_s": 66.9, "err": 0, "inv": 1, "thr": 0}
- `11:22:41`   11-30: {"dur_max_s": 850.0, "err": 3, "inv": 3, "thr": 0}
- `11:22:41` ⚠   justhodl-imf-full: 3 error(s) in 4 invocation(s) over 10 days - the failure lines below say what
- `11:22:42`   failure lines in the last 9 days: 0
## openbb-websocket-handler - the Nov 30 burst (608 invocations against a 200 limit; held 16:07-23:07 UTC)

- `11:22:42` openbb-websocket-handler: state Active | last update Successful | modified 2026-09-09T05:59:18.000+0000 | timeout 30 s | memory 256 MB | reserved concurrency None | env keys ['DDB_TABLE', 'WS_API_ID', 'WS_STAGE']
- `11:22:42`   no EventBridge rule targets openbb-websocket-handler
- `11:22:42` CloudWatch per hour, last 72 h (hours with invocations only):
- `11:22:43`   11-29 15: {"dur_max_s": 0.2, "err": 0, "inv": 30, "thr": 0}
- `11:22:43`   11-29 18: {"dur_max_s": 0.2, "err": 0, "inv": 2, "thr": 0}
- `11:22:43`   11-30 02: {"dur_max_s": 0.2, "err": 0, "inv": 963, "thr": 0}
- `11:22:43`   11-30 03: {"dur_max_s": 0.1, "err": 0, "inv": 1194, "thr": 0}
- `11:22:43`   11-30 14: {"dur_max_s": 0.2, "err": 0, "inv": 1633, "thr": 0}
- `11:22:43`   11-30 15: {"dur_max_s": 0.2, "err": 0, "inv": 2, "thr": 0}
- `11:22:43`   11-30 19: {"err": 0, "thr": 44}
- `11:22:43`   12-02 03: {"dur_max_s": 0.2, "err": 0, "inv": 44, "thr": 0}
- `11:22:43`   per day: {"11-29": 32, "11-30": 3792, "12-02": 44}
- `11:22:43` ⚠   a single hour carried 1633 invocations - the burst is recurring; a third anomaly hold this month becomes CAP
- `11:22:43`   failure lines in the last 3 days: 0
- `11:22:45` governor anomalies now: holds {} | suspects {} | month 2026-12
- `11:22:45` meter trail for openbb-websocket-handler (day -> [invocations, usd]): {"2026-12-02": [44.0, 1.4e-05]}
- `11:22:45` ✅ read-only; nothing invoked (except the governor's status read), nothing changed
