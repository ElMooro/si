# ops 7385 - crisis engines: repairs live, scorecard first light (apply once)

**Status:** success  
**Duration:** 66.9s  
**Finished:** 2026-12-11T05:11:46+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## A. what is deployed

- `05:10:40` justhodl-systemic-stress: code of 2026-12-11T05:08:56; Active; 256 MB, 240 s
- `05:10:40` ✅ justhodl-systemic-stress runs the repository's code byte for byte (lambda_function.py) and is Active
- `05:10:40` justhodl-funding-plumbing: code of 2026-12-11T05:09:25; Active; 256 MB, 60 s
- `05:10:40` ✅ justhodl-funding-plumbing runs the repository's code byte for byte (lambda_function.py) and is Active
- `05:10:41` justhodl-crisis-scorecard: code of 2026-12-11T05:08:31; Active; 1024 MB, 600 s
- `05:10:41` ✅ justhodl-crisis-scorecard runs the repository's code byte for byte (lambda_function.py, cs_series.py, cs_replay.py, cs_study.py, cs_inputs.py) and is Active
- `05:10:42` ✅ schedule justhodl-crisis-scorecard-daily: cron(23 17 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list and schedule list

- `05:10:42` the bucket's engine list is already the repository's (959 engines)
- `05:10:44` ✅ the bucket's schedule list now declares justhodl-crisis-scorecard-daily (488 schedules; previous copy backed up under 20261211T051042Z)
## C. retries

- `05:10:44` ✅ a failed scheduled run of justhodl-crisis-scorecard is not retried
## D. one run each

- `05:10:44` backed up data/systemic-stress.json (6489 bytes) under backups/crisis-engines-20261211T051042Z
- `05:10:59` justhodl-systemic-stress ran 14 s; function error None; answer {"statusCode": 200, "body": "{\"ok\": true, \"composite\": 72.1, \"regime\": \"ELEVATED\", \"fragmentation\": \"ACUTE FRAGMENTATION\", \"errors\": 0}"}
- `05:10:59` ✅ systemic-stress published today: composite 72.1 ELEVATED, fragmentation ACUTE FRAGMENTATION, 8 CISS + 11 SovCISS, from warehouse [], errors [], 13.2 s
- `05:10:59` backed up data/funding-plumbing.json (2931 bytes) under backups/crisis-engines-20261211T051042Z
- `05:11:03` justhodl-funding-plumbing ran 3 s; function error None; answer {"statusCode": 200, "body": "{\"regime\": \"FRAGILE\", \"score\": 58.2, \"bs\": \"FLAT\"}"}
- `05:11:03` ✅ funding-plumbing published today: 58.2 FRAGILE; TGA $868.0B, 4-week change $-47.0B: TGA ~flat (-47B/4wk)
- `05:11:44` justhodl-crisis-scorecard ran 41 s; function error None; answer {"ok": true, "version": "1.0.0", "score": 64.11, "band": "WATCH", "weights": {"official conditions": 0.1569, "credit": 0.1645, "volatility": 0.1705, "funding and dollar": 0.1924, "euro area": 0.1822, "early warning": 0.1336}, "engines": 14, "benchmarks": 16, "errors": {}, "published": true}
- `05:11:44` ✅ the scorecard published its first reading
- `05:11:45` ✅ crisis score 64.11 (WATCH) as of 2026-12-11, alarm line 75; weights {'official conditions': 0.1569, 'credit': 0.1645, 'volatility': 0.1705, 'funding and dollar': 0.1924, 'euro area': 0.1822, 'early warning': 0.1336}
- `05:11:45`    part funding and dollar: eurodollar_stress weight 0.1924, percentile 90
- `05:11:45`    part euro area: ea_ciss weight 0.1822, percentile 38
- `05:11:45`    part volatility: global_stress weight 0.1705, percentile 90
- `05:11:45`    part credit: crisis_composite weight 0.1645, percentile 38
- `05:11:45`    part official conditions: jsi_spine weight 0.1569, percentile 57
- `05:11:45`    part early warning: canary_warroom weight 0.1336, percentile 69
- `05:11:45`    record: AUC episode 0.791, AUC early 0.726; flags 7 of 7 episode groups (['2008', '2011 euro crisis', '2015-16', 'late 2018', 'March 2020', '2022 UK gilt', 'March 2023 banks']), median lead 10 days, false alarms 0.12 a year, 15.5% of weeks in alarm
- `05:11:45`    line 70: 7 of 7, lead 20, false alarms 0.12/yr, 20.0% in alarm
- `05:11:45`    line 75: 7 of 7, lead 10, false alarms 0.12/yr, 15.5% in alarm
- `05:11:45`    line 80: 4 of 7, lead 87, false alarms 0.04/yr, 12.3% in alarm
- `05:11:45`    line 85: 4 of 7, lead 87, false alarms 0.04/yr, 10.1% in alarm
- `05:11:45`    line 90: 3 of 7, lead 10, false alarms 0.0/yr, 6.7% in alarm
- `05:11:45`    leave out 2008: flagged True, lead 87, peak 98.83
- `05:11:45`    leave out 2011 euro crisis: flagged True, lead -7, peak 78.43
- `05:11:45`    leave out 2015-16: flagged True, lead -1, peak 78.12
- `05:11:45`    leave out late 2018: flagged False, lead None, peak 72.72
- `05:11:45`    leave out March 2020: flagged True, lead 10, peak 99.51
- `05:11:45`    leave out 2022 UK gilt: flagged True, lead 89, peak 97.42
- `05:11:45`    leave out March 2023 banks: flagged True, lead 87, peak 88.64
- `05:11:45` ✅ the scorecard holds 14 engine readings and 16 official or plain readings
- `05:11:45`    systemic_stress: catches stress, but alarms too often (AUC 0.719 / 0.68)
- `05:11:45`    systemic_stress_frag_pct: catches stress, but alarms too often (AUC 0.687 / 0.652)
- `05:11:45`    eurodollar_stress: leads (AUC 0.707 / 0.763)
- `05:11:45`    credit_stress: catches stress, but alarms too often (AUC 0.584 / 0.553)
- `05:11:45`    jsi_spine: misses too often (AUC 0.714 / 0.624)
- `05:11:45`    jsi_spine_as_built: misses too often (AUC 0.618 / 0.608)
- `05:11:45`    global_stress: leads (AUC 0.71 / 0.68)
- `05:11:45`    usd_funding: no edge (AUC 0.417 / 0.429)
- `05:11:45`    funding_plumbing: no edge (AUC 0.478 / 0.463)
- `05:11:45`    funding_plumbing_fixed: no edge (AUC 0.473 / 0.464)
- `05:11:45`    bank_stress: no edge (AUC 0.385 / 0.536)
- `05:11:45`    bank_stress_emergency: no edge (AUC 0.511 / 0.446)
- `05:11:45`    crisis_composite: catches stress, but alarms too often (AUC 0.717 / 0.645)
- `05:11:45`    canary_warroom: misses too often (AUC 0.66 / 0.65)
- `05:11:45` ✅ a stranger can read data/crisis-score.json: 200
- `05:11:45` ✅ a stranger can read data/crisis-scorecard.json: 200
- `05:11:46` ✅ a stranger can read data/crisis-scorecard-history.json: 200
## Verdict

- `05:11:46` ✅ the crisis engine repairs are live and the scorecard has its first reading
