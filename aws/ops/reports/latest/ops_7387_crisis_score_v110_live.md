# ops 7387 - crisis score 1.1.0 live (apply once)

**Status:** success  
**Duration:** 122.3s  
**Finished:** 2026-12-11T05:34:23+00:00  

## Log
## A. what is deployed

- `05:32:21` ✅ justhodl-crisis-scorecard runs the repository's code byte for byte (code of 2026-12-11T05:31:17) and is Active
## B. dry check on this runner

- `05:32:21` ✅ repository engine version 1.1.0
- `05:33:41` inputs: fred 36, ofr 6, ciss 27, spx days 9353, canary months 653, errors {}
- `05:33:43` dry: score 83.21 (ELEVATED), line 85, 7 of 7 groups, lead 17 d, false alarms 0.08/yr, 18.0% in alarm, AUC 0.772 / 0.685
- `05:33:43`    held out 2008: flagged True, lead 87, peak 100.0
- `05:33:43`    held out 2011 euro crisis: flagged True, lead 0, peak 93.33
- `05:33:43`    held out 2015-16: flagged True, lead -1, peak 86.86
- `05:33:43`    held out late 2018: flagged True, lead -11, peak 85.38
- `05:33:43`    held out March 2020: flagged True, lead 17, peak 99.87
- `05:33:43`    held out 2022 UK gilt: flagged True, lead 89, peak 99.62
- `05:33:43`    held out March 2023 banks: flagged True, lead 87, peak 93.85
- `05:33:43` ✅ dry check: 7 of 7 groups at the line, 7 of 7 held out, within the line rule
## C. back up, run once, check

- `05:33:44` backed up data/crisis-score.json (7670 bytes) under backups/crisis-score-v100-20261211T053221Z
- `05:33:44` backed up data/crisis-scorecard.json (62700 bytes) under backups/crisis-score-v100-20261211T053221Z
- `05:33:44` backed up data/crisis-scorecard-history.json (278426 bytes) under backups/crisis-score-v100-20261211T053221Z
- `05:34:22` justhodl-crisis-scorecard ran 38 s; function error None; answer {"ok": true, "version": "1.1.0", "score": 83.21, "band": "ELEVATED", "record_share": {"official conditions": 0.1569, "credit": 0.1645, "volatility": 0.1705, "funding and dollar": 0.1924, "euro area": 0.1822, "early warning": 0.1336}, "engines": 14, "benchmarks": 16, "errors": {}, "published": true}
- `05:34:22` ✅ the engine published 1.1.0
- `05:34:22` ✅ live: score 83.21 (ELEVATED) as of 2026-12-11, line 85, 7 of 7 groups, lead 17 d, false alarms 0.08/yr, 18.0% in alarm; held out: {'2008': (True, 100.0), '2011 euro crisis': (True, 93.33), '2015-16': (True, 86.86), 'late 2018': (True, 85.38), 'March 2020': (True, 99.87), '2022 UK gilt': (True, 99.62), 'March 2023 banks': (True, 93.85)}
- `05:34:22` bands: [{'from': 0, 'band': 'CALM'}, {'from': 60, 'band': 'WATCH'}, {'from': 75, 'band': 'ELEVATED'}, {'from': 85, 'band': 'STRESSED'}, {'from': 95, 'band': 'CRISIS'}]
- `05:34:22`    volatility: global_stress, percentile 90, counts today True
- `05:34:22`    funding and dollar: eurodollar_stress, percentile 90, counts today True
- `05:34:22`    early warning: canary_warroom, percentile 69, counts today True
- `05:34:22`    official conditions: jsi_spine, percentile 57, counts today False
- `05:34:22`    euro area: ea_ciss, percentile 38, counts today False
- `05:34:22`    credit: crisis_composite, percentile 38, counts today False
- `05:34:22`    line 70: 7 of 7, lead 62, false alarms 0.4/yr, 32.5% in alarm
- `05:34:22`    line 75: 7 of 7, lead 38, false alarms 0.36/yr, 28.0% in alarm
- `05:34:22`    line 80: 7 of 7, lead 20, false alarms 0.24/yr, 22.6% in alarm
- `05:34:22`    line 85: 7 of 7, lead 17, false alarms 0.08/yr, 18.0% in alarm
- `05:34:22`    line 90: 6 of 7, lead 87, false alarms 0.08/yr, 13.4% in alarm
- `05:34:23` ✅ a stranger can read data/crisis-score.json
- `05:34:23` ✅ a stranger can read data/crisis-scorecard.json
- `05:34:23` ✅ a stranger can read data/crisis-scorecard-history.json
## Verdict

- `05:34:23` ✅ crisis score 1.1.0 is live and catches late 2018 with that episode held out
