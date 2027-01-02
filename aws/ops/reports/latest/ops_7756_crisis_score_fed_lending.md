# ops 7756 - crisis score 1.2.0 with Fed lending

**Status:** success  
**Duration:** 437.7s  
**Finished:** 2026-12-14T01:45:11+00:00  

## Data

| modified | since | version |
|---|---|---|
| 2026-12-14T01:43:31.000+0000 | 2026-12-14T01:30 |  |
|  |  | 1.2.0 |

## Log
## A. deploy

- `01:43:37` live before: score 84.04 (ELEVATED), line 85, version 1.1.0
- `01:43:37`    before volatility: global_stress pct 92
- `01:43:37`    before funding and dollar: eurodollar_stress pct 91
- `01:43:37`    before early warning: canary_warroom pct 69
- `01:43:37`    before official conditions: jsi_spine pct 64
- `01:43:37`    before euro area: ea_ciss pct 43
- `01:43:37`    before credit: crisis_composite pct 42
## B. dry check

- `01:44:26` inputs: fred 38 (WLCFLL 1252, TERAUCT 387), errors {}
- `01:44:30` fed_lending record: {"start": "2003-03-21", "weeks": 1239, "own_line": {"per_event": {"gfc_2008": {"covered": true, "hit": true, "lead_days": -11, "peak_pct": 100.0, "peak": 99.8}, "euro_2011": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 55.2, "peak": 0.0}, "china_2015": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 85.6, "peak": 3.81}, "oil_2016": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 86.7, "peak": 6.43}, "q4_2018": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 96.9, "peak": 3.83}, "covid_2020": {"covered": true, "hit": true, "lead_days": -4, "peak_pct": 100.0, "peak": 99.8}, "gilt_2022": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 93.8, "peak": 13.85}, "banks_2023": {"covered": true, "hit": true, "lead_days": -4, "peak_pct": 100.0, "peak": 99.8}}, "episodes_covered": 7, "episodes_hit": 3, "hit_names": ["2008", "March 2020", "March 2023 banks"], "missed_names": ["2011 euro crisis", "2015-16", "late 2018", "2022 UK gilt"], "median_lead_days": -4, "false_alarms": 0, "false_alarms_per_year": 0.0, "time_in_alarm_pct": 5.3, "events_covered": 8}, "common_line": {"per_event": {"gfc_2008": {"covered": true, "hit": true, "lead_days": 87, "peak_pct": 100.0, "peak": 99.8}, "euro_2011": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 55.2, "peak": 0.0}, "china_2015": {"covered": true, "hit": false, "lead_days": null, "peak_pct": 85.6, "peak": 3.81}, "oil_2016": {"covered": true, "hit": false, "le
- `01:44:30` dry: score 84.04 (ELEVATED), line 85, 7 of 7 groups, lead 17 d, false alarms 0.08/yr, 18.0% in alarm
- `01:44:30`    dry volatility: global_stress pct 92 skill 0.7
- `01:44:30`    dry funding and dollar: eurodollar_stress pct 91 skill 0.726
- `01:44:30`    dry early warning: canary_warroom pct 69 skill 0.657
- `01:44:30`    dry official conditions: jsi_spine pct 64 skill 0.684
- `01:44:30`    dry euro area: ea_ciss pct 43 skill 0.714
- `01:44:30`    dry credit: crisis_composite pct 42 skill 0.693
- `01:44:30` ✅ dry check within the line rule
## C. back up, run once, check

- `01:44:31` backed up under backups/crisis-score-v110-20261214T013753Z
- `01:45:10` ran 39 s; function error None; answer {"ok": true, "version": "1.2.0", "score": 84.04, "band": "ELEVATED", "record_share": {"official conditions": 0.1566, "credit": 0.1646, "volatility": 0.1706, "funding and dollar": 0.1924, "euro area": 0.1822, "early warning": 0.1336}, "engines": 14, "benchmarks": 17, "errors": {}, "published": true}
- `01:45:11` ✅ live: score 84.04 (ELEVATED), version 1.2.0, line 85
- `01:45:11`    live volatility: global_stress pct 92 counts True
- `01:45:11`    live funding and dollar: eurodollar_stress pct 91 counts True
- `01:45:11`    live early warning: canary_warroom pct 69 counts True
- `01:45:11`    live official conditions: jsi_spine pct 64 counts False
- `01:45:11`    live euro area: ea_ciss pct 43 counts False
- `01:45:11`    live credit: crisis_composite pct 42 counts False
