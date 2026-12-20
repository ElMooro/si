- `17:39:12` bank state: runs 659 phase BACKFILL last_run {"started_at": "2026-12-20T13:37:46.811708+00:00", "steps": [{"step": "tree", "seconds": 0.0, "leaves": 232, "calls": 0}, {"step": "latest", "seconds": 346.0, "calls": 234}, {"step": "stream", "seconds": 424.4, "calls": 348, "leaves_touched": 108}], "calls": 348, "retries": 8, "http": {"ok": 338, "http504": 2}, "puts": 20, "unchanged": 318, "put_bytes": 1246720, "seconds": 770.6, "finished_at": "2026-12-20T13:50:37.259865+00:00"}
- `17:39:12` leaf_state in state.json: 232, in catalog.json: 232
**Status:** success  
**Duration:** 4.4s  
**Finished:** 2026-12-20T17:39:15+00:00  

## Log
- `17:39:12` == petroleum/stoc/wstk freq weekly end 2026-12-04 | state {'offset': 271093, 'pages': 55, 'complete': True, 'total': 272304, 'last_run': '2026-12-20'} | catalog {'offset': 271093, 'pages': 55, 'complete': True, 'total': 272304, 'last_run': '2026-12-20'} | leaf result ok
- `17:39:12`    pages 55
- `17:39:12`    p000052.json.gz modified 2026-10-28T07:48:23 rows 5000 first 2025-08-01 last 2026-02-20
- `17:39:12`    p000053.json.gz modified 2026-12-17T21:40:19 rows 5000 first 2026-04-10 last 2026-10-23
- `17:39:12`    p000054.json.gz modified 2026-10-29T05:20:48 rows 1093 first 2026-09-11 last 2026-10-23
- `17:39:13`    latest files 55, newest 2026-12-20.json.gz rows 5000 newest period 2026-12-11 total 272304
- `17:39:13`    series builder: {"work_sig": "55:\"484f5c287c44b9bfa095cebe45984f66\"", "n": 2, "k": 1, "passes_done": [0], "work_started": "2026-12-12T23:23:21.310781+00:00", "work_list": 0, "multi": false, "keycols": ["duoarea", "process", "product", "series"], "fields": ["value"], "last_pass_s": 4.1, "status": "built", "sig": "55:\"484f5c287c44b9bfa095cebe45984f66\"", "built_at": "2026-12-12T23:23:30.090274+00:00", "series": 
- `17:39:13` == petroleum/sum/sndw freq weekly end 2026-12-04 | state {'offset': 780719, 'pages': 157, 'complete': True, 'total': 784085, 'last_run': '2026-12-20'} | catalog {'offset': 780719, 'pages': 157, 'complete': True, 'total': 784085, 'last_run': '2026-12-20'} | leaf result ok
- `17:39:13`    pages 157
- `17:39:13`    p000154.json.gz modified 2026-11-08T14:42:52 rows 5000 first 2026-06-19 last 2026-08-21
- `17:39:13`    p000155.json.gz modified 2026-12-20T13:46:16 rows 5000 first 2026-09-04 last 2026-10-30
- `17:39:13`    p000156.json.gz modified 2026-11-08T14:43:10 rows 719 first 2026-10-23 last 2026-10-30
- `17:39:13`    latest files 55, newest 2026-12-20.json.gz rows 5000 newest period 2026-12-11 total 784085
- `17:39:13`    series builder: {"work_sig": "157:\"6a75736fc4e7b5ec9e75eeeeb58c7678\"", "n": 4, "k": 1, "passes_done": [0], "work_started": "2026-12-12T23:26:45.824983+00:00", "work_list": 0, "status": "built", "reason": null, "multi": false, "keycols": ["duoarea", "process", "product", "series"], "fields": ["value"], "last_pass_s": 8.1, "sig": "157:\"6a75736fc4e7b5ec9e75eeeeb58c7678\"", "built_at": "2026-12-12T23:38:17.642592+
- `17:39:13` == petroleum/crd/crpdn freq monthly end 2026-09 | state {'offset': 47040, 'pages': 10, 'complete': True, 'total': 47208, 'last_run': '2026-12-20'} | catalog {'offset': 47040, 'pages': 10, 'complete': True, 'total': 47208, 'last_run': '2026-12-20'} | leaf result ok
- `17:39:13`    pages 10
- `17:39:14`    p000007.json.gz modified 2026-10-26T04:28:05 rows 5000 first 2014-08 last 2019-08
- `17:39:14`    p000008.json.gz modified 2026-12-04T08:07:06 rows 5000 first 2021-08 last 2026-07
- `17:39:14`    p000009.json.gz modified 2026-10-26T04:28:07 rows 2040 first 2024-07 last 2026-07
- `17:39:14`    latest files 56, newest 2026-12-20.json.gz rows 5000 newest period 2026-09 total 47208
- `17:39:14`    series builder: {"work_sig": "10:\"fef5ab8de4032f6518d5dc42af573ddf\"", "n": 1, "k": 1, "passes_done": [0], "work_started": "2026-12-12T23:18:43.649758+00:00", "work_list": 0, "multi": false, "keycols": ["duoarea", "process", "product", "series"], "fields": ["value"], "last_pass_s": 0.7, "status": "built", "sig": "10:\"fef5ab8de4032f6518d5dc42af573ddf\"", "built_at": "2026-12-12T23:18:46.517391+00:00", "series": 
- `17:39:14` == petroleum/pri/spt freq weekly end 2026-12-04 | state {'offset': 19127, 'pages': 4, 'complete': True, 'total': 19215, 'last_run': '2026-12-20'} | catalog {'offset': 19127, 'pages': 4, 'complete': True, 'total': 19215, 'last_run': '2026-12-20'} | leaf result ok
- `17:39:14`    pages 4
- `17:39:14`    p000001.json.gz modified 2026-10-26T03:31:06 rows 5000 first 2000-12-08 last 2010-11-26
- `17:39:14`    p000002.json.gz modified 2026-12-17T21:40:07 rows 5000 first 2018-02-02 last 2026-10-16
- `17:39:15`    p000003.json.gz modified 2026-10-26T03:31:11 rows 4127 first 2019-08-09 last 2026-10-16
- `17:39:15`    latest files 55, newest 2026-12-20.json.gz rows 5000 newest period 2026-12-11 total 19215
- `17:39:15`    series builder: {"work_sig": "4:\"10ac4aed3573b746085ae30bd5dfa4bb\"", "n": 1, "k": 1, "passes_done": [0], "work_started": "2026-12-12T23:16:33.528542+00:00", "work_list": 0, "multi": false, "keycols": ["duoarea", "process", "product", "series"], "fields": ["value"], "last_pass_s": 0.5, "status": "built", "sig": "4:\"10ac4aed3573b746085ae30bd5dfa4bb\"", "built_at": "2026-12-12T23:16:34.441354+00:00", "series": 11
- `17:39:15` == natural-gas/stor/wkly freq weekly end 2026-12-04 | state {'offset': 7016, 'pages': 2, 'complete': True, 'total': '7080', 'last_run': '2026-12-20'} | catalog {'offset': 7016, 'pages': 2, 'complete': True, 'total': '7080', 'last_run': '2026-12-20'} | leaf result ok
- `17:39:15`    pages 2
- `17:39:15`    p000000.json.gz modified 2026-12-17T21:37:42 rows 5000 first 2014-10-31 last 2026-10-16
- `17:39:15`    p000001.json.gz modified 2026-10-26T03:24:05 rows 2016 first 2021-12-24 last 2026-10-16
- `17:39:15`    latest files 56, newest 2026-12-20.json.gz rows 5000 newest period 2026-12-11 total 7080
- `17:39:15`    series builder: {"work_sig": "2:\"0ffec60c402290a98fe2ac1f3e443b5b\"", "n": 1, "k": 1, "passes_done": [0], "work_started": "2026-12-12T23:14:37.806890+00:00", "work_list": 0, "multi": false, "keycols": ["duoarea", "process", "product", "series"], "fields": ["value"], "last_pass_s": 0.3, "status": "built", "sig": "2:\"0ffec60c402290a98fe2ac1f3e443b5b\"", "built_at": "2026-12-12T23:14:38.393784+00:00", "series": 8,
- `17:39:15` leaf keys sample: ['/co2-emissions/co2-emissions-and-carbon-coefficients', '/co2-emissions/co2-emissions-aggregates', '/ieo/2017', '/ieo/2019', '/ieo/2021']
- `17:39:15` ✅ done
