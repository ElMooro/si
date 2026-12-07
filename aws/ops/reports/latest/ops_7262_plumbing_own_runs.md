# ops 7262 - the plumbing engines at their own runs (read only)

**Status:** success  
**Duration:** 3.8s  
**Finished:** 2026-12-07T14:27:11+00:00  

## Data

| failures | gauges | worst |
|---|---|---|
| 0 | 23 | high |

## Log
## 1. their runs of the last 30 hours

- `14:27:08` justhodl-ofr-stfm: runs ['12-06 18:40:28 40 s 195 MB', '12-07 02:30:00 22 s 195 MB']
- `14:27:08` ✅ justhodl-ofr-stfm: no failure line
- `14:27:08`     12-06 18:40:32 [plumbing-sources] {"ok":true,"engine":"justhodl-plumbing-sources","version":"1.0.0","dry_run":false,"at":"2026-12-06T18:40:29Z","sources":{"reserve-demand-elasticity":{"ok":true,"n":725,"first":"2010-01-20","last":"2026-11-16","changed":true,"written":true},"daylight-overdrafts":{"ok":true,"n":847,"first":"1994-04-27","last":"2026-09-30","changed":true,"written":true}}}
- `14:27:09`     12-07 13:25:24 [plumbing-sources] {"ok":true,"engine":"justhodl-plumbing-sources","version":"1.0.0","dry_run":false,"at":"2026-12-07T13:25:21Z","sources":{"reserve-demand-elasticity":{"ok":true,"n":725,"first":"2010-01-20","last":"2026-11-16","changed":false,"written":false},"daylight-overdrafts":{"ok":true,"n":847,"first":"1994-04-27","last":"2026-09-30","changed":false,"written":false}}}
- `14:27:09` justhodl-plumbing-sources: runs ['12-06 18:40:32 4 s 98 MB', '12-07 13:25:24 4 s 97 MB']
- `14:27:09` ✅ justhodl-plumbing-sources: no failure line
- `14:27:09`     12-06 18:40:55 [plumbing-gauges] {"n":13,"counts":{"normal":8,"elevated":3,"high":2,"extreme":0},"above_normal":[{"id":"dlod_peak","name":"Intraday overdrafts, peak","level":"high"},{"id":"hf_leverage","name":"Hedge-fund leverage","level":"high"},{"id":"rde","name":"Reserve scarcity","level":"elevated"},{"id":"curve_fit","name":"Curve dislocation","level":"elevated"},{"id":"hf_repo","name":"Hedge-fund repo borrowing","level":"elevated"}],"late":[],"newest":"2026-12-03","generated_at":"2026-12-06T18:40:34Z","ok":true,"engine":"jus
- `14:27:09`     12-06 20:24:27 [plumbing-gauges] {"n":23,"counts":{"normal":14,"elevated":7,"high":2,"extreme":0},"above_normal":[{"id":"dlod_peak","name":"Intraday overdrafts, peak","level":"high"},{"id":"hf_leverage","name":"Hedge-fund leverage","level":"high"},{"id":"rde","name":"Reserve scarcity","level":"elevated"},{"id":"curve_fit","name":"Curve dislocation","level":"elevated"},{"id":"bill4w","name":"4-week bill spike","level":"elevated"},{"id":"dxy","name":"Dollar index (DXY)","level":"elevated"},{"id":"ig_ytw","name":"IG yield to worst",
- `14:27:10`     12-07 13:52:06 [plumbing-gauges] {"n":23,"counts":{"normal":14,"elevated":7,"high":2,"extreme":0},"above_normal":[{"id":"dlod_peak","name":"Intraday overdrafts, peak","level":"high"},{"id":"hf_leverage","name":"Hedge-fund leverage","level":"high"},{"id":"rde","name":"Reserve scarcity","level":"elevated"},{"id":"curve_fit","name":"Curve dislocation","level":"elevated"},{"id":"bill4w","name":"4-week bill spike","level":"elevated"},{"id":"dxy","name":"Dollar index (DXY)","level":"elevated"},{"id":"ig_ytw","name":"IG yield to worst",
- `14:27:10` justhodl-plumbing-gauges: runs ['12-06 18:40:55 23 s 129 MB', '12-06 20:24:27 46 s 164 MB', '12-07 13:52:06 89 s 162 MB']
- `14:27:10` ✅ justhodl-plumbing-gauges: no failure line
## 2. what the banks hold

- `14:27:10` ✅ reserve-demand-elasticity: 725 readings to 2026-11-16; asked 1.0 hours ago; figures last changed 2026-12-06T18:40:29Z
- `14:27:10` ✅ daylight-overdrafts: 847 readings to 2026-09-30; asked 1.0 hours ago; figures last changed 2026-12-06T18:40:29Z
- `14:27:10` ✅ the hedge fund monitor: 497 series kept level; refreshed 12.0 hours ago; datasets {"ficc": {"series": 2, "written": 0, "unchanged": 2}, "tff": {"series": 153, "written": 0, "unchanged": 153}, "scoos": {"series": 13, "written": 0, "unchanged": 13}, "fpf": {"series": 329, "written": 0, "unchanged": 329}}; newest {'2026-11-17': 144, '2026-11-16': 2, '2026-09-30': 13, '2026-06-30': 327, '2026-03-31': 1, '2025-12-31': 1}
## 3. the gauges' document

- `14:27:11` ✅ 23 gauges of 23, written 0.6 hours ago (engine 1.1.0); left out 0; inputs missing 0; counts {"normal": 14, "elevated": 7, "high": 2, "extreme": 0}
- `14:27:11` ✅ no gauge reads an input older than its publisher's rhythm allows
- `14:27:11`     rde            2026-11-16: -0.3268  | ELEVATED | 21 days old
- `14:27:11`     dlod_peak      2026-09-30: 9.406 $bn | HIGH 1.53x normal | 68 days old
- `14:27:11`     dlod_avg       2026-09-30: 0.418 $bn | NORMAL 1.362x normal | 68 days old
- `14:27:11`     curve_fit      2026-12-03: 10.34 bp | ELEVATED 1.824x normal | 4 days old
- `14:27:11`     basis_short    2026-11-17: 969.58 $bn | NORMAL 1.014x normal | 20 days old
- `14:27:11`     basis_unwind   2026-11-17: 6.643 % | NORMAL | 20 days old
- `14:27:11`     repo_spike     2026-12-03: 5.5 bp | NORMAL | 4 days old
- `14:27:11`     bill4w         2026-12-03: 23.5 bp | ELEVATED | 4 days old
- `14:27:11`     dxy            2026-11-23: 104.427  | ELEVATED | 14 days old
- `14:27:11`     ig_ytw         2026-12-03: 6.0 % | ELEVATED 1.159x normal | 4 days old
- `14:27:11`     hy_ytw         2026-12-03: 8.58 % | NORMAL 1.205x normal | 4 days old
- `14:27:11`     ccc_ytw        2026-12-03: 18.31 % | ELEVATED 1.326x normal | 4 days old
- `14:27:11`     eurohy_ytw     2026-12-03: 6.74 % | NORMAL 1.229x normal | 4 days old
- `14:27:11`     em_ytw         2026-12-03: 6.73 % | NORMAL 1.175x normal | 4 days old
- `14:27:11`     btp_bund       2026-12-04: 94.4 bp | NORMAL 1.205x normal | 3 days old
- `14:27:11`     fx_claims      2026-11-27: 19.843 EUR bn | NORMAL 1.027x normal | 10 days old
- `14:27:11`     hf_leverage    2026-06-30: 2.5155 x | HIGH | 160 days old
- `14:27:11`     hf_repo        2026-06-30: 61.37 % | ELEVATED | 160 days old
- `14:27:11`     hf_overnight   2026-06-30: 38.8 % | NORMAL | 160 days old
- `14:27:11`     rv_leverage    2026-06-30: 23.305 x | NORMAL | 160 days old
- `14:27:11`     repo_top10     2026-06-30: 48.4 % | NORMAL | 160 days old
- `14:27:11`     scoos_terms    2026-09-30: 5.88 net % | NORMAL | 68 days old
- `14:27:11`     scoos_leverage 2026-09-30: 0.0 net % | NORMAL | 68 days old
- `14:27:11` above normal: [('Intraday overdrafts, peak', 'high'), ('Hedge-fund leverage', 'high'), ('Reserve scarcity', 'elevated'), ('Curve dislocation', 'elevated'), ('4-week bill spike', 'elevated'), ('Dollar index (DXY)', 'elevated'), ('IG yield to worst', 'elevated'), ('CCC yield to worst', 'elevated'), ('Hedge-fund repo borrowing', 'elevated')]
## 4. the freshness monitor

- `14:27:11` rows naming these documents: 2
- `14:27:11`     {"key": "data/plumbing-gauges.json", "status": "FRESH", "age_h": 11.57, "artifact_age_h": 11.57, "source_age_h": 11.58, "max_age_h": 26.0, "size": 2427949, "n_top_level": 18, "last_modified": "2026-12-06T20:24:28+00:00", "source_generated_at": "2026-12-06T20:23:43+00:00", "validated": true, "source_
- `14:27:11`     {"key": "data/warm/plumbing-sources/_state.json", "status": "FRESH", "age_h": 13.32, "artifact_age_h": 13.32, "source_age_h": 13.32, "max_age_h": 26.0, "size": 630, "n_top_level": 4, "last_modified": "2026-12-06T18:40:33+00:00", "source_generated_at": "2026-12-06T18:40:29+00:00", "validated": true, 
