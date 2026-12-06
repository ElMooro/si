# ops 7262 - the plumbing engines at their own runs (read only)

**Status:** success  
**Duration:** 3.7s  
**Finished:** 2026-12-06T19:19:43+00:00  

## Data

| failures | gauges | worst |
|---|---|---|
| 0 | 13 | high |

## Log
## 1. their runs of the last 30 hours

- `19:19:40` justhodl-ofr-stfm: runs ['12-06 02:29:58 20 s 195 MB', '12-06 18:40:28 40 s 195 MB']
- `19:19:40` ✅ justhodl-ofr-stfm: no failure line
- `19:19:41`     12-06 18:40:32 [plumbing-sources] {"ok":true,"engine":"justhodl-plumbing-sources","version":"1.0.0","dry_run":false,"at":"2026-12-06T18:40:29Z","sources":{"reserve-demand-elasticity":{"ok":true,"n":725,"first":"2010-01-20","last":"2026-11-16","changed":true,"written":true},"daylight-overdrafts":{"ok":true,"n":847,"first":"1994-04-27","last":"2026-09-30","changed":true,"written":true}}}
- `19:19:41` justhodl-plumbing-sources: runs ['12-06 18:40:32 4 s 98 MB']
- `19:19:41` ✅ justhodl-plumbing-sources: no failure line
- `19:19:41`     12-06 18:40:55 [plumbing-gauges] {"n":13,"counts":{"normal":8,"elevated":3,"high":2,"extreme":0},"above_normal":[{"id":"dlod_peak","name":"Intraday overdrafts, peak","level":"high"},{"id":"hf_leverage","name":"Hedge-fund leverage","level":"high"},{"id":"rde","name":"Reserve scarcity","level":"elevated"},{"id":"curve_fit","name":"Curve dislocation","level":"elevated"},{"id":"hf_repo","name":"Hedge-fund repo borrowing","level":"elevated"}],"late":[],"newest":"2026-12-03","generated_at":"2026-12-06T18:40:34Z","ok":true,"engine":"jus
- `19:19:41` justhodl-plumbing-gauges: runs ['12-06 18:40:55 23 s 129 MB']
- `19:19:41` ✅ justhodl-plumbing-gauges: no failure line
## 2. what the banks hold

- `19:19:42` ✅ reserve-demand-elasticity: 725 readings to 2026-11-16; asked 0.7 hours ago; figures last changed 2026-12-06T18:40:29Z
- `19:19:42` ✅ daylight-overdrafts: 847 readings to 2026-09-30; asked 0.7 hours ago; figures last changed 2026-12-06T18:40:29Z
- `19:19:42` ✅ the hedge fund monitor: 497 series kept level; refreshed 0.7 hours ago; datasets {"ficc": {"series": 2, "written": 0, "unchanged": 2}, "tff": {"series": 153, "written": 153, "unchanged": 0}, "scoos": {"series": 13, "written": 13, "unchanged": 0}, "fpf": {"series": 329, "written": 329, "unchanged": 0}}; newest {'2026-11-17': 144, '2026-11-16': 2, '2026-09-30': 13, '2026-06-30': 327, '2026-03-31': 1, '2025-12-31': 1}
## 3. the gauges' document

- `19:19:42` ✅ thirteen gauges, written 0.7 hours ago (engine 1.0.0); counts {"normal": 8, "elevated": 3, "high": 2, "extreme": 0}
- `19:19:42` ✅ no gauge reads an input older than its publisher's rhythm allows
- `19:19:42`     rde            2026-11-16: -0.3268  | ELEVATED | 20 days old
- `19:19:42`     dlod_peak      2026-09-30: 9.406 $bn | HIGH 1.53x normal | 67 days old
- `19:19:42`     dlod_avg       2026-09-30: 0.418 $bn | NORMAL 1.362x normal | 67 days old
- `19:19:42`     curve_fit      2026-12-03: 10.34 bp | ELEVATED 1.824x normal | 3 days old
- `19:19:42`     basis_short    2026-11-17: 969.58 $bn | NORMAL 1.014x normal | 19 days old
- `19:19:42`     basis_unwind   2026-11-17: 6.643 % | NORMAL | 19 days old
- `19:19:42`     hf_leverage    2026-06-30: 2.5155 x | HIGH | 159 days old
- `19:19:42`     hf_repo        2026-06-30: 61.37 % | ELEVATED | 159 days old
- `19:19:42`     hf_overnight   2026-06-30: 38.8 % | NORMAL | 159 days old
- `19:19:42`     rv_leverage    2026-06-30: 23.305 x | NORMAL | 159 days old
- `19:19:42`     repo_top10     2026-06-30: 48.4 % | NORMAL | 159 days old
- `19:19:42`     scoos_terms    2026-09-30: 5.88 net % | NORMAL | 67 days old
- `19:19:42`     scoos_leverage 2026-09-30: 0.0 net % | NORMAL | 67 days old
- `19:19:42` above normal: [('Intraday overdrafts, peak', 'high'), ('Hedge-fund leverage', 'high'), ('Reserve scarcity', 'elevated'), ('Curve dislocation', 'elevated'), ('Hedge-fund repo borrowing', 'elevated')]
## 4. the freshness monitor

- `19:19:43` rows naming these documents: 0
