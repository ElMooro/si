# ops 9978 - money map carried on past ETF Global, dry run then live

**Status:** success  
**Duration:** 216.4s  
**Finished:** 2026-12-18T09:56:23+00:00  

## Data

| as_of | assets_current_bn | carried | funds_current | funds_late | live_as_of | live_version | refused | version | written |
|---|---|---|---|---|---|---|---|---|---|
| 2026-12-16 | 10122.8 |  | 4184 | 1730 |  |  | [] | 3.1.0 |  |
|  |  | {"provider_newest": "2026-12-09", "universe_as_of": "2026-12-16", "funds": 4186, "days_added": 19648, "not_carried": {"nothing newer": 1172, "no common day": 193, "counts differ": 238}} |  |  | 2026-12-16 | 3.1.0 |  |  | 2026-12-18T09:56:23+00:00 |

## Log
- `09:52:48` engine tests: OK
## dry run (repo code, live warehouse)

- `09:54:11` [flow-map] by-date months 3, funds 5905, 1.4 s
- `09:54:11` [flow-map] fund histories 5920, 30.2 s
- `09:54:11` [flow-map] carried on past the provider: {"provider_newest": "2026-12-09", "universe_as_of": "2026-12-16", "funds": 4186, "days_added": 19648, "not_carried": {"nothing newer": 1172, "no common day": 193, "counts differ": 238}}, 40.6 s
- `09:54:11` [flow-map] profiles 5830, 71.3 s
- `09:54:11` [flow-map] issuer files 98, 72.1 s
- `09:54:11` [flow-map] split record: 105 of 105 months read, 591 funds with a split
- `09:54:11` [flow-map] {"version": "3.1.0", "as_of": "2026-12-16", "funds_current": 4184, "funds_late": 1730, "assets_current_usd": 10122824253171.12, "carried_on": {"provider_newest": "2026-12-09", "funds": 4186, "days_added": 19648, "not_carried": {"nothing newer": 1172, "no common day": 193, "counts differ": 238}}, "segments": 23, "sectors": 12, "splits_taken_out": 89, "round_trips": 573, "provider_rows_differing": 498, "issuer_check": {"funds": 98, "same_day": 8, "next_day": 64, "no_match": 22, "too_few_days": 4}, "refused": [], "dry_run": true, "seconds": 83.1, "published": false}
- `09:54:11` late largest: [['VOO', '2026-12-09', 1072498226301.8], ['VTI', '2026-12-09', 673543911692.26], ['VEA', '2026-12-09', 227014803321.39], ['VUG', '2026-12-09', 211244552265.35], ['VTV', '2026-12-09', 193617550633.43], ['BND', '2026-12-09', 167292826579.8], ['VXUS', '2026-12-09', 160236708335.1], ['VGT', '2026-12-09', 131988092217.44], ['VIG', '2026-12-09', 115639142748.57], ['VWO', '2026-12-09', 114893740593.4]]
- `09:54:11` totals: {"plain": {"n": 3827, "assets": 10050743678938.3, "w": {"d1": {"net": 27036887150.7, "in": 37088662903.43, "out": -10051775752.73, "n_in": 639, "n_out": 351, "pct": 0.2742, "prior": 10273108627.16, "top_in": [["IVV", 10158666300.25], ["IWM", 3411335540.2], ["IEMG", 2317204597.2]], "top_out": [["SPY", -1921915764.63], ["USCL", -1051516422.4], ["NOEQ", -676719468.32]]}, "w1": {"net": 36002695384.46, "in": 81295259797.98, "out": -45292564413.51, "n_in": 1371, "n_out": 844, "pct": 0.3466, "prior": 10492839.41, "top_in": [["SPYM", 12455540706.26], ["IWM", 4565409264.5], ["SOXX", 2681426754.25]], "top_out": [["SPY", -13417480897.43], ["IVV", -10466187877.83], ["USCL", -1051516422.4]]}, "m1": {"net": 70538930679.7, "in": 186459556359.8, "out": -115920625680.1, "n_in": 1839, "n_out": 1302, "pct": 0.6733, "prior": 118807449265.31, "top_in": [["SPYM", 9259513535.81], ["SGOV", 8165488546.75], ["SOX
## code in place and a live map_only run

- `09:54:17` ✅ code in place, 1342187 bytes, modified 2026-12-18T09:54:12.000+0000
- `09:56:23` invoke 126 s, function error None, money map {"version": "3.1.0", "as_of": "2026-12-16", "funds_current": 4184, "funds_late": 1730, "assets_current_usd": 10122824253171.12, "carried_on": {"provider_newest": "2026-12-09", "funds": 4186, "days_added": 19648, "not_carried": {"nothing newer": 1172, "no common day": 193, "counts differ": 238}}, "segments": 23, "sectors": 12, "splits_taken_out": 89, "round_trips": 573, "provider_rows_differing": 498, "issuer_check": {"funds": 98, "same_day": 8, "next_day": 64, "no_match": 22, "too_few_days": 4}, "refused": [], "dry_run": false, "seconds": 124.7, "published": true, "objects": 29}
- `09:56:23` ✅ money map published live, as of 2026-12-16
