# Inputs

**Status:** success  
**Duration:** 0.4s  
**Finished:** 2026-12-30T09:57:12+00:00  

## Data

| generated | keys |
|---|---|
| 2026-12-29T22:50:12+00:00 | engine,version,contract,generated_at,as_of,weights,leg_labels,definitions,limitations,sources,market,sectors,boards,files,assets,run_seconds,trigger,signals |

## Log
- `09:57:11` ✅ data/campaign-scan/tape.json 2026-12-30 04:05:55+00:00 845931
- `09:57:11` ✅ data/campaign-scan.json 2026-12-30 04:05:55+00:00 2392692
- `09:57:11` ✅ data/institutions/stocks.json 2026-12-29 23:28:24+00:00 2985029
- `09:57:11` ✅ data/institutions.json 2026-12-29 23:28:24+00:00 518241
- `09:57:11` ✅ data/fund-owners/stocks.json 2026-11-30 23:54:10+00:00 1386106
- `09:57:11` ✅ data/etf-universe/funds.json 2026-12-29 12:14:22+00:00 1471407
- `09:57:11` ✅ data/ownership-feed/stocks.json 2026-12-29 21:37:28+00:00 216404
- `09:57:11` ✅ data/dark-pool-weekly/stocks.json 2026-12-29 03:19:27+00:00 2414118
- `09:57:11` ✅ data/smart-money-footprints.json 2026-12-29 22:50:19+00:00 165934
- `09:57:11` ✅ tape copy 2026-12-30 04:05:55+00:00 845931
- `09:57:11` ✅ tape copy 2026-12-29 04:05:02+00:00 844318
- `09:57:11` ✅ tape copy 2026-12-28 04:05:57+00:00 840398
- `09:57:11` ✅ tape copy 2026-12-27 04:05:53+00:00 840401
- `09:57:11` ✅ tape copy 2026-12-26 04:05:57+00:00 840397
- `09:57:11` ✅ tape copy 2026-12-25 04:05:52+00:00 840397
- `09:57:11` ✅ sources [{"name": "tape", "key": "data/campaign-scan/tape.json", "what": "Tape accumulation read of every scanned stock", "engine": "justhodl-campaign-scan", "made": "2026-12-29T04:02:22+00:00", "age_days": 0.78, "max_age_days": 4, "used": true, "why_not": null}, {"name": "campaign", "key": "data/campaign-scan.json", "what": "The chart's ACCUM, BOTTOM, CLIMAX and DIST marks", "engine": "justhodl-campaign-scan", "made": "2026-12-29T04:02:22+00:00", "age_days": 0.78, "max_age_days": 4, "used": true, "why_not": null}, {"name": "inst13f", "key": "data/institutions/stocks.json", "what": "Every 13F filer, quarter on quarter", "engine": "justhodl-institutions", "made": "2026-12-24T23:22:06+00:00", "age_days": 4.98, "max_age_days": 4, "used": false, "why_not": "older than 4 days"}, {"name": "inst13f_doc", "key": "data/institutions.json", "what": "13F totals and sectors", "engine": "justhodl-institutions", "made": "2026-12-24T23:22:06+00:00", "age_days": 4.98, "max_age_days": 4, "used": false, "why_not": "older than 4 days"}, {"name": "funds", "key": "data/fund-owners/stocks.json", "what": "Every N-PORT fund's holdings, report on report", "engine": "justhodl-fund-owners", "made": "2026-11-30T23:52:04+00:00", "age_days": 28.96, "max_age_days": 45, "used": true, "why_not": null}, {"name": "funds_doc", "key": "data/fund-owners.json", "what": "N-PORT totals", "engine": "justhodl-fund-owners", "made": "2026-11-30T23:52:04+00:00", "age_days": 28.96, "max_age_days": 45, "used": true, "why_not": null
# ETF table legs

- `09:57:11` ✅ 2026-12-29 22:50:19+00:00 {"s_tape": 2826, "s_flows": 2843, "s_inst13f": 0, "s_funds": 430, "s_short": 0, "rows": 2844}
- `09:57:12` ✅ 2026-12-28 22:50:20+00:00 {"s_tape": 2809, "s_flows": 4228, "s_inst13f": 4163, "s_funds": 430, "s_short": 0, "rows": 4233}
- `09:57:12` ✅ read done
