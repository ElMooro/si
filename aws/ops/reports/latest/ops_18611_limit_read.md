- `03:29:59` stage NORMAL step 0 since 2026-12-25T20:11:26.538047+00:00 updated 2026-12-30T03:07:37.779125+00:00
- `03:29:59` thresholds {"baseline_source": "median14", "baseline_usd_day": 13.17, "brake_at": 329.68, "budget_forecast": 342.525, "budget_limit": 400.0, "cap": 400.0, "cap_at_risk_even_frozen": false, "cap_source": "budget", "days_left": 1.87, "freeze_at": 344.68, "freeze_line_floored": false, "frozen_eom": 337.75, "lag_buffer": 6.59, "mtd": 321.44, "projected_eom": 352.65, "reserve": 55.32, "residual_source": "median7", "residual_usd_day": 5.2, "sources": {"budget_actual": 321.436, "ce_mtd": 318.0201, "not_billed_yet": {"2026-12-29": 1.23, "2026-12-30": 0.99}}, "steps": [329.68, 334.68, 339.68]}
**Status:** success  
**Duration:** 2.9s  
**Finished:** 2026-12-30T03:30:01+00:00  

## Log
- `03:29:59` overrides {} | thresholds set {"anom_hard_usd": 2.5, "brake_gap_days": 1.0, "brake_gap_usd": 15.0, "diffuse_fleet_usd_day": 40.0, "lag_days": 0.5, "s3_user_usd_hard": 3.0, "s3_writer_usd_h": 2.0, "s3_writer_usd_hard": 4.0, "support_month_usd": 29.0, "svc_alert_lambda": 6.0} | written ops 17247
- `03:29:59` held {"CAP": [6, ["ecb-data-daily-updater", "google-trends-agent", "justhodl-event-coordinator", "justhodl-miss-calibrator", "justhodl-tv-bars", "ofrapi"]]}
- `03:29:59` engines nearest their $50: [[46.61, "justhodl-symdir"], [2.71, "justhodl-polygon-bank"], [1.94, "justhodl-finra-full"], [1.84, "justhodl-eia-bank"], [1.25, "justhodl-outcome-checker"]]
- `03:30:00` budget JustHodl-Daily-Spend-Guard DAILY 20.0 actual 7.448 forecast None notices [('ACTUAL', 100.0, None)]
- `03:30:00` budget JustHodl-Monthly-Hard-Cap-400 MONTHLY 400.0 actual 321.436 forecast 342.525 notices [('ACTUAL', 100.0, None), ('ACTUAL', 50.0, None), ('ACTUAL', 80.0, None), ('ACTUAL', 90.0, None), ('FORECASTED', 100.0, None)]
- `03:30:00` justhodl-spend-governor env {'BUDGET_NAME': 'JustHodl-Monthly-Hard-Cap-400'} | v1.9.0 - $400 cap (budget JustHodl-Monthly-Hard-Cap-400): three pause steps, charts and picks last; runaway + diffuse fuses, $50/month per-engine kill switch, sentinels, storage fuse, hourly bucket watch, log fuse, service lines, trigger-cap shutdown
- `03:30:01` justhodl-spend-backstop env {} | Second spending guard, hourly: downloads from the live bucket and database use; refuses an address or closes public reads far above normal. Same file as scripts/spend_backstop.py, which GitHub runs from outside AWS.
- `03:30:01` alarms on the bill or naming 400: []
- `03:30:01` by day {'01': 8.9, '02': 5.28, '03': 5.21, '04': 6.18, '05': 5.83, '06': 5.71, '07': 7.11, '08': 7.22, '09': 7.46, '10': 8.09, '11': 9.9, '12': 12.57, '13': 12.43, '14': 11.36, '15': 13.91, '16': 15.41, '17': 13.77, '18': 14.88, '19': 11.82, '20': 11.29, '21': 11.23, '22': 16.72, '23': 14.7, '24': 22.12, '25': 22.4, '26': 12.58, '27': 9.4, '28': 10.52, '29': 7.45, '30': 0.0} total 321.45
- `03:30:01` AWS forecast for the rest 342.5254856395059
- `03:30:01` ✅ read
