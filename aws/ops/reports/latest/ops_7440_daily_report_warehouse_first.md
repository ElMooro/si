# 7440 - the daily report asks the warehouse first, 2026-12-11T16:58:18+00:00 (APPLY)

**Status:** success  
**Duration:** 99.8s  
**Finished:** 2026-12-11T16:59:58+00:00  

## Data

| compiled | errors |
|---|---|
| 197 | 1 |

## Log
- `16:58:19` the switch before: massive=off except=['justhodl-daily-report-v3', 'justhodl-symdir'] modes={'justhodl-risk-regime': 'first'} set_by=ops_7278_massive_off_whole_fleet
- `16:58:19` backup: data/backups/switch-20261211/_switch.before-7440.json
- `16:58:19` ✅ the switch read back: massive=off, modes={'justhodl-risk-regime': 'first', 'justhodl-daily-report-v3': 'first'}, except=['justhodl-daily-report-v3', 'justhodl-symdir']
## one run of the daily report

- `16:59:58` invoke 94s status=200 error=None payload={"statusCode": 200, "body": "{\"published\": true, \"generated_at\": \"2026-12-11T16:59:44.407685+00:00\", \"quality\": {\"status\": \"degraded\", \"fresh_series\": 316, \"expected_series\": 400, \"source_packet_age_seconds\": 4661.446008, \"basis\": \"observation and source acquisition age, not wrapper age\", \"macro_status\": \"degraded\", \"auxiliary_status\": \"partially_verified\"}, \"decision\": {\"verb\": \"WAIT\", \"meaning\": \"abstain\", \"reason\": \"Prospective model validation and account-specific portfolio constraints are not established by these macro observations.\", \"directio
- `16:59:58` report generated_at=2026-12-11T16:59:44.407685+00:00 status=None
- `16:59:58` quality: {"calls_eligible": false, "crypto_compiled": 25, "equities_compiled": 197, "fresh_observations": 222, "sizing_eligible": false, "source_originals_required": true, "status": "degraded"}
- `16:59:58` errors: 1 {'INVALID_SOURCE_RESPONSE': 1}
- `16:59:58` ✅ equities compiled: 197 of 198
