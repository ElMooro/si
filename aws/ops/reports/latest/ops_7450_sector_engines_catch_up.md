# 7450 - sector rotation and sector tilt catch-up, 2026-12-11T19:01:43+00:00

**Status:** success  
**Duration:** 30.8s  
**Finished:** 2026-12-11T19:02:13+00:00  

## Log
## justhodl-sector-rotation

- `19:01:59` invoke 16s status=200 error=None payload={"statusCode": 200, "body": "{\"contract\": \"sector-public-request.v1\", \"request_id\": \"b240be1d-570c-4b76-a115-839111aef137\", \"execution_id\": \"b240be1d-570c-4b76-a115-839111aef137\", \"started_at\": \"2026-12-11T19:01:44.138151+00:00\", \"status\": \"complete\", \"phase\": \"complete\", \"completed_at\": \"2026-12-11T19:01:59.220794+00:00\", \"published\": true, \"generated_at\": \"2026-12-11T19:01:48.041681+00:00\", \"quality\": {\"status\": \"complete_sources\", \"declared_sources\": 28, \"replayed_sources\": 28, \"within_age_ceiling\": 28, \"core_reference_coverage\": 11, \"calendar_completeness_verified\": false, \"historical_first_availability_verified\": false, \"independent_investment_votes\": 0}, \"replay\": {\"manifest_key\": \"data/sector-research/runs/a85b8f9d86fb4cdaaddfa43a4e259f3806d86487201bc8ddbed06a455b0b97da.json\", \"output_sha256\": \"b9f56adc6af047ab7ce794df
- `19:01:59` ⚠ read data/sector-rotation.json failed: TypeError
## justhodl-sector-tilt

- `19:02:13` invoke 13s status=200 error=None payload={"statusCode": 200, "body": "{\"contract\": \"sector-tilt-request.v1\", \"request_id\": \"ae1e87cb-aa77-4fc8-bfd5-d14a8f70d0c6\", \"execution_id\": \"ae1e87cb-aa77-4fc8-bfd5-d14a8f70d0c6\", \"started_at\": \"2026-12-11T19:02:00.852081+00:00\", \"status\": \"complete\", \"phase\": \"complete\", \"completed_at\": \"2026-12-11T19:02:13.363610+00:00\", \"published\": true, \"generated_at\": \"2026-12-11T19:02:01.752249+00:00\", \"quality\": {\"status\": \"source_within_age_ceiling\", \"independent_investment_votes\": 0, \"portfolio_positions_supplied\": false, \"forecast_validation_established\": false}, \"replay\": {\"manifest_key\": \"data/sector-tilt-research/runs/b9ac434439d5e43952ac7555f918d5d96c557c673d01178e2b958f945249b373.json\", \"output_sha256\": \"fd8b64766a0974e3273fb82f6909728c2ac0240cf8ae90b7bfc59daf3c196411\"}, \"private_account_reads\": 0, \"provider_requests\": 0, \"paid_ai
- `19:02:13` ⚠ read data/sector-tilt.json failed: TypeError
- `19:02:13` ✅ catch-up finished
