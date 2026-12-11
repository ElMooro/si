# 7443 - China money readers after the wiring

**Status:** success  
**Duration:** 37.1s  
**Finished:** 2026-12-11T17:36:26+00:00  

## Data

| invest | risk-gate |
|---|---|
|  | 2 |
| 3 |  |

## Log
## justhodl-risk-gate

- `17:35:49` deployed 2026-12-11T17:31:43.000+0000
- `17:36:16` invoke 27s error=None payload={"statusCode": 200, "ok": true, "published": true, "generated_at": "2026-12-11T17:35:57.323466+00:00", "quality": {"status": "degraded", "expected_series": 25, "fresh_series": 23, "unavailable_or_stale": 2, "basis": "Original responses and official units; observation/acquisition age ceilings; exact 
- `17:36:16` data/risk-gate.json generated 2026-12-11T17:35:57.323466+00:00
- `17:36:16`   .fleet_context.inputs.data/china-liquidity.json = {"calls_eligible": false, "content_sha256": "ccdc8452b1a517f7f32692948594b70095765a728615a0d397e3151534b1a4cb", "generated_at": "2026-12-11T14:30:03.313775+00:00", "independent_votes": 0, "reason": "Retained existing public input; original source and model qualification pending", "retained_input_fie
- `17:36:16`   .fleet_context.inputs.data/china-liquidity.json.retained_input_field = fleet.data/china-liquidity.json
## justhodl-invest

- `17:36:16` deployed 2026-12-11T17:31:14.000+0000
- `17:36:26` invoke 10s error=None payload={"statusCode": 200, "body": "{\"ok\": true, \"confirmed\": 0, \"gates_pass\": 0, \"picks\": 0}"}
- `17:36:26` data/invest.json generated 2026-12-11T17:36:17.432187+00:00
- `17:36:26`   .leading_indicators[3].indicator_id = china_credit_impulse
- `17:36:26`   .leading_indicators[3].detail[0].leg_id = china_tsf_flow_yoy_pct
- `17:36:26`   .leading_indicators[3].detail[1].leg_id = china_credit_impulse_pboc
- `17:36:26` ✅ check finished
