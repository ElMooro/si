## 1. head

**Status:** failure  
**Duration:** 44.5s  
**Finished:** 2026-12-17T09:37:08+00:00  

## Log
- `09:36:25` contract short-interest-original-research.v1, settlement 2026-11-30, generated 2026-12-17T07:16:52.784876+00:00, counts {"change_pct_statuses": {"matches_rounded_formula": 88013, "undefined_previous_zero": 2176}, "dtc_statuses": {"matches_reconstructed_rounded_ratio": 40674, "provider_999_99_convention_unconfirmed": 33, shards 256
- `09:36:25` permissions {'calls_eligible': False, 'sizing_eligible': False, 'execution_eligible': False, 'forecast_qualified': False}
## 2. run the layer with the Lambda client settings

- `09:37:06` ✗ ValueError: Reviewed protected context artifact required
- `09:37:06`   at ops_9048_short_list_run_layer.py:72 main | meta = L._publish_tickers_layer(ev, BUCKET, result, remaining_seconds=500)
- `09:37:06`   at lambda_function.py:111 _publish_tickers_layer | meta=tickers.publish_tickers_artifact(raw_client,bucket,shards,packet.get('settlement_date'),
- `09:37:06`   at short_interest_tickers.py:435 publish_tickers_artifact | artifact, _ = publisher.publish(project)
- `09:37:06`   at context_evidence_store.py:138 publish | packet['acquisition_started_at']=started_at;body=encode(packet);ref=self.retain(body,'outputs')
- `09:37:06`   at context_evidence_store.py:102 retain | ref=identity(raw,self.prefix,kind)
- `09:37:06`   at context_evidence_store.py:61 identity | or not isinstance(raw,bytes) or len(raw)>MAX_BYTES):raise ValueError('Reviewed protected context artifact required')
- `09:37:07` data/short-interest-tickers.json: ClientError
## 3. triggers and recent logs

- `09:37:07` rule justhodl-short-interest-6h cron(20 12 * * ? *) ENABLED
- `09:37:07` rule justhodl-short-interest-sched cron(15 21 ? * MON,WED *) DISABLED
- `09:37:08` 12-12 12:20 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:37:08` 12-12 12:20 START RequestId: 0cd31008-3e6b-493e-a488-c8823f1d28c2 Version: $LATEST
- `09:37:08` 12-12 12:23 [tickers-layer] skipped: ValueError
- `09:37:08` 12-12 12:23 END RequestId: 0cd31008-3e6b-493e-a488-c8823f1d28c2
- `09:37:08` 12-12 12:23 REPORT RequestId: 0cd31008-3e6b-493e-a488-c8823f1d28c2	Duration: 179657.56 ms	Billed Duration: 180021 ms	Memory Size: 1024 MB	Max Memory Used: 382 MB	Init Duration: 363.02 ms	
XRAY TraceId: 1-6b1d3bfa-7698fb662d8baa330c0da08c	SegmentId: 19223817c0e68d6a	Sampled: true
- `09:37:08` 12-12 12:24 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
