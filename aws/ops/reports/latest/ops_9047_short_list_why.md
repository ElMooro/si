## 1. head

**Status:** failure  
**Duration:** 24.0s  
**Finished:** 2026-12-17T09:28:06+00:00  

## Log
- `09:27:42` contract short-interest-original-research.v1, settlement 2026-11-30, generated 2026-12-17T07:16:52.784876+00:00, counts {"change_pct_statuses": {"matches_rounded_formula": 88013, "undefined_previous_zero": 2176}, "dtc_statuses": {"matches_reconstructed_rounded_ratio": 40674, "provider_999_99_convention_unconfirmed": 33, shards 256
- `09:27:42` permissions {'calls_eligible': False, 'sizing_eligible': False, 'execution_eligible': False, 'forecast_qualified': False}
## 2. rebuild the layer, writes captured

- `09:28:05` ✗ NoSuchKey: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
- `09:28:05`   at context_evidence_store.py:106 retain | if self.read(ref['key'])[0]!=raw:raise ValueError('Retained context bytes differ')
- `09:28:05`   at context_evidence_store.py:96 read | obj=self.client.get_object(Bucket=self.bucket,Key=REDACTED'Body']
- `09:28:05`   at short_interest_tickers.py:419 get_object | return s3_client.get_object(**request)
- `09:28:05`   at client.py:658 _api_call | return self._make_api_call(operation_name, kwargs)
- `09:28:05`   at context.py:123 wrapper | return func(*args, **kwargs)
- `09:28:05`   at client.py:1146 _make_api_call | raise error_class(parsed_response, operation_name)
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/sources/4cf95f071384097cea54f52370f85e70f9cf5859ac11157b2e6271fb9ebd5fe9.bin", "Body": 5010329, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/11716dc109a04b4b7b34b40d5b5602abe26c518e5dd9708649257f091b0ba831.bin", "Body": 13469, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/5b84503baf1268a4537f16d55f89be903a7ccf24cc64779205cb58d64f1c5dc2.bin", "Body": 6853, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/73d62965bcef38be200f6c1d39e56a3059ebda5af3f4d0c007a1825ae02cf9b7.bin", "Body": 11395, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/6944275390de08c425a8d9b1d73d32028a7623369b1c7ba953fbc1995d530a04.bin", "Body": 3569, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/b1d994f5a84a17df8eca2559f1de29cfe73297636aa086829025eb5232d64e18.bin", "Body": 13174, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/9002bf37bb778b9737543b3641ff2e6a6d2dbe381b3bf0eaaa4700cf8ecacf63.bin", "Body": 14247, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/570f68ab5ad828e20ef4c2ec74552df59add7d2a82cc91ff0d4480a8f7661d68.bin", "Body": 9396, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/73e56c656b5eda24b1c53311d4a8cc07a65ae5c13c564826f1ce1a29f0fa35db.bin", "Body": 20645, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/compilers/48fc8f3470fec9e1fe9b984290858dd956bf70d572de71850ea2c6cc8154fae4.bin", "Body": 9385, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
- `09:28:05` captured write (not sent): {"Key": "audit-private/20260909-originals/short-interest-ticker-projection/inputs/0d81a770634e4da95697ea78b2eccf5397cac56d71cab7ac32fa4663e35d8cc3.bin", "Body": 3296, "IfNoneMatch": "*", "ContentType": "application/octet-stream", "CacheControl": "private, no-store"}
## 3. triggers and recent logs

- `09:28:06` rule justhodl-short-interest-6h cron(20 12 * * ? *) ENABLED
- `09:28:06` rule justhodl-short-interest-sched cron(15 21 ? * MON,WED *) DISABLED
- `09:28:06` 12-12 12:20 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:28:06` 12-12 12:20 START RequestId: 0cd31008-3e6b-493e-a488-c8823f1d28c2 Version: $LATEST
- `09:28:06` 12-12 12:23 [tickers-layer] skipped: ValueError
- `09:28:06` 12-12 12:23 END RequestId: 0cd31008-3e6b-493e-a488-c8823f1d28c2
- `09:28:06` 12-12 12:23 REPORT RequestId: 0cd31008-3e6b-493e-a488-c8823f1d28c2	Duration: 179657.56 ms	Billed Duration: 180021 ms	Memory Size: 1024 MB	Max Memory Used: 382 MB	Init Duration: 363.02 ms	
XRAY TraceId: 1-6b1d3bfa-7698fb662d8baa330c0da08c	SegmentId: 19223817c0e68d6a	Sampled: true
- `09:28:06` 12-12 12:24 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
