# ops 18408 - KA metrics and symdir log lines

**Status:** success  
**Duration:** 6.1s  
**Finished:** 2026-12-26T09:55:05+00:00  

## Data

| app_level | error_lines | fn | kinds | lines | log_format | log_group |
|---|---|---|---|---|---|---|
| None |  | justhodl-ka-metrics |  |  | Text | /aws/lambda/justhodl-ka-metrics |
| None |  | justhodl-symdir |  |  | Text | /aws/lambda/justhodl-symdir |
|  |  |  |  | 36 |  |  |
|  | 89 |  | 89 |  |  |  |

## Log
## KA metrics, Dec 25 10:15 - Dec 26 10:00 UTC

- `09:55:01` 12-25 13:46:45 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
- `09:55:01` 12-25 13:46:45 START RequestId: 8b6b2e73-98ac-44d1-bef0-49dbec8d28a2 Version: $LATEST
- `09:55:01` 12-25 13:56:45 REPORT 600s
- `09:55:01` 12-25 13:57:44 START RequestId: 8b6b2e73-98ac-44d1-bef0-49dbec8d28a2 Version: $LATEST
- `09:55:01` 12-25 14:03:24 ERRORS: ['ECB_CORE_HICP']
- `09:55:01` 12-25 14:03:24 REPORT 341s
- `09:55:01` 12-25 20:49:23 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
- `09:55:01` 12-25 20:49:24 START RequestId: 10f68e4b-4d87-41a8-bc65-dffb1a614dc5 Version: $LATEST
- `09:55:01` 12-25 20:49:24 REPORT 0s
- `09:55:01` 12-25 22:12:37 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
- `09:55:01` 12-25 22:12:38 START RequestId: 42be2946-c543-488f-bd16-d71ffac3618d Version: $LATEST
- `09:55:01` 12-25 22:12:38 REPORT 0s
- `09:55:01` 12-25 22:12:43 START RequestId: 82f98261-9edf-47b5-85c2-d8ae657f0e7d Version: $LATEST
- `09:55:01` 12-25 22:12:43 REPORT 0s
- `09:55:01` 12-25 22:12:43 START RequestId: c925c3f4-ade3-4395-acb2-6deda4fb542b Version: $LATEST
- `09:55:01` 12-25 22:12:43 REPORT 0s
- `09:55:01` 12-25 22:12:43 START RequestId: fc0c1087-c575-4999-84cd-48be96562b21 Version: $LATEST
- `09:55:01` 12-25 22:12:43 REPORT 0s
- `09:55:01` 12-25 22:41:59 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
- `09:55:01` 12-25 22:41:59 START RequestId: 5aa45936-0f21-4848-907e-59414924c5d6 Version: $LATEST
- `09:55:01` 12-25 22:42:00 REPORT 0s
- `09:55:01` 12-25 22:42:06 START RequestId: faed1e1c-3ca2-4cb2-9d30-c670cc300394 Version: $LATEST
- `09:55:01` 12-25 22:42:07 REPORT 0s
- `09:55:01` 12-25 22:42:07 START RequestId: bc146a9d-c138-41f4-ae4d-64890a08d512 Version: $LATEST
- `09:55:01` 12-25 22:42:07 REPORT 0s
- `09:55:01` 12-25 22:42:07 START RequestId: b7e9e3b6-5fc7-4e30-8ee4-f82a6ed38e6a Version: $LATEST
- `09:55:01` 12-25 22:42:07 REPORT 0s
- `09:55:01` 12-25 22:49:02 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:fc2348b8d4a0f75c273c9907212cd70868f514887afdb6fb8263319a97734ebc
- `09:55:01` 12-25 22:49:03 START RequestId: f5c82622-900d-4342-923d-95199d7fe885 Version: $LATEST
- `09:55:01` 12-25 22:49:03 REPORT 0s
- `09:55:01` 12-25 22:49:13 START RequestId: d1af691c-c47d-4c09-a114-b216d5b08029 Version: $LATEST
- `09:55:01` 12-25 22:49:13 REPORT 0s
- `09:55:01` 12-25 22:49:13 START RequestId: c4d644ca-4da2-48fe-a411-419c58df21cf Version: $LATEST
- `09:55:01` 12-25 22:49:13 REPORT 0s
- `09:55:01` 12-25 22:49:13 START RequestId: befdcfca-c6b2-4167-b4f7-3b57dbabf982 Version: $LATEST
- `09:55:01` 12-25 22:49:13 REPORT 0s
## symdir error lines, Dec 25 10:00 - 14:00 UTC

- `09:55:05` x1 first 12-25 12:02: REPORT RequestId: a6691400-28ee-46f0-b0d1-59028368abb8	Duration: 148160.60 ms	Billed Duration: 148161 ms	Memory Size: 6144 MB	Max Memory Used: 6143 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5ac1-26c5da5c24d48264159612b8	SegmentId: 4eaf643aea18630e	Sampled: true
- `09:55:05` x1 first 12-25 12:03: REPORT RequestId: 79748d1a-8b61-4654-afbb-a623eb07b5fc	Duration: 151072.67 ms	Billed Duration: 151073 ms	Memory Size: 6144 MB	Max Memory Used: 6143 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5aee-14bc2b236782fa556456b64a	SegmentId: 94aa3fe528ebb86e	Sampled: true
- `09:55:05` x1 first 12-25 12:12: REPORT RequestId: 0d111d8c-b805-4dce-be7f-425a35169297	Duration: 132622.47 ms	Billed Duration: 132623 ms	Memory Size: 6144 MB	Max Memory Used: 6141 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5d1f-252f093067c2876223135adf	SegmentId: ca73db3f7ef374dc	Sampled: true
- `09:55:05` x1 first 12-25 12:12: REPORT RequestId: 75f1ecc8-dc8f-4887-a476-06a37902a418	Duration: 136302.92 ms	Billed Duration: 136303 ms	Memory Size: 6144 MB	Max Memory Used: 6141 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5d25-1bc9309e1761fada536770bd	SegmentId: 113d1a7e7f6934a2	Sampled: true
- `09:55:05` x1 first 12-25 12:14: REPORT RequestId: 6f6a631d-e000-4861-bd1a-1e31b191f6c5	Duration: 131418.97 ms	Billed Duration: 131419 ms	Memory Size: 6144 MB	Max Memory Used: 6142 MB	Status: error	Error Type: Runtime.OutOfMemory
- `09:55:05` x1 first 12-25 12:14: REPORT RequestId: b93dcc91-44c8-427e-8aef-14e656de8c29	Duration: 210212.99 ms	Billed Duration: 210213 ms	Memory Size: 6144 MB	Max Memory Used: 6141 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5d55-3ae285126f1b22170132cf05	SegmentId: 2f0fb4f646e7d967	Sampled: true
- `09:55:05` x1 first 12-25 12:16: REPORT RequestId: 4ce7c188-f91f-47a4-b4db-a8a1a09ef5d5	Duration: 139624.23 ms	Billed Duration: 139625 ms	Memory Size: 6144 MB	Max Memory Used: 6141 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5e1b-0ae0a0385f6f9375733e189f	SegmentId: 08bac4b003cc6b6e	Sampled: true
- `09:55:05` x1 first 12-25 12:20: REPORT RequestId: fc383d52-c8c6-471d-ab12-756c49a2d351	Duration: 211121.30 ms	Billed Duration: 211122 ms	Memory Size: 6144 MB	Max Memory Used: 6142 MB	Status: error	Error Type: Runtime.OutOfMemory | XRAY TraceId: 1-6b2e5e9e-5f019cf5232967d23a6d5eff	SegmentId: 444cea479726f8c0	Sampled: true
