# ops 7765 - fortress scheduled runs since Dec 9

**Status:** success  
**Duration:** 4.6s  
**Finished:** 2026-12-14T00:56:22+00:00  

## Data

| dlq | expr | input | last_update | log_lines | modified | name | reserved | retry | state | target | tz |
|---|---|---|---|---|---|---|---|---|---|---|---|
| null | cron(30 3 ? * TUE-SAT *) | {} |  |  | 2026-12-14 00:52:14.439000+00:00 | justhodl-fortress-daily |  | {"MaximumEventAgeInSeconds": 3600, "MaximumRetryAttempts": 2} | ENABLED | justhodl-fortress | UTC |
| null | cron(0 9 ? * SUN *) | {"mode": "backtest"} |  |  | 2026-09-01 12:19:43.475000+00:00 | justhodl-fortress-backtest-weekly |  | {"MaximumEventAgeInSeconds": 3600, "MaximumRetryAttempts": 1} | ENABLED | justhodl-fortress | UTC |
|  |  |  | Successful |  | 2026-12-14T00:52:07.000+0000 |  | null |  | Active |  |  |
|  |  |  |  | 31 |  |  |  |  |  |  |  |

## Log
## schedules

## invocations / errors / throttles by day (CloudWatch)

- `00:56:18` Invocations 2026-12-08 02:56 1.0
- `00:56:18` Invocations 2026-12-09 02:56 1.0
- `00:56:18` Invocations 2026-12-10 02:56 1.0
- `00:56:18` Invocations 2026-12-11 02:56 1.0
- `00:56:18` Invocations 2026-12-12 02:56 1.0
- `00:56:18` Invocations 2026-12-13 08:56 1.0
- `00:56:18` Invocations 2026-12-13 23:56 2.0
- `00:56:18` Errors 2026-12-08 02:56 0.0
- `00:56:18` Errors 2026-12-09 02:56 0.0
- `00:56:18` Errors 2026-12-10 02:56 0.0
- `00:56:18` Errors 2026-12-11 02:56 0.0
- `00:56:18` Errors 2026-12-12 02:56 0.0
- `00:56:18` Errors 2026-12-13 08:56 0.0
- `00:56:18` Errors 2026-12-13 23:56 1.0
- `00:56:18` Throttles 2026-12-08 02:56 0.0
- `00:56:18` Throttles 2026-12-09 02:56 0.0
- `00:56:18` Throttles 2026-12-10 02:56 0.0
- `00:56:18` Throttles 2026-12-11 02:56 0.0
- `00:56:18` Throttles 2026-12-12 02:56 0.0
- `00:56:18` Throttles 2026-12-13 08:56 0.0
- `00:56:18` Throttles 2026-12-13 23:56 0.0
- `00:56:19` Duration 2026-12-08 02:56 78070.7
- `00:56:19` Duration 2026-12-09 02:56 78956.4
- `00:56:19` Duration 2026-12-10 02:56 58756.6
- `00:56:19` Duration 2026-12-11 02:56 57272.7
- `00:56:19` Duration 2026-12-12 02:56 81789.1
- `00:56:19` Duration 2026-12-13 08:56 292181.9
- `00:56:19` Duration 2026-12-13 23:56 79187.0
## log lines Dec 9 onward (REPORT, ERROR, Traceback, wrote, timed out, skip)

- `00:56:19` 12-08 03:30:22 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:19` 12-08 03:30:22 START RequestId: 296b1779-b821-459f-b5ac-0d2dc0f6562f Version: $LATEST
- `00:56:19` 12-08 03:31:40 [fortress]   77.9s wrote data/fortress.json: scored=5150 tiers={'FORTRESS_COIL': 5, 'COILED': 86, 'ACCUMULATING': 464, 'WATCH': 1177, 'SCREENED': 3418} picks=60 etfs=8 industries=36 77.9s
- `00:56:19` 12-08 03:31:41 REPORT RequestId: 296b1779-b821-459f-b5ac-0d2dc0f6562f	Duration: 78070.72 ms	Billed Duration: 78608 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 537.05 ms	
XRAY TraceId: 1-6b1779ce-3dc0c2874825b3014891e6bd	SegmentId: d7ec1d5f800d24b3	Sampled:
- `00:56:19` 12-09 03:30:22 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:19` 12-09 03:30:22 START RequestId: 296b18cb-3821-459f-b5ac-0d2dc0f6562f Version: $LATEST
- `00:56:19` 12-09 03:31:41 [fortress]   78.8s wrote data/fortress.json: scored=5149 tiers={'FORTRESS_COIL': 8, 'COILED': 120, 'ACCUMULATING': 547, 'WATCH': 1167, 'SCREENED': 3307} picks=60 etfs=12 industries=36 78.8s
- `00:56:19` 12-09 03:31:41 REPORT RequestId: 296b18cb-3821-459f-b5ac-0d2dc0f6562f	Duration: 78956.37 ms	Billed Duration: 79509 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 552.46 ms	
XRAY TraceId: 1-6b18cb4e-3f7ffcb05aa7dd6f04766cb1	SegmentId: 038231ec7e83c900	Sampled:
- `00:56:20` 12-10 03:30:22 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:20` 12-10 03:30:22 START RequestId: 296b1a1c-b821-459f-b5ac-0d2dc0f6562f Version: $LATEST
- `00:56:20` 12-10 03:31:21 [fortress]   58.6s wrote data/fortress.json: scored=5150 tiers={'FORTRESS_COIL': 7, 'COILED': 104, 'ACCUMULATING': 542, 'WATCH': 1152, 'SCREENED': 3345} picks=60 etfs=12 industries=36 58.6s
- `00:56:20` 12-10 03:31:21 REPORT RequestId: 296b1a1c-b821-459f-b5ac-0d2dc0f6562f	Duration: 58756.58 ms	Billed Duration: 59185 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 427.53 ms	
XRAY TraceId: 1-6b1a1cce-125d299f6d612e2c2e5a17ed	SegmentId: 6e6b5e19ac53bb1e	Sampled:
- `00:56:20` 12-11 03:30:22 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:20` 12-11 03:30:22 START RequestId: 296b1b6e-3821-459f-b5ac-0d2dc0f6562f Version: $LATEST
- `00:56:20` 12-11 03:31:19 [fortress]   57.1s wrote data/fortress.json: scored=5150 tiers={'FORTRESS_COIL': 4, 'COILED': 74, 'ACCUMULATING': 442, 'WATCH': 1134, 'SCREENED': 3496} picks=60 etfs=10 industries=36 57.1s
- `00:56:20` 12-11 03:31:20 REPORT RequestId: 296b1b6e-3821-459f-b5ac-0d2dc0f6562f	Duration: 57272.73 ms	Billed Duration: 57695 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 421.66 ms	
XRAY TraceId: 1-6b1b6e4e-7516872f7f4b81332b202fb3	SegmentId: 913968bc49eab974	Sampled:
- `00:56:21` 12-12 03:30:22 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:21` 12-12 03:30:23 START RequestId: 296b1cbf-b821-459f-b5ac-0d2dc0f6562f Version: $LATEST
- `00:56:21` 12-12 03:31:44 [fortress]   81.6s wrote data/fortress.json: scored=5153 tiers={'FORTRESS_COIL': 17, 'COILED': 98, 'ACCUMULATING': 504, 'WATCH': 1164, 'SCREENED': 3370} picks=60 etfs=12 industries=36 81.6s
- `00:56:21` 12-12 03:31:44 REPORT RequestId: 296b1cbf-b821-459f-b5ac-0d2dc0f6562f	Duration: 81789.10 ms	Billed Duration: 82409 ms	Memory Size: 8192 MB	Max Memory Used: 600 MB	Init Duration: 619.08 ms	
XRAY TraceId: 1-6b1cbfce-186ecb030ed6c70b2bf0d88e	SegmentId: 2bebb4e52108fa83	Sampled:
- `00:56:21` 12-13 09:00:29 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:21` 12-13 09:00:30 START RequestId: 8f6b1e5e-90b1-4319-9d78-5489c7fc92f2 Version: $LATEST
- `00:56:21` 12-13 09:05:22 REPORT RequestId: 8f6b1e5e-90b1-4319-9d78-5489c7fc92f2	Duration: 292181.90 ms	Billed Duration: 292783 ms	Memory Size: 8192 MB	Max Memory Used: 1235 MB	Init Duration: 600.15 ms	
XRAY TraceId: 1-6b1e5ead-6cf2e8c31a023d8e6fe4bce9	SegmentId: 8b4679b5c9a96843	Sampl
- `00:56:21` 12-14 00:45:09 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:21` 12-14 00:45:09 START RequestId: 67c13d37-d21c-4835-a9ca-191ff7d7eb0f Version: $LATEST
- `00:56:21` 12-14 00:45:12 [ERROR] NameError: name 'spx' is not defined
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 3068, in lambda_handler
    F = load_feeds()
  File "/var/task/lambda_function.py", line 1219, in load_feeds
    len(res), len(F["f13"])
- `00:56:21` 12-14 00:45:12 REPORT RequestId: 67c13d37-d21c-4835-a9ca-191ff7d7eb0f	Duration: 2947.77 ms	Billed Duration: 3414 ms	Memory Size: 8192 MB	Max Memory Used: 274 MB	Init Duration: 465.92 ms	
XRAY TraceId: 1-6b1f3c15-1338346e5eeedf5e2119b2f6	SegmentId: 5d6b077f58f6aa71	Sampled: t
- `00:56:21` 12-14 00:52:08 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `00:56:21` 12-14 00:52:09 START RequestId: bf429c45-4b26-4654-b528-bdb976be0a7c Version: $LATEST
- `00:56:21` 12-14 00:53:28 [fortress]   79.0s wrote data/fortress.json: scored=5139 tiers={'FORTRESS_COIL': 12, 'COILED': 52, 'ACCUMULATING': 374, 'WATCH': 1161, 'SCREENED': 3540} picks=60 etfs=8 industries=36 79.0s
- `00:56:21` 12-14 00:53:28 REPORT RequestId: bf429c45-4b26-4654-b528-bdb976be0a7c	Duration: 79186.99 ms	Billed Duration: 79789 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 601.18 ms	
XRAY TraceId: 1-6b1f3db8-6128717062ce81753979aafd	SegmentId: a5217a32417d31b4	Sampled:
## polygon-full grouped sessions (newest)

- `00:56:22` 2026/2026-12-04.json.gz written 2026-12-05 02:29:56+00:00
- `00:56:22` 2026/2026-12-07.json.gz written 2026-12-08 02:29:55+00:00
- `00:56:22` 2026/2026-12-08.json.gz written 2026-12-09 02:29:56+00:00
- `00:56:22` 2026/2026-12-09.json.gz written 2026-12-10 02:29:56+00:00
- `00:56:22` 2026/2026-12-10.json.gz written 2026-12-11 02:29:56+00:00
- `00:56:22` 2026/2026-12-11.json.gz written 2026-12-12 02:29:56+00:00
## data/fortress.json versions

- `00:56:22` 2026-12-14 00:53:29+00:00 9388606 bytes
- `00:56:22` 2026-12-12 03:31:45+00:00 9163759 bytes
- `00:56:22` 2026-12-11 03:31:20+00:00 9199826 bytes
- `00:56:22` 2026-12-10 03:31:22+00:00 9299810 bytes
- `00:56:22` 2026-12-09 03:31:42+00:00 9297409 bytes
- `00:56:22` 2026-12-08 03:31:41+00:00 9284782 bytes
- `00:56:22` 2026-12-05 03:32:08+00:00 10066606 bytes
- `00:56:22` 2026-12-04 03:31:43+00:00 10034461 bytes
- `00:56:22` 2026-12-03 03:32:10+00:00 9930477 bytes
- `00:56:22` 2026-12-02 03:32:35+00:00 9939782 bytes
- `00:56:22` 2026-12-01 03:32:09+00:00 9924329 bytes
- `00:56:22` 2026-11-28 03:32:10+00:00 9958004 bytes
- `00:56:22` history data/fortress/history/2026-12-07.json.gz 2026-12-08 03:31:37+00:00
- `00:56:22` history data/fortress/history/2026-12-08.json.gz 2026-12-09 03:31:38+00:00
- `00:56:22` history data/fortress/history/2026-12-09.json.gz 2026-12-10 03:31:18+00:00
- `00:56:22` history data/fortress/history/2026-12-10.json.gz 2026-12-11 03:31:16+00:00
- `00:56:22` history data/fortress/history/2026-12-11.json.gz 2026-12-14 00:53:25+00:00
## governor / cadence notes

- `00:56:22` config/cadence-floor.json: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
- `00:56:22` governor/state.json: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
- `00:56:22` governor/holds.json: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
- `00:56:22` config/control.json: An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.
