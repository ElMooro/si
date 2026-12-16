# ops 8316 - symdir titles: why fred-titles.json stopped moving

**Status:** success  
**Duration:** 157.0s  
**Finished:** 2026-12-16T09:52:03+00:00  

## Data

| distinct_seen | gave_up_after_3 | ledger_entries | ledger_on_demand | ledger_titled | ledger_written | recent_symdir_like | todo_now | untitled_as_of | untitled_ids | untitled_written |
|---|---|---|---|---|---|---|---|---|---|---|
|  | 2 | 2351 | 1013 | 2349 | 2026-12-14 01:22:12+00:00 |  | 0 | 2026-12-16T05:42:08+00:00 | 1339 | 2026-12-16 05:42:09+00:00 |
| 3234 |  |  |  |  |  | 5 |  |  |  |  |

## Log
## ledger vs untitled list

- `09:49:27` todo sample: []
- `09:49:27` gave-up sample: [('BGCR', 'HTTP Error 400: Bad Request'), ('TGCR', 'HTTP Error 400: Bad Request')]
- `09:49:27` non-dict ledger entries: 0 []
## on-demand banked files near the last ledger write

- `09:49:27` on-demand banked in the last 5 days (64): [('2026-12-12 22:21:47+00:00', 'RGDPNALTA666NRUG.json'), ('2026-12-12 22:21:50+00:00', 'BSCURT02LUQ160S.json'), ('2026-12-12 22:22:50+00:00', 'RGDPNAMVA666NRUG.json'), ('2026-12-12 22:23:28+00:00', 'BSCURT02NLQ160S.json'), ('2026-12-12 22:24:17+00:00', 'BSCURT02PLQ160S.json'), ('2026-12-12 22:24:25+00:00', 'BSCURT02PTQ160S.json'), ('2026-12-12 22:24:29+00:00', 'RGDPNAPYA666NRUG.json'), ('2026-12-12 22:25:05+00:00', 'BSCURT02SEQ160S.json'), ('2026-12-12 22:25:13+00:00', 'RGDPNASGA666NRUG.json'), ('2026-12-12 22:25:20+00:00', 'BSCURT02SIQ160S.json'), ('2026-12-12 22:25:21+00:00', 'SVNPROINDMISMEI.json'), ('2026-12-12 22:25:24+00:00', 'BSCURT02SKQ160S.json'), ('2026-12-12 22:26:15+00:00', 'TURPROINDMISMEI.json'), ('2026-12-13 06:22:57+00:00', 'TROSEMPDSAMFRBDAL.json'), ('2026-12-14 01:22:00+00:00', 'TOTBORR.json'), ('2026-12-14 01:22:02+00:00', 'DISCBORR.json'), ('2026-12-14 01:22:09+00:00', 'TERAUCT.json'), ('2026-12-14 01:22:10+00:00', 'WTERAUC.json'), ('2026-12-14 01:22:12+00:00', 'TERMAUC.json'), ('2026-12-14 14:14:17+00:00', 'NGDPRSAXDCIDQ.json')]
## function + schedules

- `09:49:27` timeout 900 s, memory 6144 MB, last modified 2026-12-16T02:28:01.000+0000
- `09:49:27` reserved concurrency now: 30
- `09:49:28` event invoke config: An error occurred (ResourceNotFoundException) when calling the GetFunctionEventInvokeConfig operation: The function arn:
- `09:49:28` function DLQ: {"TargetArn": "arn:aws:sqs:us-east-1:857687956942:justhodl-dlq-default"}
- `09:49:28` justhodl-symdir-titles ENABLED cron(32 23 * * ? *) input={"mode":"titles"} retry={"MaximumEventAgeInSeconds": 900, "MaximumRetryAttempts": 1} dlq=null
- `09:49:28` justhodl-symdir-fredfresh ENABLED cron(31 23 * * ? *) input={"mode":"fredfresh","limit":400} retry={"MaximumEventAgeInSeconds": 900, "MaximumRetryAttempts": 1} dlq=null
- `09:49:28` justhodl-symdir-ustbank ENABLED cron(33 23 ? * MON-FRI *) input={"mode":"ustbank"} retry={"MaximumEventAgeInSeconds": 900, "MaximumRetryAttempts": 1} dlq=null
## metrics by hour, Dec 13 18:00 - now

- `09:49:28` Invocations: 12-13 22=12831, 12-13 23=2775, 12-14 00=1331, 12-14 01=1470, 12-14 22=276, 12-14 23=417, 12-15 00=43, 12-15 01=59, 12-15 22=1176, 12-15 23=1647, 12-16 00=4663, 12-16 01=1487
- `09:49:29` Errors: 12-13 21=5
- `09:49:29` Throttles: 12-15 19=4, 12-15 23=9058
- `09:49:29` AsyncEventsDropped: 12-15 23=3
- `09:49:29` AsyncEventsReceived: 12-13 23=2, 12-14 23=3, 12-15 23=3
## runs over 1 s around 23:31-23:35 UTC and 01:15-01:25 Dec 14

- `09:49:30` 12-13 23:35:42 REPORT RequestId: 4d469edc-4eea-4265-995c-ac49c419c278 Duration: 1597.41 ms Billed Duration: 1598 ms Memory Size: 6144 MB Max Memory Used: 2412 MB 
XRAY TraceId: 1-6b1f2bcd-1ba0da27225ca41b263fd518 SegmentId: 846a8457d18256a0 Samp
- `09:49:30` 12-13 23:36:10 REPORT RequestId: 9e6b1f2a-b4b5-4cd0-b5b1-cbc0e37c1f7d Duration: 272952.83 ms Billed Duration: 272953 ms Memory Size: 6144 MB Max Memory Used: 2402 MB 
XRAY TraceId: 1-6b1f2ad9-55ded13961ac654706c336c0 SegmentId: 79716d5e1c1577da
- `09:49:30` 12-13 23:48:04 REPORT RequestId: da63edb3-7ca3-4c4b-a369-b67e3e356eb8 Duration: 1935.17 ms Billed Duration: 1936 ms Memory Size: 6144 MB Max Memory Used: 2403 MB 
XRAY TraceId: 1-6b1f2eb2-5a8a05341809577323509053 SegmentId: 624f0131500e4b01 Samp
- `09:49:30` 12-13 23:48:05 REPORT RequestId: fe798095-24b3-4d86-b119-19cac5ebe487 Duration: 21848.99 ms Billed Duration: 21849 ms Memory Size: 6144 MB Max Memory Used: 2403 MB 
XRAY TraceId: 1-6b1f2e9f-28d2a682693b2af53a1b9268 SegmentId: 4e872ac9d53900c2 Sa
- `09:49:30` window 12-13 23:30-23:50: 848 REPORT lines
- `09:49:31` 12-14 23:34:37 REPORT RequestId: 9e6b207c-34b5-4cd0-b5b1-cbc0e37c1f7d Duration: 179807.15 ms Billed Duration: 179808 ms Memory Size: 6144 MB Max Memory Used: 2403 MB 
XRAY TraceId: 1-6b207c59-4f5de37332a873a85f7ab93a SegmentId: 2cdc1b2c278f8f46
- `09:49:31` window 12-14 23:30-23:50: 18 REPORT lines
- `09:49:31` window 12-15 23:30-23:50: 0 REPORT lines
- `09:49:32` 12-14 01:12:20 REPORT RequestId: cbe86e73-369b-4ef8-9b31-137900ffe97d Duration: 21803.21 ms Billed Duration: 21804 ms Memory Size: 6144 MB Max Memory Used: 2405 MB 
XRAY TraceId: 1-6b1f425e-56567a260702a942498e8966 SegmentId: c6d908f3e46b3626 Sa
- `09:49:32` 12-14 01:12:28 REPORT RequestId: 499c1c84-762f-4288-ab88-f756fbcc064e Duration: 21061.10 ms Billed Duration: 21062 ms Memory Size: 6144 MB Max Memory Used: 2402 MB 
XRAY TraceId: 1-6b1f4267-65cf32ac66e98e431759e2dc SegmentId: 5521af302c888386 Sa
- `09:49:32` 12-14 01:12:29 REPORT RequestId: fa8ef38b-98fa-4fd0-ad10-35b5104ba57c Duration: 21551.29 ms Billed Duration: 21552 ms Memory Size: 6144 MB Max Memory Used: 2403 MB 
XRAY TraceId: 1-6b1f4267-001b39624696fcf867080c34 SegmentId: c45df4be2238859f Sa
- `09:49:32` 12-14 01:12:29 REPORT RequestId: 33e45859-7272-4879-9384-18e21151700b Duration: 21439.47 ms Billed Duration: 21440 ms Memory Size: 6144 MB Max Memory Used: 2403 MB 
XRAY TraceId: 1-6b1f4267-14ad154f62240a377dc568b3 SegmentId: cb3c963ed8117c70 Sa
- `09:49:32` 12-14 01:12:34 REPORT RequestId: d1aebc4d-5a99-4bde-9dc3-d00953948931 Duration: 2708.86 ms Billed Duration: 2709 ms Memory Size: 6144 MB Max Memory Used: 2403 MB 
XRAY TraceId: 1-6b1f4280-2e360a7004c162fa2185dad3 SegmentId: db0b9035146f7b2f Samp
- `09:49:32` 12-14 01:14:46 REPORT RequestId: 3156e958-cd2f-4162-93ba-eb6a5b5674a4 Duration: 1565.42 ms Billed Duration: 1566 ms Memory Size: 6144 MB Max Memory Used: 2520 MB 
XRAY TraceId: 1-6b1f4305-4f5dd7b325a6e5d22f323857 SegmentId: a74d24e3ff192a62 Samp
- `09:49:32` 12-14 01:15:04 REPORT RequestId: 317683ad-e8a2-4ca6-a748-1861d7a6f16c Duration: 1523.81 ms Billed Duration: 1524 ms Memory Size: 6144 MB Max Memory Used: 2405 MB 
XRAY TraceId: 1-6b1f4317-103389d5544586e05ea65eeb SegmentId: 9545f5beff2bcf52 Samp
- `09:49:32` 12-14 01:15:44 REPORT RequestId: d6434d90-9b81-443b-b0d2-4cf5b86d6623 Duration: 23969.87 ms Billed Duration: 23970 ms Memory Size: 6144 MB Max Memory Used: 2521 MB 
XRAY TraceId: 1-6b1f4328-67477c585f3297d449591f29 SegmentId: 1a410401d801895d Sa
- `09:49:32` 12-14 01:15:44 REPORT RequestId: 66977aa7-b5cb-4e4a-b020-6a503594d0d3 Duration: 24243.89 ms Billed Duration: 24244 ms Memory Size: 6144 MB Max Memory Used: 2521 MB 
XRAY TraceId: 1-6b1f4328-55972049710794ad21a3e99e SegmentId: ef32ff5ff44326f1 Sa
- `09:49:32` 12-14 01:16:00 REPORT RequestId: bfb6b721-8b42-4df3-b535-a58fcf299d06 Duration: 20446.10 ms Billed Duration: 20447 ms Memory Size: 6144 MB Max Memory Used: 2412 MB 
XRAY TraceId: 1-6b1f433c-61d73d2f24c2bdf015debaa5 SegmentId: e7197e8a2c3568a0 Sa
- `09:49:32` 12-14 01:21:59 REPORT RequestId: e71d5008-b20e-4391-ad09-f39605489dc2 Duration: 1236.96 ms Billed Duration: 1237 ms Memory Size: 6144 MB Max Memory Used: 2521 MB 
XRAY TraceId: 1-6b1f44b6-318d607d0ce50b9e31fcd4db SegmentId: c2177565a139f765 Samp
- `09:49:32` 12-14 01:22:01 REPORT RequestId: a0483546-fa26-4249-80f2-7f19650df2dc Duration: 1145.40 ms Billed Duration: 1146 ms Memory Size: 6144 MB Max Memory Used: 2521 MB 
XRAY TraceId: 1-6b1f44b8-5f19055e32e9994c55ae3b51 SegmentId: b0756dc5b8847f30 Samp
- `09:49:32` 12-14 01:22:09 REPORT RequestId: fc30a1d1-34ef-47bd-9093-f05a298e75e5 Duration: 1092.54 ms Billed Duration: 1093 ms Memory Size: 6144 MB Max Memory Used: 2521 MB 
XRAY TraceId: 1-6b1f44c0-64e416e2600e7f5474dddd81 SegmentId: 11a3e6b72d1db714 Samp
- `09:49:32` 12-14 01:22:11 REPORT RequestId: 6ff96625-e1c4-4b4f-b4c9-058943223664 Duration: 1329.73 ms Billed Duration: 1330 ms Memory Size: 6144 MB Max Memory Used: 2521 MB 
XRAY TraceId: 1-6b1f44c2-5033cfd32bb8169d4024581e SegmentId: fff8bc30639fe72a Samp
- `09:49:32` window 12-14 01:10-01:25: 229 REPORT lines
## dead-letter queue peek (symdir only)

- `09:49:33` queue: {"ApproximateNumberOfMessages": "3234", "MessageRetentionPeriod": "1209600"}
- `09:52:03` 12-15 22:52:50 291058ee attrs={"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "006b21c4-90ee-493b-a123-a23e93a476ae"} body={"mode":"polygon-append"}
- `09:52:03` 12-15 23:31:37 4188876c attrs={"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "9e6b21cd-b4b5-4cd0-b5b1-cbc0e37c1f7d"} body={"mode":"fredfresh","limit":400}
- `09:52:03` 12-15 23:32:47 537492e4 attrs={"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "8e6b21cd-f0ee-4cab-8d11-89f4882fd625"} body={"mode":"titles"}
- `09:52:03` 12-15 23:33:50 edcebf78 attrs={"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "a96b21ce-2ce7-44c4-b4e4-19795f0dda57"} body={"mode":"ustbank"}
- `09:52:03` 12-16 02:30:02 8e999492 attrs={"ErrorMessage": "Function not invoked. Function isconfigured with zero reserved concurrent executions", "RequestID": "ba6b21f7-a8f0-42dd-a454-3004d1e511ea"} body={"mode": "refresh", "fanout": 4}
