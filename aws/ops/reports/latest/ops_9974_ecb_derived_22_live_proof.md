# ops 9974 - ecb-derived 2.2 live proof

**Status:** success  
**Duration:** 622.6s  
**Finished:** 2026-12-17T17:28:03+00:00  

## Data

| code_sha | last_modified | timeout |
|---|---|---|
| mm1+nU8k2sYq | 2026-12-17T17:16:21.000+0000 | 900 |

## Log
- `17:17:40` before: 2026-12-17 15:43:52+00:00
- `17:28:02` after: 2026-12-17 17:27:53+00:00 (622 s)
- `17:28:02` ✅ rewritten: generated_at 2026-12-17T17:19:21.025904+00:00 duration_s 511.3 n_flashing 4 indicators 17
- `17:28:02` headline: 4 ECB-derived dump signal(s) active: bls_credit_standards, usd_funding_stress_composite, euribor_ois_stress, country_unemployment
- `17:28:03`   17:17:40 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `17:28:03`   17:17:41 START RequestId: 366eb1b1-bbb6-431a-b103-6f97f3348e4a Version: $LATEST
- `17:28:03`   17:18:30 [ecb-derived] ICP/M.U2.N.000000.4.ANR err: The read operation timed out
- `17:28:03`   17:18:38 [ecb-derived] BLS/Q.U2.ALL.O.E.Z.B3.ST.S.WFNET err: The read operation timed out
- `17:28:03`   17:19:21 [ecb-derived] SPF/Q.U2.HICP.POINT.LT.Q.AVG err: The read operation timed out
- `17:28:03`   17:19:21 [ecb-derived] prefetch 23/26 series side by side
- `17:28:03`   17:20:13 [ecb-derived] SPF/Q.U2.HICP.POINT.LT.Q.AVG err: The read operation timed out
- `17:28:03`   17:21:27 [ecb-derived] multi TGB/M.DE+IT+ES+FR+NL+GR+PT+AT+BE+FI+IE+LU.N.A094T.U2.EUR.E err: The read operation timed out
- `17:28:03`   17:23:17 [ecb-derived] STS/M.I9.Y.PROD.NS0010.4.000 err: The read operation timed out
- `17:28:03`   17:23:57 [ecb-derived] STS/M.I8.Y.PROD.NS0010.4.000 err: The read operation timed out
- `17:28:03`   17:24:16 [ecb-derived] STS/M.U2.Y.PROD.NS0010.4.000 err: HTTP Error 404: Not Found
- `17:28:03`   17:25:05 [ecb-derived] LFSI/M.DE.S.UNEHRT.TOTAL0.15_74.T err: The read operation timed out
- `17:28:03`   17:25:46 [ecb-derived] LFSI/M.FR.S.UNEHRT.TOTAL0.15_74.T err: The read operation timed out
- `17:28:03`   17:26:26 [ecb-derived] LFSI/M.IT.S.UNEHRT.TOTAL0.15_74.T err: The read operation timed out
- `17:28:03`   17:27:43 [ecb-derived] BLS/Q.U2.ALL.O.E.Z.B3.ST.S.WFNET err: The read operation timed out
- `17:28:03`   17:27:52 [ecb-derived] flashing=['bls_credit_standards', 'usd_funding_stress_composite', 'euribor_ois_stress', 'country_unemployment'] in 511.3s
- `17:28:03`   17:27:52 END RequestId: 366eb1b1-bbb6-431a-b103-6f97f3348e4a
- `17:28:03`   17:27:52 REPORT RequestId: 366eb1b1-bbb6-431a-b103-6f97f3348e4a	Duration: 611021.07 ms	Billed Duration: 611562 ms	Memory Size: 512 MB	Max Memory Used: 127 MB	Init Duration: 540.68 ms	
XRAY TraceId: 1-6b241934-36b5635b53b43c811b236b36	SegmentId: 35fd
