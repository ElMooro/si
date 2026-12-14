# ops 7762 - earnings calendar with S&P 500 members

**Status:** success  
**Duration:** 6.3s  
**Finished:** 2026-12-14T00:35:10+00:00  

## Data

| beat_league | earnings_seconds | function_error | generated | n_sp500 | n_upcoming | reporters | v | window |
|---|---|---|---|---|---|---|---|---|
|  | 6.0 | None |  |  |  |  |  |  |
| 250 |  |  | 2026-12-14T00:35:04.694034+00:00 | 13 | 316 | 2427 | 1.3.0 | 2026-12-14..2026-12-27 |

## Log
- `00:35:03` ✅ justhodl-earnings carries isinstance(mem, dict)
- `00:35:09` START RequestId: aa6ede8d-6383-4f37-bae3-aa37dcb0898b Version: $LATEST
- `00:35:09` [fmp-bankfirst] earning-call-transcript: 25 consecutive misses - live for the rest of this invocation
- `00:35:09` END RequestId: aa6ede8d-6383-4f37-bae3-aa37dcb0898b
- `00:35:09` REPORT RequestId: aa6ede8d-6383-4f37-bae3-aa37dcb0898b	Duration: 5212.01 ms	Billed Duration: 5722 ms	Memory Size: 512 MB	Max Memory Used: 105 MB	Init Duration: 509.52 ms	
- `00:35:09` XRAY TraceId: 1-6b1f39b7-26858e867a3df49c25edf46d	SegmentId: 99319c0b91f9829d	Sampled: true	
- `00:35:10` 2026-12-17 MU AMC sp500=True mcap_b=858.86 eps_e=38.29
- `00:35:10` 2026-12-14 ORCL AMC sp500=True mcap_b=302.22 eps_e=1.89
- `00:35:10` 2026-12-17 ACN BMO sp500=True mcap_b=141.14 eps_e=3.94
- `00:35:10` 2026-12-17 CTAS BMO sp500=True mcap_b=88.58 eps_e=1.37
- `00:35:10` 2026-12-17 NKE AMC sp500=True mcap_b=50.74 eps_e=0.3854
- `00:35:10` 2026-12-18 CCL BMO sp500=True mcap_b=39.61 eps_e=0.2214
- `00:35:10` 2026-12-22 PAYX BMO sp500=True mcap_b=39.38 eps_e=1.27
- `00:35:10` 2026-12-18 DRI BMO sp500=True mcap_b=26.24 eps_e=2.26
- `00:35:10` 2026-12-16 JBL BMO sp500=True mcap_b=23.99 eps_e=4.05
- `00:35:10` 2026-12-15 NDSN AMC sp500=True mcap_b=18.16 eps_e=3.46
- `00:35:10` 2026-12-16 LEN AMC sp500=True mcap_b=18.06 eps_e=1.42
- `00:35:10` 2026-12-17 GIS BMO sp500=True mcap_b=16.86 eps_e=0.936
- `00:35:10` 2026-12-17 FDS BMO sp500=True mcap_b=10.86 eps_e=5.01
- `00:35:10` 2026-12-15 HEI AMC sp500=False mcap_b=50.7 eps_e=1.65
- `00:35:10` 2026-12-16 TTC BMO sp500=False mcap_b=9.65 eps_e=0.977
- `00:35:10` by day: {"2026-12-14": 144, "2026-12-15": 19, "2026-12-16": 28, "2026-12-17": 52, "2026-12-18": 19, "2026-12-21": 15, "2026-12-22": 20, "2026-12-23": 13, "2026-12-24": 3, "2026-12-25": 3}
- `00:35:10` ✅ 13 S&P 500 members among them
- `00:35:10` ✅ earnings.json lists 316 upcoming reporters
