# ops 7966 - justhodl-imf-full weekly timeout diagnosis

**Status:** success  
**Duration:** 50.4s  
**Finished:** 2026-12-15T09:48:56+00:00  

## Data

| all_gb | as_of | env_keys | failures | have | lease_until | memory | modified | non_vintage | nv_gb | phase | queue | timeout | universe | vintages | written |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  | S3_BUCKET |  |  |  | 1024 | 2026-11-03T05:54:12.000+0000 |  |  |  |  | 850 |  |  |  |
|  | 2026-12-07T11:25:20+00:00 |  | 3 | 234 | 1797250247.491164 |  |  |  |  | DRAIN | 1 |  | 234 | 126 | 2026-12-14 11:56:48+00:00 |
| 38.65 |  |  |  |  |  |  |  | 108 | 24.17 |  |  |  |  |  |  |

## Log
## config

- `09:48:06` no event invoke config: An error occurred (ResourceNotFoundException) when calling the GetFunctionEventInvokeConfig operation: The function arn:
## manifest

- `09:48:06` written 2026-12-07 11:25:21+00:00: {
 "as_of": "2026-12-07T11:25:20+00:00",
 "engine": "justhodl-imf-full",
 "version": "1.0.0",
 "flows_catalog": 233,
 "flows_banked": 233,
 "vintages_banked": 125,
 "gb": 37.91,
 "obs_hint": 359435745,
 "lastN_partial": 0,
 "queue_left": 0,
 "failures": 3,
 "phase": "COMPLETE",
 "note": "complete IMF SDMX-2.1 warehouse on api.imf.org (legacy host DNS-dead): every dataflow verbatim, vintage snapshots retained, daily rediscovery + weekly non-vintage redrain"
}
## state

- `09:48:06` last_discover {"at": "2026-12-14T11:25:20+00:00", "flows": 234, "queued_new": 2} catalog /dataflow/all
- `09:48:06` queue head 25: [["IMTS_2026_MAY_VINTAGE", 3]]
- `09:48:06` head IMTS_2026_MAY_VINTAGE have=null
- `09:48:06` failures: {"_discover": {"err": "catalog parse yielded 0 flows"}, "IMTS_2025_DEC_VINTAGE": {"err": "lastN IncompleteRead: IncompleteRead(147456 bytes read)", "tries": 1}, "IMTS": {"err": "lastN IncompleteRead: IncompleteRead(425984 bytes read)", "tries": 2}}
- `09:48:06` big GFS_SOO                                    4882.8 MB raw    68.3 MB gz mode=full vint=False at=2026-08-25T00:14:07+00:00
- `09:48:06` big PIP                                        3414.5 MB raw   102.0 MB gz mode=full vint=False at=2026-10-26T11:54:09+00:00
- `09:48:06` big GFS_COFOG                                  2958.2 MB raw    33.4 MB gz mode=full vint=False at=2026-08-25T00:03:02+00:00
- `09:48:06` big GFS_BS                                     2293.6 MB raw    27.1 MB gz mode=full vint=False at=2026-08-24T23:59:35+00:00
- `09:48:06` big BOP                                        1866.1 MB raw    92.8 MB gz mode=full vint=False at=2026-08-24T23:32:25+00:00
- `09:48:06` big BOP_2026_APR_VINTAGE                       1841.5 MB raw    91.8 MB gz mode=full vint=True at=2026-08-24T23:36:10+00:00
- `09:48:06` big BOP_2026_FEB_VINTAGE                       1829.8 MB raw    91.2 MB gz mode=full vint=True at=2026-08-24T23:39:43+00:00
- `09:48:06` big BOP_2026_JAN_VINTAGE                       1828.6 MB raw    91.2 MB gz mode=full vint=True at=2026-08-24T23:43:09+00:00
- `09:48:06` big GFS_SFCP                                   1171.8 MB raw    12.1 MB gz mode=full vint=False at=2026-08-25T00:04:30+00:00
- `09:48:06` big GFS_SSUC                                    798.9 MB raw    12.5 MB gz mode=full vint=False at=2026-08-25T00:15:09+00:00
- `09:48:06` big DIP_2025_DECEMBER_VINTAGE                   741.0 MB raw    38.0 MB gz mode=full vint=True at=2026-12-14T11:27:35+00:00
- `09:48:06` big DIP                                         741.0 MB raw    38.0 MB gz mode=full vint=False at=2026-08-24T23:50:34+00:00
- `09:48:06` big FSI_COUNTRY_METADATA_TABLE_2                689.9 MB raw     8.4 MB gz mode=full vint=False at=2026-08-24T23:57:15+00:00
- `09:48:06` big IIP                                         488.0 MB raw    19.3 MB gz mode=full vint=False at=2026-08-25T00:17:42+00:00
- `09:48:06` big CPI_2026_JAN_VINTAGE                        485.7 MB raw    46.2 MB gz mode=full vint=True at=2026-08-24T23:46:30+00:00
- `09:48:06` big IIP_2026_APR_VINTAGE                        478.6 MB raw    19.0 MB gz mode=full vint=True at=2026-08-25T00:19:03+00:00
- `09:48:06` big CPI_2026_FEB_VINTAGE                        475.2 MB raw    45.4 MB gz mode=full vint=True at=2026-08-24T23:45:42+00:00
- `09:48:06` big IIP_2026_FEB_VINTAGE                        470.6 MB raw    18.8 MB gz mode=full vint=True at=2026-08-25T00:19:59+00:00
- `09:48:06` big IIP_2026_JAN_VINTAGE                        470.1 MB raw    18.8 MB gz mode=full vint=True at=2026-08-25T00:20:56+00:00
- `09:48:06` big CPI_2026_APR_VINTAGE                        455.2 MB raw    41.4 MB gz mode=full vint=True at=2026-08-24T23:44:55+00:00
- `09:48:06` big CPI                                         451.7 MB raw    41.2 MB gz mode=full vint=False at=2026-08-24T23:44:12+00:00
- `09:48:06` big MFS_NSRF                                    368.2 MB raw    35.1 MB gz mode=full vint=False at=2026-08-25T06:06:59+00:00
- `09:48:06` big FA                                          340.6 MB raw    35.5 MB gz mode=full vint=False at=2026-08-24T23:53:38+00:00
- `09:48:06` big FA_2026_APR_VINTAGE                         339.4 MB raw    35.4 MB gz mode=full vint=True at=2026-08-24T23:54:34+00:00
- `09:48:06` big FA_2026_FEB_VINTAGE                         338.7 MB raw    35.3 MB gz mode=full vint=True at=2026-08-24T23:55:22+00:00
- `09:48:06` most recent 60 drains (gap s = time since previous drain):
- `09:48:06` 2026-08-25T11:25:40+00:00 PI_WCA_2026_APR_VINTAGE                    0.0MB gap=1
- `09:48:06` 2026-08-25T11:25:41+00:00 PI_WCA_2026_FEB_VINTAGE                    0.0MB gap=1
- `09:48:06` 2026-08-25T11:25:42+00:00 PI_WCA_2026_JAN_VINTAGE                    0.0MB gap=1
- `09:48:06` 2026-08-25T11:25:43+00:00 PI_WCA_2026_MAY_VINTAGE                    0.2MB gap=1
- `09:48:06` 2026-08-25T11:25:45+00:00 PPI                                       12.0MB gap=2
- `09:48:06` 2026-08-25T11:25:49+00:00 PPI_2026_APR_VINTAGE                      17.0MB gap=4
- `09:48:06` 2026-08-25T11:25:52+00:00 PPI_2026_FEB_VINTAGE                      16.9MB gap=3
- `09:48:06` 2026-08-25T11:25:55+00:00 PPI_2026_JAN_VINTAGE                      16.9MB gap=3
- `09:48:06` 2026-08-25T11:25:58+00:00 PPI_2026_MAY_VINTAGE                      17.1MB gap=3
- `09:48:06` 2026-08-25T11:26:02+00:00 PSBS                                      15.9MB gap=4
- `09:48:06` 2026-08-25T11:26:03+00:00 QGDP_WCA                                   1.2MB gap=1
- `09:48:06` 2026-08-25T11:26:04+00:00 QGDP_WCA_2026_APR_VINTAGE                  0.0MB gap=1
- `09:48:06` 2026-08-25T11:26:04+00:00 QGDP_WCA_2026_FEB_VINTAGE                  0.0MB gap=0
- `09:48:06` 2026-08-25T11:26:05+00:00 QGDP_WCA_2026_JAN_VINTAGE                  0.0MB gap=1
- `09:48:06` 2026-08-25T11:26:06+00:00 QGDP_WCA_2026_MAY_VINTAGE                  1.4MB gap=1
- `09:48:06` 2026-08-25T11:26:21+00:00 QGFS                                      91.7MB gap=15
- `09:48:06` 2026-08-25T11:26:22+00:00 QGFS_2026_APR_VINTAGE                      0.0MB gap=1
- `09:48:06` 2026-08-25T11:26:23+00:00 QGFS_2026_FEB_VINTAGE                      0.0MB gap=1
- `09:48:06` 2026-08-25T11:26:23+00:00 QGFS_2026_JAN_VINTAGE                      0.0MB gap=0
- `09:48:06` 2026-08-25T11:26:36+00:00 QGFS_2026_MAY_VINTAGE                     91.1MB gap=13
- `09:48:06` 2026-08-25T11:26:52+00:00 QNEA                                      79.9MB gap=16
- `09:48:06` 2026-08-25T11:27:03+00:00 QNEA_2026_APR_VINTAGE                     78.8MB gap=11
- `09:48:06` 2026-08-25T11:27:17+00:00 QNEA_2026_FEB_VINTAGE                     78.4MB gap=14
- `09:48:06` 2026-08-25T11:27:29+00:00 QNEA_2026_JAN_VINTAGE                     78.4MB gap=12
- `09:48:06` 2026-08-25T11:27:29+00:00 QNEA_2026_MAY_VINTAGE                      0.0MB gap=0
- `09:48:06` 2026-08-25T11:27:31+00:00 RE                                         3.8MB gap=2
- `09:48:06` 2026-08-25T11:27:33+00:00 RSUI                                       5.5MB gap=2
- `09:48:06` 2026-08-25T11:27:35+00:00 SDG                                        5.4MB gap=2
- `09:48:06` 2026-08-25T11:27:40+00:00 SPE                                       20.4MB gap=5
- `09:48:06` 2026-08-25T11:27:44+00:00 SPE_2026_APR_VINTAGE                      20.2MB gap=4
- `09:48:06` 2026-08-25T11:27:49+00:00 SPE_2026_FEB_VINTAGE                      20.0MB gap=5
- `09:48:06` 2026-08-25T11:27:53+00:00 SPE_2026_JAN_VINTAGE                      20.0MB gap=4
- `09:48:06` 2026-08-25T11:27:54+00:00 SPE_2026_MAY_VINTAGE                       0.0MB gap=1
- `09:48:06` 2026-08-25T11:27:56+00:00 SRD                                        8.9MB gap=2
- `09:48:06` 2026-08-25T11:34:02+00:00 TAXFIT                                   256.8MB gap=366
- `09:48:06` 2026-08-25T11:34:38+00:00 TEG                                      107.4MB gap=36
- `09:48:06` 2026-08-25T11:34:56+00:00 UNFCCC                                   109.2MB gap=18
- `09:48:06` 2026-08-25T11:35:00+00:00 WEO                                       23.1MB gap=4
- `09:48:06` 2026-08-25T11:35:09+00:00 WEO_2025_OCT_VINTAGE                      22.0MB gap=9
- `09:48:06` 2026-08-25T11:35:11+00:00 WHDREO                                     0.9MB gap=2
- `09:48:06` 2026-08-25T11:35:12+00:00 WHDREO_2025_OCT_VINTAGE                    0.8MB gap=1
- `09:48:06` 2026-08-25T11:35:13+00:00 WORLD                                      6.4MB gap=1
- `09:48:06` 2026-08-25T11:35:14+00:00 WPCPER                                     0.5MB gap=1
- `09:48:06` 2026-08-25T11:35:19+00:00 WPFXI                                     18.5MB gap=5
- `09:48:06` 2026-10-12T13:27:47+00:00 CSR                                       13.2MB gap=4153948
- `09:48:06` 2026-10-26T11:54:09+00:00 PIP                                     3414.5MB gap=1203982
- `09:48:06` 2026-11-09T11:25:29+00:00 WEO_2026_APR_VINTAGE                      23.1MB gap=1207880
- `09:48:06` 2026-11-09T11:25:30+00:00 AFRREO_2026_APR_VINTAGE                    3.4MB gap=1
- `09:48:06` 2026-11-09T11:51:06+00:00 MFS_FMP_2026_AUGUST_VINTAGE                4.4MB gap=1536
- `09:48:06` 2026-11-09T11:51:08+00:00 MFS_FMP_2026_JULY_VINTAGE                  4.4MB gap=2
- `09:48:06` 2026-11-09T11:51:09+00:00 MFS_FMP_2026_JUNE_VINTAGE                  4.4MB gap=1
- `09:48:06` 2026-11-09T11:51:11+00:00 MFS_FMP_2026_MAR_VINTAGE                   4.4MB gap=2
- `09:48:06` 2026-11-09T11:51:13+00:00 MFS_FMP_2026_SEPTEMBER_VINTAGE             4.5MB gap=2
- `09:48:06` 2026-11-09T11:51:14+00:00 WPAIAX                                     1.1MB gap=1
- `09:48:06` 2026-11-23T11:26:15+00:00 AI_HUB_AI_ADOPTION                       156.2MB gap=1208101
- `09:48:06` 2026-11-23T11:26:18+00:00 AI_HUB_AI_INFRASTRUCTURE                  15.9MB gap=3
- `09:48:06` 2026-11-23T11:26:19+00:00 AI_HUB_AI_INVESTMENT                       0.0MB gap=1
- `09:48:06` 2026-11-23T11:26:22+00:00 AI_HUB_AI_JOBS                            11.5MB gap=3
- `09:48:06` 2026-11-23T11:26:26+00:00 BOP_AGG_2025_NOVEMBER_VINTAGE             19.4MB gap=4
- `09:48:06` 2026-12-14T11:27:35+00:00 DIP_2025_DECEMBER_VINTAGE                741.0MB gap=1814469
- `09:48:06` drains by day: {"2026-08-24": 72, "2026-08-25": 146, "2026-10-12": 1, "2026-10-26": 1, "2026-11-09": 8, "2026-11-23": 5, "2026-12-14": 1}
## REPORT lines 21 days

- `09:48:08` 11-30 11:39:29 dur=850000.00ms timeout
- `09:48:08` 11-30 11:54:42 dur=850000.00ms timeout
- `09:48:08` 11-30 12:10:40 dur=850000.00ms timeout
- `09:48:09` 12-07 11:25:20 dur=887.80ms ok
- `09:48:10` 12-14 11:39:29 dur=850000.00ms timeout
- `09:48:10` 12-14 11:54:33 dur=850000.00ms timeout
- `09:48:10` 12-14 12:10:57 dur=850000.00ms timeout
## timed stream of queue head (45 s cap)

- `09:48:13` IMTS_2026_MAY_VINTAGE status 200 headers {'Content-Length': None, 'Content-Type': 'application/xml', 'Transfer-Encoding': 'chunked', 'Content-Encoding': None}
- `09:48:56` IMTS_2026_MAY_VINTAGE first_byte 3.6s read 59.8 MB in 45.2s = 1.32 MB/s (done=False)
