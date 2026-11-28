# 7013 - what a stranger can read outside the published data (read-only survey)

**Status:** success  
**Duration:** 76.3s  
**Finished:** 2026-11-28T16:28:03+00:00  

## Data

| asked_outside | folders_readable | folders_with_a_marker | keys_counted | readable_from_outside | secret_shaped | stopped | top_folders |
|---|---|---|---|---|---|---|---|
| 160 | 161 | 3 | 80383 | 35708 | 1 |  | 83 |

## Log
- `16:26:47` refuses outsiders: Audit20260909PrivatePersonalArtifacts, 128 patterns
- `16:26:47` refuses outsiders: Audit20260909ImmutableOriginalBackups, 1 patterns
- `16:26:47` refuses outsiders: RequireIdentityForFactoryEvidence, 3 patterns
- `16:26:47` refuses outsiders: JustHodlRetiredRetailOperational20260920, 12 patterns
- `16:26:47` public-read patterns: 40 (28 whole folders; and *.json, *.html anywhere) | patterns refused to outsiders: 144
## 1. Top-level folders

- `16:26:47` 83 top-level folders, 42 keys in the bucket's root | published as whole folders: 28 (_health/ analytics/ archive/ bot/ cot/ data/ divergence/ edgar-insiders/ equity-critique/ equity-prewarm/ equity-research-history/ equity-research/ etf-flows/ intel/ investor-debate/ khalid/ learning/ macro/ opportunities/ portfolio/ regime/ reports/ risk/ screener/ secretary/ sentiment/ stock/ tools/)
- `16:26:47` the others (55): 13f-cache/ 13f/ _audit/ _ops/ air/ asia/ audit-private/ aws/ backtest/ backups/ base-rates/ boom/ calibration/ cb-cache/ chokepoint/ config/ credit/ damodaran/ data-census/ deploy/ discovery/ domain-barometers/ errors/ estimate-revisions/ etf-constituents-v2/ etf-constituents/ factory/ flow-anomalies/ foreign-flows/ geo/ history/ index/ investor-analysis/ js/ lake/ llm-cache/ macro-attribution/ ops/ pboc/ plumbing-composite/ readthrough/ sec-datasets/ sec-filings-cache/ sec/ signals/ spx-beaters/ spx-ma/ state/ stock-ai/ stock-analysis/ symbol-resolver/ system-events/ telegram/ transcripts/ valuations-archive/
- `16:27:08` listed with 152 requests in 22 s
## 2. What a stranger can read, by folder (outside data/)

- `16:27:08` keys counted: 80383 | readable from outside: 35708 in 161 folders (2.1 GB) | matched a public pattern but refused to outsiders by another statement: 13852
## 3. Asked from outside, and read from inside for the shape of what should not be public

- `16:28:03` asked for 160 keys from outside without credentials: {206: 160}
- `16:28:03` folders the policy calls public but the bucket refused from outside: none
## 4. Folders a stranger can read where a file carries the shape of a secret or of personal data

- `16:28:03` (a folder is named, never a key or what was found in it; counts are over the first 64 KB of up to 3 files a folder)
- `16:28:03` SECRET-SHAPED backups/                                            2 readable (by .json / .html) | files read 2 | a field named key / token / secret / password with a value x1
- `16:28:03` personal      (root) index.html                                   1 readable (by .json / .html) | files read 1 | address x1
- `16:28:03` infrastructure _audit/                                             2 readable (by .json / .html) | files read 2 | iam role or policy x5
## 5. The other folders a stranger can read (no such shape in the files read)

- `16:28:03` lake/crypto-intel/                               10324 readable of   10324,      4.8 MB (by suffix) | .json 10324 | e.g. 1523.json; 1524.json
- `16:28:03` equity-research/                                  6000 readable of    6000+,    766.7 MB (whole folder) | .json 3689, .t.json 335, .hk.json 289 | e.g. 000001.SZ.json; 000016.SZ.json
- `16:28:03` edgar-insiders/                                   4954 readable of    4954,     12.0 MB (whole folder) | .json 4954 | e.g. A.json; AA.json
- `16:28:03` archive/repo/                                     3867 readable of    3867+,    198.1 MB (whole folder) | .json 3867 | e.g. 0655.json; 0701.json
- `16:28:03` llm-cache/                                        2500 readable of    2500,     15.3 MB (by suffix) | .json 2500 | e.g. 00093e669b16010497e25524e5e#aec583295a325fa91dad961d9091.json; 000c92ea7e#bf085bb59c0153e3cd448a5c0b3e8d21ab6f02d952be0.json
- `16:28:03` archive/intelligence/                             2127 readable of    2127+,     10.8 MB (whole folder) | .json 2127 | e.g. 0815.json; 1205.json
- `16:28:03` errors/justhodl-miss-calibrator/                  2051 readable of    2051,      3.1 MB (by suffix) | .json 2051 | e.g. 2026-10-12T09-16-02+00-00.json; 2026-10-12T09-19-35+00-00.json
- `16:28:03` index/eurostat/                                   1272 readable of    2544,     34.0 MB (by suffix) | .blocks.json 1271, .jsonl 1271, .json 1 | e.g. _build-cursor.json; AACT_EAA01_R.blocks.json
- `16:28:03` etf-flows/constituents/                            289 readable of     289,     10.7 MB (whole folder) | .json 289 | e.g. AAPB.json; AAPD.json
- `16:28:03` calibration/history/                               175 readable of     175,     75.2 MB (by suffix) | .json 175 | e.g. 2026-03-15.json; 2026-03-22.json
- `16:28:03` flow-anomalies/history/                            173 readable of     173,      1.2 MB (by suffix) | .json 173 | e.g. 2026-06-02.json; 2026-06-03.json
- `16:28:03` macro/history/                                     172 readable of     172,      2.1 MB (whole folder) | .json 172 | e.g. 2026-06-02.json; 2026-06-03.json
- `16:28:03` equity-prewarm/runs/                               162 readable of     162,      4.4 MB (whole folder) | .json 162 | e.g. 2026-06-02_012203.json; 2026-06-02_012304.json
- `16:28:03` screener/alpha-panel/                              162 readable of     162,     12.3 MB (whole folder) | .json 162 | e.g. 2026-06-14.json; 2026-06-15.json
- `16:28:03` errors/justhodl-event-flow-monitor/                147 readable of     147,      0.2 MB (by suffix) | .json 147 | e.g. 2026-06-01T00-00-44+00-00.json; 2026-06-01T00-01-44+00-00.json
- `16:28:03` etf-constituents-v2/                               131 readable of     131,      4.7 MB (by suffix) | .json 131 | e.g. AGG.json; AMZU.json
- `16:28:03` etf-flows/constituent-history/                     111 readable of     111,    625.4 MB (whole folder) | .json 111 | e.g. 2026-06-02.json; 2026-06-03.json
- `16:28:03` etf-flows/history/                                 111 readable of     111,     15.0 MB (whole folder) | .json 111 | e.g. 2026-06-02.json; 2026-06-03.json
- `16:28:03` equity-critique/                                    76 readable of      76,      0.6 MB (whole folder) | .json 76 | e.g. AAPL.json; ABBV.json
- `16:28:03` etf-constituents/                                   59 readable of      59,      0.9 MB (by suffix) | .json 59 | e.g. AGG.json; AMDL.json
- `16:28:03` transcripts/                                        57 readable of      57,      0.1 MB (by suffix) | .json 57 | e.g. AAPL_2026Q2.json; AAPL_2026Q3.json
- `16:28:03` _health/archive-scope-excluded/                     47 readable of      47,      0.0 MB (whole folder) | .json 47 | e.g. canary-20261023T193729Z-00.json; canary-20261023T193729Z-01.json
- `16:28:03` _health/archive-scope-included/                     47 readable of      47,      0.0 MB (whole folder) | .json 47 | e.g. canary-20261023T193729Z-00.json; canary-20261023T193729Z-01.json
- `16:28:03` system-events/audit/                                46 readable of     185,      0.0 MB (by suffix) | .jsonl 139, .json 46 | e.g. 2026-10-13.json; 2026-10-14.json
- `16:28:03` sec-filings-cache/                                  42 readable of      42,    130.6 MB (by suffix) | .html 41, .json 1 | e.g. company-tickers.json; filing-https___www_sec_gov_Archives_edgar_data_1018724_#_amzn_20241231_htm.html
- `16:28:03` cot/history/                                        36 readable of      36,      2.0 MB (whole folder) | .json 36 | e.g. 6B.json; 6C.json
- `16:28:03` errors/justhodl-calibrator/                         25 readable of      25,      0.1 MB (by suffix) | .json 25 | e.g. 2026-06-04T22-01-23+00-00.json; 2026-06-04T22-02-25+00-00.json
- `16:28:03` screener/snapshots/                                 23 readable of      23,     11.8 MB (whole folder) | .json 23 | e.g. 2026-10-29.json; 2026-10-30.json
- `16:28:03` etf-flows/ai-history/                               19 readable of      19,      0.3 MB (whole folder) | .json 19 | e.g. 2026-06-02.json; 2026-06-03.json
- `16:28:03` errors/justhodl-a2a-bus/                            18 readable of      18,      0.0 MB (by suffix) | .json 18 | e.g. 2026-08-05T13-24-47+00-00.json; 2026-08-05T13-24-48+00-00.json
- `16:28:03` index/ecb/                                          18 readable of      36,      0.2 MB (by suffix) | .blocks.json 17, .jsonl 17, .json 1 | e.g. _build-cursor.json; BSI.blocks.json
- `16:28:03` screener/                                           15 readable of      15,      5.8 MB (whole folder) | .json 15 | e.g. alert-state.json; alpha-score.json
- `16:28:03` 13f-cache/BAUPOST/                                  14 readable of      14,      0.1 MB (by suffix) | .json 14 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/LONE_PINE/                                14 readable of      14,      0.1 MB (by suffix) | .json 14 | e.g. #_v5.json; #_v6.json
- `16:28:03` ops/reports/                                        14 readable of      14,      0.4 MB (by suffix) | .json 14 | e.g. 1029_live_audit.json; 1051.json
- `16:28:03` 13f-cache/CITADEL/                                  13 readable of      13,     28.2 MB (by suffix) | .json 13 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/COATUE/                                   13 readable of      13,      0.2 MB (by suffix) | .json 13 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/AQR/                                      12 readable of      12,      8.9 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v3.json
- `16:28:03` 13f-cache/BERKSHIRE/                                12 readable of      12,      0.1 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/BRIDGEWATER/                              12 readable of      12,      2.3 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/DURATION/                                 12 readable of      12,      5.4 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/MILLENNIUM/                               12 readable of      12,     13.2 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/POINT72/                                  12 readable of      12,      7.7 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/RENAISSANCE/                              12 readable of      12,      7.6 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/SOROS/                                    12 readable of      12,      0.6 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/TIGER_GLOBAL/                             12 readable of      12,      0.1 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/TWO_SIGMA/                                12 readable of      12,     10.1 MB (by suffix) | .json 12 | e.g. #_v2.json; #_v2.json
- `16:28:03` 13f-cache/PERSHING/                                 11 readable of      11,      0.0 MB (by suffix) | .json 11 | e.g. #_v2.json; #_v2.json
- `16:28:03` config/                                             10 readable of      10,      1.8 MB (by suffix) | .json 10 | e.g. ai-brief-contexts.json; artifact-producers.json
- `16:28:03` 13f-cache/GREENLIGHT/                               10 readable of      10,      0.1 MB (by suffix) | .json 10 | e.g. #_v2.json; #_v3.json
- `16:28:03` 13f-cache/SCION/                                    10 readable of      10,      0.0 MB (by suffix) | .json 10 | e.g. #_v2.json; #_v3.json
- `16:28:03` calibration/versions/                               10 readable of      10,      0.2 MB (by suffix) | .json 10 | e.g. cal-20260909T#Z-2026-W37-334897e8cdd14a76af30f1b794c880dc.json; cal-20260913T#Z-2026-W37-7801e2e9e8014532a562d43e7f7a1220.json
- `16:28:03` investor-debate/                                    10 readable of      10,      0.1 MB (whole folder) | .json 10 | e.g. AAPL.json; AMZN.json
- `16:28:03` portfolio/                                           9 readable of      16,      0.2 MB (whole folder) | .json 16 | e.g. nobrainer-tracker-state.json; pnl-daily.json
- `16:28:03` etf-flows/                                           9 readable of       9,      0.2 MB (whole folder) | .json 9 | e.g. ai-analysis.json; composite.json
- `16:28:03` _health/                                             8 readable of       8,      0.2 MB (whole folder) | .json 7, .jsonl 1 | e.g. cadence-manifest.json; dashboard.json
- `16:28:03` tools/                                               7 readable of       7,      0.0 MB (whole folder) | .js 2, .html 1, .bat 1 | e.g. ice-recover.html; install-jh-extension.bat
- `16:28:03` analytics/                                           6 readable of       6,     51.3 MB (whole folder) | .json 6 | e.g. backtest_results.json; edgar_insiders_flat.json
- `16:28:03` archive/                                             6 readable of       6+,      0.5 MB (whole folder) | .json 5, .html 1 | e.g. 2026-02-17.html; 2026-02-17.json
- `16:28:03` cb-cache/                                            6 readable of       6,      0.0 MB (by suffix) | .json 6 | e.g. fomc_20251210.json; fomc_20260128.json
- `16:28:03` signals/                                             6 readable of       6,      0.1 MB (by suffix) | .json 6 | e.g. alert-history.json; anomalies.json
- `16:28:03` calibration/                                         5 readable of       5,      0.8 MB (by suffix) | .json 5 | e.g. history-index.json; index.json
- `16:28:03` discovery/history/                                   5 readable of       5,      0.0 MB (by suffix) | .json 5 | e.g. 2026-07.json; 2026-08.json
- `16:28:03` errors/justhodl-alpha-compass/                       5 readable of       5,      0.0 MB (by suffix) | .json 5 | e.g. 2026-05-31T02-27-41+00-00.json; 2026-07-12T22-33-43+00-00.json
- `16:28:03` stock-analysis/                                      5 readable of       5,      0.4 MB (by suffix) | .json 5 | e.g. AAPL.json; BMNR.json
- `16:28:03` 13f-cache/ELLIOTT/                                   4 readable of       4,      0.0 MB (by suffix) | .json 4 | e.g. #_v5.json; #_v6.json
- `16:28:03` errors/justhodl-crypto-intel/                        4 readable of       4,      0.0 MB (by suffix) | .json 4 | e.g. 2026-08-04T14-33-12+00-00.json; 2026-08-04T14-33-13+00-00.json
- `16:28:03` investor-analysis/                                   4 readable of       4,      0.0 MB (by suffix) | .json 4 | e.g. AAPL.json; NVD.json
- `16:28:03` learning/                                            4 readable of       4,      0.0 MB (whole folder) | .json 4 | e.g. improvement_log.json; last_log_run.json
- `16:28:03` analytics/_state/                                    3 readable of       3,      4.8 MB (whole folder) | .json.gz 3 | e.g. edgar_insiders.json.gz; equity_research.json.gz
- `16:28:03` backtest/                                            3 readable of       3,      0.2 MB (by suffix) | .json 3 | e.g. calls-results.json; results.json
- `16:28:03` stock-ai/                                            3 readable of       3,      0.0 MB (by suffix) | .json 3 | e.g. AAPL.json; SMCI.json
- `16:28:03` config/ops/                                          2 readable of       2,      0.2 MB (by suffix) | .json 2 | e.g. schedule-manifest-15ac1ef0c20e8584225edb5882239f06393b21af32fb0c1082fbdc070ae479ec.json; 5450-imf-event-once.json
- `16:28:03` 13f/                                                 2 readable of       2,      8.1 MB (by suffix) | .json 2 | e.g. clone-holdings-cache.json; clone-price-cache.json
- `16:28:03` asia/                                                2 readable of       2,      0.0 MB (by suffix) | .json 2 | e.g. kr-flash-tape.json; tw-orders-levels.json
- `16:28:03` credit/                                              2 readable of       2,      0.1 MB (by suffix) | .json 2 | e.g. cbe-track.json; credit-before-equity-history.json
- `16:28:03` divergence/                                          2 readable of       2,      0.0 MB (whole folder) | .json 2 | e.g. current.json; history.json
- `16:28:03` errors/justhodl-alert-router/                        2 readable of       2,      0.0 MB (by suffix) | .json 2 | e.g. 2026-09-09T16-16-24+00-00.json; 2026-09-09T16-34-55+00-00.json
- `16:28:03` flow-anomalies/                                      2 readable of       2,      0.0 MB (by suffix) | .json 2 | e.g. alerts.json; daily.json
- `16:28:03` regime/                                              2 readable of       2,      0.1 MB (whole folder) | .json 2 | e.g. current.json; history.json
- `16:28:03` spx-beaters/                                         2 readable of       2,      2.4 MB (by suffix) | .json 2 | e.g. listings-history.json; weekly-closes.json
- `16:28:03` valuations-archive/2026/                             2 readable of       2,      0.0 MB (by suffix) | .json 2 | e.g. 02.json; 05.json
- `16:28:03` (root) alerts-state.json                             1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. alerts-state.json
- `16:28:03` backups/opensearch/                                  1 readable of       1,      2.0 MB (by suffix) | .json 1 | e.g. openbb-simple-working-20260801.json
- `16:28:03` secretary/                                           1 readable of       1,      0.0 MB (whole folder) | .html 1 | e.g. index.html
- `16:28:03` state/                                               1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. universe-discovery-snapshot.json
- `16:28:03` telegram/                                            1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. alert_state.json
- `16:28:03` (root) ai.html                                       1 readable of       1,      0.1 MB (by suffix) | html 1 | e.g. ai.html
- `16:28:03` (root) ath.html                                      1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. ath.html
- `16:28:03` (root) benzinga.html                                 1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. benzinga.html
- `16:28:03` (root) charts.html                                   1 readable of       1,      0.2 MB (by suffix) | html 1 | e.g. charts.html
- `16:28:03` (root) crypto-data.json                              1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. crypto-data.json
- `16:28:03` (root) crypto-intel.json                             1 readable of       1,      6.8 MB (by suffix) | json 1 | e.g. crypto-intel.json
- `16:28:03` (root) crypto.html                                   1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. crypto.html
- `16:28:03` (root) data-peek.json                                1 readable of       1,      0.1 MB (by suffix) | json 1 | e.g. data-peek.json
- `16:28:03` (root) data.json                                     1 readable of       1,      0.1 MB (by suffix) | json 1 | e.g. data.json
- `16:28:03` (root) dex.html                                      1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. dex.html
- `16:28:03` (root) edge-data.json                                1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. edge-data.json
- `16:28:03` (root) eia.html                                      1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. eia.html
- `16:28:03` (root) feedback-url.json                             1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. feedback-url.json
- `16:28:03` (root) flow-confluence.html                          1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. flow-confluence.html
- `16:28:03` (root) flow-data.json                                1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. flow-data.json
- `16:28:03` (root) flow.html                                     1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. flow.html
- `16:28:03` (root) fmp.html                                      1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. fmp.html
- `16:28:03` (root) health.html                                   1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. health.html
- `16:28:03` (root) intel.html                                    1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. intel.html
- `16:28:03` (root) intelligence-report.json                      1 readable of       1,      1.3 MB (by suffix) | json 1 | e.g. intelligence-report.json
- `16:28:03` (root) intelligence.html                             1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. intelligence.html
- `16:28:03` (root) khalid.html                                   1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. khalid.html
- `16:28:03` (root) liquidity-data.json                           1 readable of       1,      0.6 MB (by suffix) | json 1 | e.g. liquidity-data.json
- `16:28:03` (root) macroeconomic-platform.html                   1 readable of       1,      0.1 MB (by suffix) | html 1 | e.g. macroeconomic-platform.html
- `16:28:03` (root) manifest.json                                 1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. manifest.json
- `16:28:03` (root) nasdaq-datalink.html                          1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. nasdaq-datalink.html
- `16:28:03` (root) options-confluence.html                       1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. options-confluence.html
- `16:28:03` (root) predictions.json                              1 readable of       1,      0.0 MB (by suffix) | json 1 | e.g. predictions.json
- `16:28:03` (root) pro-data.json                                 1 readable of       1,      0.1 MB (by suffix) | json 1 | e.g. pro-data.json
- `16:28:03` (root) pro.html                                      1 readable of       1,      0.1 MB (by suffix) | html 1 | e.g. pro.html
- `16:28:03` (root) repo-data.json                                1 readable of       1,      0.1 MB (by suffix) | json 1 | e.g. repo-data.json
- `16:28:03` (root) repo.html                                     1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. repo.html
- `16:28:03` (root) stock-picks-data.json                         1 readable of       1,      0.1 MB (by suffix) | json 1 | e.g. stock-picks-data.json
- `16:28:03` (root) stocks.html                                   1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. stocks.html
- `16:28:03` (root) valuations-data.json                          1 readable of       1,      0.1 MB (by suffix) | json 1 | e.g. valuations-data.json
- `16:28:03` (root) valuations.html                               1 readable of       1,      0.0 MB (by suffix) | html 1 | e.g. valuations.html
- `16:28:03` _ops/reports/                                        1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. 719_scorecard_fix_verify.json
- `16:28:03` air/                                                 1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. hkia-cargo-levels.json
- `16:28:03` aws/ops/                                             1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. 991.json
- `16:28:03` base-rates/                                          1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. history.json
- `16:28:03` boom/                                                1 readable of       1,      0.1 MB (by suffix) | .json 1 | e.g. boom-stage-history.json
- `16:28:03` bot/                                                 1 readable of       1,      0.0 MB (whole folder) | .html 1 | e.g. index.html
- `16:28:03` chokepoint/                                          1 readable of       1,      0.5 MB (by suffix) | .json 1 | e.g. fundamentals-ledger.json
- `16:28:03` cot/extremes/                                        1 readable of       1,      2.0 MB (whole folder) | .json 1 | e.g. current.json
- `16:28:03` cot/                                                 1 readable of       1,      0.0 MB (whole folder) | .json 1 | e.g. universe-ext.json
- `16:28:03` damodaran/derived/                                   1 readable of       2,      0.0 MB (by suffix) | .json 1, .json.gz 1 | e.g. company-industry-us.json
- `16:28:03` data-census/                                         1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. paths-ledger.json
- `16:28:03` domain-barometers/                                   1 readable of       1,      5.1 MB (by suffix) | .json 1 | e.g. history-ledger.json
- `16:28:03` errors/justhodl-engine-signal-map/                   1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. 2026-09-02T10-31-16+00-00.json
- `16:28:03` errors/justhodl-political-stocks/                    1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. 2026-08-02T02-17-19+00-00.json
- `16:28:03` errors/                                              1 readable of       1,      0.2 MB (by suffix) | .json 1 | e.g. recent.json
- `16:28:03` estimate-revisions/                                  1 readable of       1,      0.2 MB (by suffix) | .json 1 | e.g. state.json
- `16:28:03` foreign-flows/                                       1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. releases.json
- `16:28:03` geo/                                                 1 readable of       1,      5.0 MB (by suffix) | .json 1 | e.g. geopolitical-risk-history.json
- `16:28:03` index/                                               1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. manifest.json
- `16:28:03` intel/                                               1 readable of       1,      0.0 MB (whole folder) | .html 1 | e.g. index.html
- `16:28:03` khalid/                                              1 readable of       1,      0.1 MB (whole folder) | .html 1 | e.g. index.html
- `16:28:03` macro-attribution/                                   1 readable of       1,      0.2 MB (by suffix) | .json 1 | e.g. ledger.json
- `16:28:03` macro/                                               1 readable of       1,      0.0 MB (whole folder) | .json 1 | e.g. regime.json
- `16:28:03` opportunities/                                       1 readable of       1,      0.0 MB (whole folder) | .json 1 | e.g. asymmetric-equity.json
- `16:28:03` ops/                                                 1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. hibernate-disabled-rules.json
- `16:28:03` ops/safeguards/                                      1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. example-2026-10-17.json
- `16:28:03` pboc/                                                1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. afre-flow-cache.json
- `16:28:03` plumbing-composite/                                  1 readable of       1,      0.0 MB (by suffix) | .json 1 | e.g. history.json
- `16:28:03` readthrough/                                         1 readable of       1,      0.1 MB (by suffix) | .json 1 | e.g. consensus-snapshots.json
- `16:28:03` reports/                                             1 readable of       1,      0.1 MB (whole folder) | .json 1 | e.g. scorecard.json
- `16:28:03` sec/                                                 1 readable of       1,      0.2 MB (by suffix) | .json 1 | e.g. company-tickers.json
- `16:28:03` sentiment/                                           1 readable of       1,      0.4 MB (whole folder) | .json 1 | e.g. data.json
- `16:28:03` spx-ma/                                              1 readable of       1,      0.8 MB (by suffix) | .json 1 | e.g. member-closes.json
- `16:28:03` stock/                                               1 readable of       1,      0.0 MB (whole folder) | .html 1 | e.g. index.html
- `16:28:03` symbol-resolver/                                     1 readable of       1,      0.3 MB (by suffix) | .json 1 | e.g. ledger.json
## 6. Folders that match a public pattern only in part or not at all

- `16:28:03` 119 folders with nothing a stranger can read: (root) factory-desk.css(1) (root) factory-desk.js(1) (root) icon.png(1) (root) student-state.json(1) audit-private/20260909-originals/(30000+) credit/cbe-calls/(4) credit/cbe-holdings/(68) credit/cbe-spreads/(79) damodaran/raw/(252) deploy/(3) equity-research-history/2026-06-02/(60+) equity-research-history/2026-06-03/(49+) equity-research-history/2026-06-04/(49+) equity-research-history/2026-06-05/(49+) equity-research-history/2026-06-06/(49+) equity-research-history/2026-06-07/(50+) equity-research-history/2026-06-08/(50+) equity-research-history/2026-06-09/(49+) equity-research-history/2026-06-10/(52+) equity-research-history/2026-06-11/(51+) equity-research-history/2026-06-12/(50+) equity-research-history/2026-06-13/(50+) equity-research-history/2026-06-14/(50+) equity-research-history/2026-06-15/(53+) equity-research-history/2026-06-16/(33+) equity-research-history/2026-06-17/(53+) equity-research-history/2026-06-18/(33+) equity-research-history/2026-06-19/(32+) equity-research-history/2026-06-20/(33+) equity-research-history/2026-06-21/(31+) equity-research-history/2026-06-22/(33+) equity-research-history/2026-06-23/(32+) equity-research-history/2026-06-24/(32+) equity-research-history/2026-06-25/(34+) equity-research-history/2026-06-26/(40+) equity-research-history/2026-06-27/(55+) equity-research-history/2026-06-28/(53+) equity-research-history/2026-06-29/(33+) equity-research-history/2026-06-30/(36+) equity-research-history/2026-07-01/(36+) equity-research-history/2026-07-02/(36+) equity-research-history/2026-07-03/(35+) equity-research-history/2026-07-04/(53+) equity-research-history/2026-07-05/(32+) equity-research-history/2026-07-06/(53+) equity-research-history/2026-07-07/(54+) equity-research-history/2026-07-08/(53+) equity-research-history/2026-07-09/(30+) equity-research-history/2026-07-10/(31+) equity-research-history/2026-07-11/(28+) equity-research-history/2026-07-12/(30+) equity-research-history/2026-07-13/(53+) equity-research-history/2026-07-14/(55+) equity-research-history/2026-07-15/(53+) equity-research-history/2026-07-16/(29+) equity-research-history/2026-07-17/(31+) equity-research-history/2026-07-18/(31+) equity-research-history/2026-07-19/(27+) equity-research-history/2026-07-20/(28+) equity-research-history/2026-07-21/(30+) equity-research-history/2026-07-22/(28+) equity-research-history/2026-07-23/(28+) equity-research-history/2026-07-24/(28+) equity-research-history/2026-07-25/(29+) equity-research-history/2026-07-26/(27+) equity-research-history/2026-07-27/(29+) equity-research-history/2026-07-28/(31+) equity-research-history/2026-07-29/(27+) equity-research-history/2026-07-30/(29+) equity-research-history/2026-07-31/(27+) equity-research-history/2026-08-01/(27+) equity-research-history/2026-08-02/(53+) equity-research-history/2026-08-03/(54+) equity-research-history/2026-08-04/(53+) equity-research-history/2026-08-05/(53+) equity-research-history/2026-08-06/(53+) equity-research-history/2026-08-07/(53+) equity-re
- `16:28:03` ✅ read-only: nothing written, deleted or invoked; no key and no content of a marked file is in this report
