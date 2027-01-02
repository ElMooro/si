# 7014 - the operational folders a stranger can read, every file read whole (read-only)

**Status:** success  
**Duration:** 29.9s  
**Finished:** 2026-11-28T16:47:36+00:00  

## Data

| files | files_with_a_secret_shape | folders | folders_with_a_secret_shape |
|---|---|---|---|
| 5023 | 1 | 75 | 1 |

## Log
- `16:47:07` the bucket policy is 18544 bytes of the 20,480 a policy may be; 11 statements
- `16:47:10` files a stranger can read in the bucket's root and in 24 operational folders: 5023 (35.3 MB)
- `16:47:36` read in 30 s; files that could not be read: 0
## 1. Folders where a file carries a secret-shaped value

- `16:47:36` backups/: 1 of 2 files (2026-08-01 to 2026-08-01)
- `16:47:36`     a field named 'FRED_API_KEY' holds a value of 32 chars [a9], x1
- `16:47:36` backups/ a file of 0.0 MB written 2026-08-01: {"top": ["at", "deleted", "disabled_schedules", "held", "ops"], "n": 5, "inside_the_first": "str"}
- `16:47:36` backups/ a file of 0.0 MB written 2026-08-01 (the one with the secret-shaped value): {"top": ["BATCH_SIZE", "CONFIG_FILE", "FRED_API_KEY", "INDEX_NAME", "MAX_INDICATORS", "OPENSEARCH_ENDPOINT", "S3_BUCKET"], "n": 7, "inside_the_first": "str"}
- `16:47:36` backups/opensearch/ a file of 2.0 MB written 2026-08-01: {"top": ["docs", "domain", "dumped_at", "mappings", "n_docs", "reported_total"], "n": 6, "inside_the_first": "list"}
## 2. Personal-shaped: e-mail domains, chat ids, customer ids (the name before the sign is never read out)

- `16:47:36` (root) index.html                                1 files | addresses at gmail.com x1
- `16:47:36` (root) liquidity-data.json                       1 files | addresses at spdji.com x1
- `16:47:36` (root) valuations-data.json                      1 files | addresses at spdji.com x1
- `16:47:36` ops/reports/                                    14 files | addresses at sec.gov x1
## 3. Every folder read

- `16:47:36` llm-cache/                                    2500 files,     15.3 MB, 2026-07-04 to 2026-08-06 | secret-shaped in 0
- `16:47:36` errors/justhodl-miss-calibrator/              2051 files,      3.1 MB, 2026-10-12 to 2026-10-16 | secret-shaped in 0
- `16:47:36` errors/justhodl-event-flow-monitor/            147 files,      0.2 MB, 2026-06-01 to 2026-10-12 | secret-shaped in 0
- `16:47:36` _health/archive-scope-excluded/                 47 files,      0.0 MB, 2026-10-23 to 2026-10-23 | secret-shaped in 0
- `16:47:36` _health/archive-scope-included/                 47 files,      0.0 MB, 2026-10-23 to 2026-10-23 | secret-shaped in 0
- `16:47:36` system-events/audit/                            46 files,      0.0 MB, 2026-10-26 to 2026-11-28 | secret-shaped in 0
- `16:47:36` errors/justhodl-calibrator/                     25 files,      0.1 MB, 2026-06-04 to 2026-06-09 | secret-shaped in 0
- `16:47:36` errors/justhodl-a2a-bus/                        18 files,      0.0 MB, 2026-08-05 to 2026-11-15 | secret-shaped in 0
- `16:47:36` ops/reports/                                    14 files,      0.4 MB, 2026-05-18 to 2026-10-01 | secret-shaped in 0
- `16:47:36` config/                                         10 files,      1.8 MB, 2026-06-12 to 2026-11-27 | secret-shaped in 0
- `16:47:36` calibration/versions/                           10 files,      0.2 MB, 2026-09-09 to 2026-11-22 | secret-shaped in 0
- `16:47:36` portfolio/                                       9 files,      0.2 MB, 2026-04-25 to 2026-11-28 | secret-shaped in 0
- `16:47:36` _health/                                         8 files,      0.2 MB, 2026-10-20 to 2026-11-28 | secret-shaped in 0
- `16:47:36` tools/                                           7 files,      0.0 MB, 2026-07-28 to 2026-08-15 | secret-shaped in 0
- `16:47:36` signals/                                         6 files,      0.1 MB, 2026-11-27 to 2026-11-28 | secret-shaped in 0
- `16:47:36` errors/justhodl-alpha-compass/                   5 files,      0.0 MB, 2026-05-31 to 2026-07-12 | secret-shaped in 0
- `16:47:36` discovery/history/                               5 files,      0.0 MB, 2026-07-31 to 2026-11-27 | secret-shaped in 0
- `16:47:36` errors/justhodl-crypto-intel/                    4 files,      0.0 MB, 2026-08-04 to 2026-08-04 | secret-shaped in 0
- `16:47:36` learning/                                        4 files,      0.0 MB, 2026-04-25 to 2026-11-28 | secret-shaped in 0
- `16:47:36` backups/                                         2 files,      0.0 MB, 2026-08-01 to 2026-08-01 | secret-shaped in 1
- `16:47:36` errors/justhodl-alert-router/                    2 files,      0.0 MB, 2026-09-09 to 2026-09-09 | secret-shaped in 0
- `16:47:36` _audit/                                          2 files,      0.8 MB, 2026-04-25 to 2026-04-25 | secret-shaped in 0
- `16:47:36` config/ops/                                      2 files,      0.2 MB, 2026-09-12 to 2026-09-12 | secret-shaped in 0
- `16:47:36` (root) ai.html                                   1 files,      0.1 MB, 2026-09-13 to 2026-09-13 | secret-shaped in 0
- `16:47:36` (root) alerts-state.json                         1 files,      0.0 MB, 2026-09-09 to 2026-09-09 | secret-shaped in 0
- `16:47:36` (root) ath.html                                  1 files,      0.0 MB, 2026-02-26 to 2026-02-26 | secret-shaped in 0
- `16:47:36` (root) benzinga.html                             1 files,      0.0 MB, 2026-02-28 to 2026-02-28 | secret-shaped in 0
- `16:47:36` (root) charts.html                               1 files,      0.2 MB, 2026-02-24 to 2026-02-24 | secret-shaped in 0
- `16:47:36` (root) crypto-data.json                          1 files,      0.0 MB, 2026-02-28 to 2026-02-28 | secret-shaped in 0
- `16:47:36` (root) crypto-intel.json                         1 files,      6.8 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` (root) crypto.html                               1 files,      0.0 MB, 2026-03-08 to 2026-03-08 | secret-shaped in 0
- `16:47:36` (root) data-peek.json                            1 files,      0.1 MB, 2026-02-23 to 2026-02-23 | secret-shaped in 0
- `16:47:36` (root) data.json                                 1 files,      0.1 MB, 2026-02-18 to 2026-02-18 | secret-shaped in 0
- `16:47:36` (root) dex.html                                  1 files,      0.0 MB, 2026-03-08 to 2026-03-08 | secret-shaped in 0
- `16:47:36` (root) edge-data.json                            1 files,      0.0 MB, 2026-11-27 to 2026-11-27 | secret-shaped in 0
- `16:47:36` (root) eia.html                                  1 files,      0.0 MB, 2026-02-28 to 2026-02-28 | secret-shaped in 0
- `16:47:36` (root) feedback-url.json                         1 files,      0.0 MB, 2026-05-04 to 2026-05-04 | secret-shaped in 0
- `16:47:36` (root) flow-confluence.html                      1 files,      0.0 MB, 2026-06-23 to 2026-06-23 | secret-shaped in 0
- `16:47:36` (root) flow-data.json                            1 files,      0.0 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` (root) flow.html                                 1 files,      0.0 MB, 2026-02-25 to 2026-02-25 | secret-shaped in 0
- `16:47:36` (root) fmp.html                                  1 files,      0.0 MB, 2026-02-28 to 2026-02-28 | secret-shaped in 0
- `16:47:36` (root) health.html                               1 files,      0.0 MB, 2026-04-25 to 2026-04-25 | secret-shaped in 0
- `16:47:36` (root) index.html                                1 files,      0.1 MB, 2026-05-06 to 2026-05-06 | secret-shaped in 0
- `16:47:36` (root) intel.html                                1 files,      0.0 MB, 2026-05-06 to 2026-05-06 | secret-shaped in 0
- `16:47:36` (root) intelligence-report.json                  1 files,      1.3 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` (root) intelligence.html                         1 files,      0.0 MB, 2026-02-23 to 2026-02-23 | secret-shaped in 0
- `16:47:36` (root) khalid.html                               1 files,      0.0 MB, 2026-02-27 to 2026-02-27 | secret-shaped in 0
- `16:47:36` (root) liquidity-data.json                       1 files,      0.6 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` (root) macroeconomic-platform.html               1 files,      0.1 MB, 2026-02-25 to 2026-02-25 | secret-shaped in 0
- `16:47:36` (root) manifest.json                             1 files,      0.0 MB, 2026-02-18 to 2026-02-18 | secret-shaped in 0
- `16:47:36` (root) nasdaq-datalink.html                      1 files,      0.0 MB, 2026-02-28 to 2026-02-28 | secret-shaped in 0
- `16:47:36` (root) options-confluence.html                   1 files,      0.0 MB, 2026-06-23 to 2026-06-23 | secret-shaped in 0
- `16:47:36` (root) predictions.json                          1 files,      0.0 MB, 2026-04-23 to 2026-04-23 | secret-shaped in 0
- `16:47:36` (root) pro-data.json                             1 files,      0.1 MB, 2026-02-26 to 2026-02-26 | secret-shaped in 0
- `16:47:36` (root) pro.html                                  1 files,      0.1 MB, 2026-02-25 to 2026-02-25 | secret-shaped in 0
- `16:47:36` (root) repo-data.json                            1 files,      0.1 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` (root) repo.html                                 1 files,      0.0 MB, 2026-02-23 to 2026-02-23 | secret-shaped in 0
- `16:47:36` (root) stock-picks-data.json                     1 files,      0.1 MB, 2026-03-02 to 2026-03-02 | secret-shaped in 0
- `16:47:36` (root) stocks.html                               1 files,      0.0 MB, 2026-03-02 to 2026-03-02 | secret-shaped in 0
- `16:47:36` (root) valuations-data.json                      1 files,      0.1 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` (root) valuations.html                           1 files,      0.0 MB, 2026-03-03 to 2026-03-03 | secret-shaped in 0
- `16:47:36` backups/opensearch/                              1 files,      2.0 MB, 2026-08-01 to 2026-08-01 | secret-shaped in 0
- `16:47:36` errors/justhodl-engine-signal-map/               1 files,      0.0 MB, 2026-09-02 to 2026-09-02 | secret-shaped in 0
- `16:47:36` errors/justhodl-political-stocks/                1 files,      0.0 MB, 2026-08-02 to 2026-08-02 | secret-shaped in 0
- `16:47:36` errors/                                          1 files,      0.2 MB, 2026-11-15 to 2026-11-15 | secret-shaped in 0
- `16:47:36` ops/                                             1 files,      0.0 MB, 2026-06-08 to 2026-06-08 | secret-shaped in 0
- `16:47:36` ops/safeguards/                                  1 files,      0.0 MB, 2026-10-17 to 2026-10-17 | secret-shaped in 0
- `16:47:36` _ops/reports/                                    1 files,      0.0 MB, 2026-05-16 to 2026-05-16 | secret-shaped in 0
- `16:47:36` aws/ops/                                         1 files,      0.0 MB, 2026-05-21 to 2026-05-21 | secret-shaped in 0
- `16:47:36` telegram/                                        1 files,      0.0 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` state/                                           1 files,      0.0 MB, 2026-11-28 to 2026-11-28 | secret-shaped in 0
- `16:47:36` bot/                                             1 files,      0.0 MB, 2026-03-08 to 2026-03-08 | secret-shaped in 0
- `16:47:36` secretary/                                       1 files,      0.0 MB, 2026-03-02 to 2026-03-02 | secret-shaped in 0
- `16:47:36` khalid/                                          1 files,      0.1 MB, 2026-02-27 to 2026-02-27 | secret-shaped in 0
- `16:47:36` reports/                                         1 files,      0.1 MB, 2026-11-27 to 2026-11-27 | secret-shaped in 0
- `16:47:36` ✅ read-only: nothing written, deleted or invoked; no value from any file is in this report
