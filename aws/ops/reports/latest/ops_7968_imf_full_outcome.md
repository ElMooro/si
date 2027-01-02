# ops 7968_imf_full_outcome - justhodl-imf-full v1.1.0 live outcome

**Status:** success  
**Duration:** 1.1s  
**Finished:** 2026-12-15T10:39:07+00:00  

## Data

| as_of | have | links_ended | links_timed_out | mb | phase | queue | refreshed_since_redrain | state_written | unchanged | version |
|---|---|---|---|---|---|---|---|---|---|---|
|  |  | 6 | 0 |  |  |  |  |  |  |  |
| 2026-12-15T10:37:58+00:00 | 234 |  |  |  | DRAIN | 63 |  | 2026-12-15 10:37:59+00:00 |  | 1.1.0 |
|  |  |  |  | 10376 |  |  | 44 |  | 0 |  |

## Log
## runs (REPORT + result lines)

- `10:39:07` 12-15 10:12:06 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 109, "flows_done": 1, "chained": true, "chain_depth": 0, "elapsed_s": 541.7}
- `10:39:07` 12-15 10:12:06 REPORT 541.7s mem=513MB ended
- `10:39:07` 12-15 10:21:14 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 106, "flows_done": 3, "chained": true, "chain_depth": 1, "elapsed_s": 547.1}
- `10:39:07` 12-15 10:21:14 REPORT 547.1s mem=634MB ended
- `10:39:07` 12-15 10:27:17 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 88, "flows_done": 18, "chained": true, "chain_depth": 2, "elapsed_s": 363.1}
- `10:39:07` 12-15 10:27:17 REPORT 363.1s mem=634MB ended
- `10:39:07` 12-15 10:31:44 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 68, "flows_done": 20, "chained": true, "chain_depth": 3, "elapsed_s": 267.2}
- `10:39:07` 12-15 10:31:44 REPORT 267.2s mem=634MB ended
- `10:39:07` 12-15 10:35:03 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 64, "flows_done": 4, "chained": true, "chain_depth": 4, "elapsed_s": 198.7}
- `10:39:07` 12-15 10:35:03 REPORT 198.7s mem=634MB ended
- `10:39:07` 12-15 10:37:58 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 63, "flows_done": 1, "chained": true, "chain_depth": 5, "elapsed_s": 175.4}
- `10:39:07` 12-15 10:37:58 REPORT 175.4s mem=634MB ended
## state + manifest

- `10:39:07` last_link {"at": "2026-12-15T10:37:58+00:00", "elapsed_s": 175.3, "flows_done": 1, "deferred": 0, "queue_left": 63, "chain_depth": 5}
- `10:39:07` redrain {"started": "2026-12-15T10:03:05+00:00", "flows": 108}
- `10:39:07` queue head [["GFS_SFCP", 1], ["GFS_SOEF", 0], ["GFS_SOO", 0], ["GFS_SSUC", 0], ["GPT", 0], ["GS_ATF", 0], ["GS_CGI", 0], ["GS_ED", 0]]
- `10:39:07` failures {"IMTS_2025_DEC_VINTAGE": {"err": "too_large: lastN cut at 1967 MB in 122 s", "tries": 2, "at": "2026-12-15T10:21:07+00:00", "ts": 1797330067.1151521}, "IMTS": {"err": "too_large: full cut at 3679 MB in 540 s", "tries": 3, "at": "2026-12-15T10:12:06+00:00", "ts": 1797329526.1821227}, "IMTS_2026_MAY_VINTAGE": {"err": "3 attempts cut by the Lambda timeout", "tries": 1, "at": "2026-12-15T10:03:06+00:00", "ts": 1797328986.0152516}}
- `10:39:07` 2026-12-15T10:30:52+00:00 ESG_FINANCE_ISSUER                      0.0MB     1s unchanged=False
- `10:39:07` 2026-12-15T10:31:12+00:00 FA                                    341.8MB    19s unchanged=False
- `10:39:07` 2026-12-15T10:31:19+00:00 FAS                                    21.5MB     6s unchanged=False
- `10:39:07` 2026-12-15T10:31:22+00:00 FD                                     12.7MB     3s unchanged=False
- `10:39:07` 2026-12-15T10:31:23+00:00 FDI                                     6.1MB     1s unchanged=False
- `10:39:07` 2026-12-15T10:31:27+00:00 FFS                                    14.3MB     3s unchanged=False
- `10:39:07` 2026-12-15T10:31:29+00:00 FLTRI                                   8.7MB     2s unchanged=False
- `10:39:07` 2026-12-15T10:31:31+00:00 FM                                      4.1MB     1s unchanged=False
- `10:39:07` 2026-12-15T10:31:40+00:00 FSIBSIS                                80.7MB     9s unchanged=False
- `10:39:07` 2026-12-15T10:31:43+00:00 FSICDM                                  2.2MB     1s unchanged=False
- `10:39:07` 2026-12-15T10:32:44+00:00 FSI_COUNTRY_METADATA_TABLE_2          696.1MB    60s unchanged=False
- `10:39:07` 2026-12-15T10:32:46+00:00 GDD                                    12.9MB     1s unchanged=False
- `10:39:07` 2026-12-15T10:32:48+00:00 GENENVPROEXP                            1.1MB     1s unchanged=False
- `10:39:07` 2026-12-15T10:35:02+00:00 GFS_BS                               2297.4MB   134s unchanged=False
- `10:39:07` 2026-12-15T10:37:58+00:00 GFS_COFOG                            2962.7MB   175s unchanged=False
- `10:39:07` refresh cut (copy kept): []
- `10:39:07` manifest written 2026-12-15 10:37:59+00:00: {"as_of": "2026-12-15T10:37:58+00:00", "engine": "justhodl-imf-full", "version": "1.1.0", "flows_catalog": 234, "flows_banked": 234, "vintages_banked": 126, "gb": 38.77, "obs_hint": 370557003, "lastN_partial": 0, "queue_left": 63, "failures": 3, "phase": "DRAIN", "redrain": {"started": "2026-12-15T10:03:05+00:00", "flows": 108}, "last_link": {"at": "2026-12-15T10:37:58+00:00", "elapsed_s": 175.3, "flows_done": 1, "deferred": 0, "queue_left": 63, "chain_depth": 5}, "refreshed_since_redrain": 44}
- `10:39:07` ✅ manifest as_of moved to 2026-12-15T10:37:58+00:00
- `10:39:07` parked tickets for this engine: 0
