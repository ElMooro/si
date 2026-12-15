# ops 7969_imf_full_chain_end - justhodl-imf-full v1.1.0 live outcome

**Status:** success  
**Duration:** 1.4s  
**Finished:** 2026-12-15T11:17:23+00:00  

## Data

| as_of | have | links_ended | links_timed_out | mb | phase | queue | refreshed_since_redrain | state_written | unchanged | version |
|---|---|---|---|---|---|---|---|---|---|---|
|  |  | 10 | 0 |  |  |  |  |  |  |  |
| 2026-12-15T11:03:37+00:00 | 234 |  |  |  | COMPLETE | 0 |  | 2026-12-15 11:03:38+00:00 |  | 1.1.0 |
|  |  |  |  | 15616 |  |  | 104 |  | 0 |  |

## Log
## runs (REPORT + result lines)

- `11:17:22` 12-15 10:12:06 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 109, "flows_done": 1, "chained": true, "chain_depth": 0, "elapsed_s": 541.7}
- `11:17:22` 12-15 10:12:06 REPORT 541.7s mem=513MB ended
- `11:17:22` 12-15 10:21:14 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 106, "flows_done": 3, "chained": true, "chain_depth": 1, "elapsed_s": 547.1}
- `11:17:22` 12-15 10:21:14 REPORT 547.1s mem=634MB ended
- `11:17:22` 12-15 10:27:17 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 88, "flows_done": 18, "chained": true, "chain_depth": 2, "elapsed_s": 363.1}
- `11:17:22` 12-15 10:27:17 REPORT 363.1s mem=634MB ended
- `11:17:22` 12-15 10:31:44 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 68, "flows_done": 20, "chained": true, "chain_depth": 3, "elapsed_s": 267.2}
- `11:17:22` 12-15 10:31:44 REPORT 267.2s mem=634MB ended
- `11:17:22` 12-15 10:35:03 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 64, "flows_done": 4, "chained": true, "chain_depth": 4, "elapsed_s": 198.7}
- `11:17:22` 12-15 10:35:03 REPORT 198.7s mem=634MB ended
- `11:17:22` 12-15 10:37:58 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 63, "flows_done": 1, "chained": true, "chain_depth": 5, "elapsed_s": 175.4}
- `11:17:22` 12-15 10:37:58 REPORT 175.4s mem=634MB ended
- `11:17:22` 12-15 10:45:30 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 30, "flows_done": 33, "chained": true, "chain_depth": 6, "elapsed_s": 452.2}
- `11:17:22` 12-15 10:45:30 REPORT 452.2s mem=634MB ended
- `11:17:22` 12-15 10:47:12 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 21, "flows_done": 9, "chained": true, "chain_depth": 7, "elapsed_s": 101.8}
- `11:17:22` 12-15 10:47:12 REPORT 101.8s mem=634MB ended
- `11:17:22` 12-15 10:56:57 {"ok": true, "version": "1.1.0", "phase": "DRAIN", "banked": 234, "queue_left": 9, "flows_done": 12, "chained": true, "chain_depth": 8, "elapsed_s": 585.1}
- `11:17:22` 12-15 10:56:57 REPORT 585.1s mem=634MB ended
- `11:17:22` 12-15 11:03:37 {"ok": true, "version": "1.1.0", "phase": "COMPLETE", "banked": 234, "queue_left": 0, "flows_done": 9, "chained": false, "chain_depth": 9, "elapsed_s": 399.9}
- `11:17:22` 12-15 11:03:37 REPORT 399.9s mem=634MB ended
## state + manifest

- `11:17:23` last_link {"at": "2026-12-15T11:03:37+00:00", "elapsed_s": 399.8, "flows_done": 9, "deferred": 0, "queue_left": 0, "chain_depth": 9}
- `11:17:23` redrain {"started": "2026-12-15T10:03:05+00:00", "flows": 108, "finished": "2026-12-15T11:03:37+00:00"}
- `11:17:23` queue head []
- `11:17:23` failures {"IMTS_2025_DEC_VINTAGE": {"err": "too_large: lastN cut at 1967 MB in 122 s", "tries": 2, "at": "2026-12-15T10:21:07+00:00", "ts": 1797330067.1151521}, "IMTS": {"err": "too_large: full cut at 3679 MB in 540 s", "tries": 3, "at": "2026-12-15T10:12:06+00:00", "ts": 1797329526.1821227}, "IMTS_2026_MAY_VINTAGE": {"err": "3 attempts cut by the Lambda timeout", "tries": 1, "at": "2026-12-15T10:03:06+00:00", "ts": 1797328986.0152516}}
- `11:17:23` 2026-12-15T10:56:47+00:00 QNEA                                   80.5MB    17s unchanged=False
- `11:17:23` 2026-12-15T10:56:48+00:00 RE                                      3.8MB     1s unchanged=False
- `11:17:23` 2026-12-15T10:56:49+00:00 RSUI                                    6.2MB     1s unchanged=False
- `11:17:23` 2026-12-15T10:56:51+00:00 SDG                                     5.4MB     1s unchanged=False
- `11:17:23` 2026-12-15T10:56:55+00:00 SPE                                    20.8MB     4s unchanged=False
- `11:17:23` 2026-12-15T10:56:57+00:00 SRD                                     8.9MB     1s unchanged=False
- `11:17:23` 2026-12-15T11:02:33+00:00 TAXFIT                                256.8MB   335s unchanged=False
- `11:17:23` 2026-12-15T11:03:08+00:00 TEG                                    92.0MB    35s unchanged=False
- `11:17:23` 2026-12-15T11:03:26+00:00 UNFCCC                                109.2MB    18s unchanged=False
- `11:17:23` 2026-12-15T11:03:30+00:00 WEO                                    23.2MB     3s unchanged=False
- `11:17:23` 2026-12-15T11:03:31+00:00 WHDREO                                  1.0MB     1s unchanged=False
- `11:17:23` 2026-12-15T11:03:33+00:00 WORLD                                   6.4MB     1s unchanged=False
- `11:17:23` 2026-12-15T11:03:34+00:00 WPAIAX                                  1.1MB     1s unchanged=False
- `11:17:23` 2026-12-15T11:03:35+00:00 WPCPER                                  0.5MB     0s unchanged=False
- `11:17:23` 2026-12-15T11:03:37+00:00 WPFXI                                  18.5MB     1s unchanged=False
- `11:17:23` refresh cut (copy kept): [["PIP", {"at": "2026-12-15T10:56:13+00:00", "mb": 2351, "s": 540}]]
- `11:17:23` manifest written 2026-12-15 11:03:38+00:00: {"as_of": "2026-12-15T11:03:37+00:00", "engine": "justhodl-imf-full", "version": "1.1.0", "flows_catalog": 234, "flows_banked": 234, "vintages_banked": 126, "gb": 38.83, "obs_hint": 371056137, "lastN_partial": 0, "queue_left": 0, "failures": 3, "phase": "COMPLETE", "redrain": {"started": "2026-12-15T10:03:05+00:00", "flows": 108, "finished": "2026-12-15T11:03:37+00:00"}, "last_link": {"at": "2026-12-15T11:03:37+00:00", "elapsed_s": 399.8, "flows_done": 9, "deferred": 0, "queue_left": 0, "chain_depth": 9}, "refreshed_since_redrain": 104}
- `11:17:23` ✅ manifest as_of moved to 2026-12-15T11:03:37+00:00
- `11:17:23` parked tickets for this engine: 0
