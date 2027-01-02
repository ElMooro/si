# ops 7212 - why the China liquidity engine refuses to publish (read only)

**Status:** success  
**Duration:** 4.0s  
**Finished:** 2026-12-03T15:32:55+00:00  

## Data

| cap | failure_contexts | recorded_per_context | requests_in_last_run | runs_seen |
|---|---|---|---|---|
| 64 | 4 | 43 | 43 | 4 |

## Log
## A. the engine and its documents

- `15:32:52` code last changed 2026-09-30T22:51:55; timeout 120s; memory 256 MB; environment variable NAMES: ['FRED_API_KEY', 'TELEGRAM_CHAT_ID', 'TELEGRAM_TOKEN']
- `15:32:52` NBS_TSF_MONTHLY set: False
- `15:32:52` data/china-liquidity.json                written 2026-11-12T14:31:29, 4,018,933 B
- `15:32:52` data/china-liquidity-history.json        written 2026-11-12T14:31:29, 30,469 B
- `15:32:52` pboc/afre-flow-cache.json                written 2026-11-12T14:31:29, 226 B
## B. the last runs' own failure context

- `15:32:53` 4 runs in the last log streams; 4 with a failure context
- `15:32:53` 2026-12-02T13:32:06  stage calculate_sources | EvidenceError: Undeclared provider request | requests recorded 40 | staged outputs ['pboc/afre-flow-cache.json']
- `15:32:53` 2026-12-02T14:31:26  stage calculate_sources | EvidenceError: Undeclared provider request | requests recorded 41 | staged outputs ['pboc/afre-flow-cache.json']
- `15:32:53` 2026-12-03T13:32:05  stage calculate_sources | EvidenceError: Undeclared provider request | requests recorded 41 | staged outputs ['pboc/afre-flow-cache.json']
- `15:32:53` 2026-12-03T14:31:26  stage calculate_sources | EvidenceError: Undeclared provider request | requests recorded 43 | staged outputs ['pboc/afre-flow-cache.json']
## C. the requests of the latest run, in order

- `15:32:55` 3,722 records kept under the engine's private folder; 43 request records from the run that began 2026-12-03T14:30:03
- `15:32:55`    1. 14:30:06  api.stlouisfed.org/fred/series                       MANMM101CNM189S                              -> http_response 200
- `15:32:55`    2. 14:30:08  api.stlouisfed.org/fred/series/observations          MANMM101CNM189S                              -> http_response 200
- `15:32:55`    3. 14:30:10  api.stlouisfed.org/fred/series                       MANMM101CNQ189S                              -> http_response 200
- `15:32:55`    4. 14:30:15  api.stlouisfed.org/fred/series/observations          MANMM101CNQ189S                              -> http_response 200
- `15:32:55`    5. 14:30:16  api.stlouisfed.org/fred/series                       MYAGM2CNM189N                                -> http_response 200
- `15:32:55`    6. 14:30:21  api.stlouisfed.org/fred/series/observations          MYAGM2CNM189N                                -> http_response 200
- `15:32:55`    7. 14:30:22  api.stlouisfed.org/fred/series                       MABMM301CNM189S                              -> http_response 200
- `15:32:55`    8. 14:30:23  api.stlouisfed.org/fred/series/observations          MABMM301CNM189S                              -> http_response 200
- `15:32:55`    9. 14:30:27  api.stlouisfed.org/fred/series                       MABMM301CNQ189S                              -> http_response 200
- `15:32:55`   10. 14:30:28  api.stlouisfed.org/fred/series/observations          MABMM301CNQ189S                              -> http_response 200
- `15:32:55`   11. 14:30:34  api.stlouisfed.org/fred/series                       IR3TIB01CNM156N                              -> http_response 200
- `15:32:55`   12. 14:30:35  api.stlouisfed.org/fred/series/observations          IR3TIB01CNM156N                              -> http_response 200
- `15:32:55`   13. 14:30:36  api.stlouisfed.org/fred/series                       IR3TIB01CNM156S                              -> http_response 400
- `15:32:55`   14. 14:30:36  api.stlouisfed.org/fred/series/observations          IR3TIB01CNM156S                              -> http_response 400
- `15:32:55`   15. 14:30:37  api.stlouisfed.org/fred/series                       DEXCHUS                                      -> http_response 200
- `15:32:55`   16. 14:30:37  api.stlouisfed.org/fred/series/observations          DEXCHUS                                      -> http_response 200
- `15:32:55`   17. 14:30:43  api.stlouisfed.org/fred/series                       PCOPPUSDM                                    -> http_response 200
- `15:32:55`   18. 14:30:44  api.stlouisfed.org/fred/series/observations          PCOPPUSDM                                    -> http_response 200
- `15:32:55`   19. 14:30:45  api.stlouisfed.org/fred/series                       IQ12260                                      -> http_response 200
- `15:32:55`   20. 14:30:46  api.stlouisfed.org/fred/series/observations          IQ12260                                      -> http_response 200
- `15:32:55`   21. 14:30:48  api.stlouisfed.org/fred/series                       GOLDAMGBD228NLBM                             -> http_response 400
- `15:32:55`   22. 14:30:49  api.stlouisfed.org/fred/series/observations          GOLDAMGBD228NLBM                             -> http_response 400
- `15:32:55`   23. 14:30:50  api.db.nomics.world/v22/series/NBS/A_A0L08                                                        -> http_response 200
- `15:32:55`   24. 14:30:51  www.pbc.gov.cn/en/3688247/3688978/3709140/index.html                                              -> http_response 200
- `15:32:55`   25. 14:30:53  www.pbc.gov.cn/en/3688247/3688978/3709140/5841368/in                                              -> http_response 200
- `15:32:55`   26. 14:30:56  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/diaochatongjisi/11621 -> http_response 200
- `15:32:55`   27. 14:31:00  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/diaochatongjisi/11621 -> http_response 404
- `15:32:55`   28. 14:31:03  www.pbc.gov.cn/diaochatongjisi/116219/116225/index_1                                              -> http_response 404
- `15:32:55`   29. 14:31:04  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/diaochatongjisi/11621 -> http_response 404
- `15:32:55`   30. 14:31:06  www.pbc.gov.cn/diaochatongjisi/116219/116225/index_2                                              -> http_response 404
- `15:32:55`   31. 14:31:07  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/diaochatongjisi/11621 -> transport_error
- `15:32:55`   32. 14:31:13  www.pbc.gov.cn/diaochatongjisi/116219/116319/index.h                                              -> http_response 200
- `15:32:55`   33. 14:31:18  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/diaochatongjisi/11621 -> http_response 200
- `15:32:55`   34. 14:31:21  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/diaochatongjisi/11621 -> http_response 200
- `15:32:55`   35. 14:31:24  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/rmyh/109339/index.htm -> http_response 200
- `15:32:55`   36. 14:31:26  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/publish/main/926/inde -> budget_not_attempted
- `15:32:55`   37. 14:31:26  www.pbc.gov.cn/publish/main/926/index.html                                                        -> budget_not_attempted
- `15:32:55`   38. 14:31:26  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/rmyh/109342/index.htm -> budget_not_attempted
- `15:32:55`   39. 14:31:26  www.pbc.gov.cn/rmyh/109342/index.html                                                             -> budget_not_attempted
- `15:32:55`   40. 14:31:26  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/publish/main/933/inde -> budget_not_attempted
- `15:32:55`   41. 14:31:26  www.pbc.gov.cn/publish/main/933/index.html                                                        -> budget_not_attempted
- `15:32:55`   42. 14:31:26  justhodl-data-proxy.raafouis.workers.dev/gov         https://www.pbc.gov.cn/goutongjiaoliu/113456 -> budget_not_attempted
- `15:32:55`   43. 14:31:26  www.pbc.gov.cn/goutongjiaoliu/113456/2986536/index.h                                              -> budget_not_attempted
- `15:32:55` requests by source: {'api.stlouisfed.org': 22, 'www.pbc.gov.cn': 20, 'api.db.nomics.world': 1}
- `15:32:55` fields of a request record: ['request', 'requested_at', 'status']
- `15:32:55` the last request recorded: www.pbc.gov.cn/goutongjiaoliu/113456/2986536/index.html  -> budget_not_attempted
- `15:32:55` ✅ the run stops at request 44 - below the cap: the next request is one its declared list does not allow
