# ops 7213 - the China liquidity engine with its repaired transport, on today's sources (dry run)

**Status:** success  
**Duration:** 39.9s  
**Finished:** 2026-12-03T15:45:28+00:00  

## Data

| caught_writes | completed | gone_at_edge | no_room | off_site_not_asked | out_of_time | requests | seconds |
|---|---|---|---|---|---|---|---|
| 82 | True | 4 | 0 | 0 | 0 | 37 | 39 |

## Log
- `15:44:49` FRED key present in the function's configuration: True (held in memory only)
## A. the run

- `15:45:28` completed in 39 s: {"published": true, "contract": "china-liquidity-research.v1", "provider_attempts": 37, "portfolio_action": "WAIT", "multiple_head_atomic": false}
- `15:45:28` declined by the transport (never asked): {"gone_at_edge": 4, "no_room": 0, "off_site": 0, "out_of_time": 0}
## B. its requests, in order

- `15:45:28`    1. 15:44:49  api.stlouisfed.org/fred/series                     MANMM101CNM189S                                -> http_response 200
- `15:45:28`    2. 15:44:50  api.stlouisfed.org/fred/series/observations        MANMM101CNM189S                                -> http_response 200
- `15:45:28`    3. 15:44:50  api.stlouisfed.org/fred/series                     MANMM101CNQ189S                                -> http_response 200
- `15:45:28`    4. 15:44:51  api.stlouisfed.org/fred/series/observations        MANMM101CNQ189S                                -> http_response 200
- `15:45:28`    5. 15:44:51  api.stlouisfed.org/fred/series                     MYAGM2CNM189N                                  -> http_response 200
- `15:45:28`    6. 15:44:51  api.stlouisfed.org/fred/series/observations        MYAGM2CNM189N                                  -> http_response 200
- `15:45:28`    7. 15:44:51  api.stlouisfed.org/fred/series                     MABMM301CNM189S                                -> http_response 200
- `15:45:28`    8. 15:44:52  api.stlouisfed.org/fred/series/observations        MABMM301CNM189S                                -> http_response 200
- `15:45:28`    9. 15:44:52  api.stlouisfed.org/fred/series                     MABMM301CNQ189S                                -> http_response 200
- `15:45:28`   10. 15:44:52  api.stlouisfed.org/fred/series/observations        MABMM301CNQ189S                                -> http_response 200
- `15:45:28`   11. 15:44:53  api.stlouisfed.org/fred/series                     IR3TIB01CNM156N                                -> http_response 200
- `15:45:28`   12. 15:44:53  api.stlouisfed.org/fred/series/observations        IR3TIB01CNM156N                                -> http_response 200
- `15:45:28`   13. 15:44:53  api.stlouisfed.org/fred/series                     IR3TIB01CNM156S                                -> http_response 400
- `15:45:28`   14. 15:44:54  api.stlouisfed.org/fred/series/observations        IR3TIB01CNM156S                                -> http_response 400
- `15:45:28`   15. 15:44:54  api.stlouisfed.org/fred/series                     DEXCHUS                                        -> http_response 200
- `15:45:28`   16. 15:44:54  api.stlouisfed.org/fred/series/observations        DEXCHUS                                        -> http_response 200
- `15:45:28`   17. 15:44:55  api.stlouisfed.org/fred/series                     PCOPPUSDM                                      -> http_response 200
- `15:45:28`   18. 15:44:55  api.stlouisfed.org/fred/series/observations        PCOPPUSDM                                      -> http_response 200
- `15:45:28`   19. 15:44:55  api.stlouisfed.org/fred/series                     IQ12260                                        -> http_response 200
- `15:45:28`   20. 15:44:56  api.stlouisfed.org/fred/series/observations        IQ12260                                        -> http_response 200
- `15:45:28`   21. 15:44:56  api.stlouisfed.org/fred/series                     GOLDAMGBD228NLBM                               -> http_response 400
- `15:45:28`   22. 15:44:56  api.stlouisfed.org/fred/series/observations        GOLDAMGBD228NLBM                               -> http_response 400
- `15:45:28`   23. 15:44:57  api.db.nomics.world/v22/series/NBS/A_A0L08                                                        -> http_response 200
- `15:45:28`   24. 15:45:02  www.pbc.gov.cn/en/3688247/3688978/3709140/index.ht                                                -> http_response 200
- `15:45:28`   25. 15:45:03  www.pbc.gov.cn/en/3688247/3688978/3709140/5841368/                                                -> http_response 200
- `15:45:28`   26. 15:45:04  justhodl-data-proxy.raafouis.workers.dev/gov       /diaochatongjisi/116219/116225/index.html      -> http_response 200
- `15:45:28`   27. 15:45:08  justhodl-data-proxy.raafouis.workers.dev/gov       /diaochatongjisi/116219/116225/index_1.html    -> http_response 404
- `15:45:28`   28. 15:45:11  justhodl-data-proxy.raafouis.workers.dev/gov       /diaochatongjisi/116219/116225/index_2.html    -> http_response 404
- `15:45:28`   29. 15:45:13  justhodl-data-proxy.raafouis.workers.dev/gov       /diaochatongjisi/116219/116319/index.html      -> http_response 200
- `15:45:28`   30. 15:45:14  justhodl-data-proxy.raafouis.workers.dev/gov       /diaochatongjisi/116219/index.html             -> http_response 200
- `15:45:28`   31. 15:45:15  justhodl-data-proxy.raafouis.workers.dev/gov       /diaochatongjisi/116219/116225/202611041614308 -> http_response 200
- `15:45:28`   32. 15:45:18  justhodl-data-proxy.raafouis.workers.dev/gov       /rmyh/109339/index.html                        -> http_response 200
- `15:45:28`   33. 15:45:19  justhodl-data-proxy.raafouis.workers.dev/gov       /publish/main/926/index.html                   -> http_response 404
- `15:45:28`   34. 15:45:21  justhodl-data-proxy.raafouis.workers.dev/gov       /rmyh/109342/index.html                        -> http_response 200
- `15:45:28`   35. 15:45:23  justhodl-data-proxy.raafouis.workers.dev/gov       /publish/main/933/index.html                   -> http_response 404
- `15:45:28`   36. 15:45:25  justhodl-data-proxy.raafouis.workers.dev/gov       /goutongjiaoliu/113456/2986536/index.html      -> http_response 200
- `15:45:28`   37. 15:45:27  justhodl-data-proxy.raafouis.workers.dev/gov       /AiWza/index.html                              -> http_response 200
- `15:45:28` 37 requests recorded (the run is refused at 64): by source {'api.stlouisfed.org': 22, 'api.db.nomics.world': 1, 'www.pbc.gov.cn': 14}; by outcome {'http_response 200': 29, 'http_response 400': 4, 'http_response 404': 4}
- `15:45:28` first to last request: 38 s (asking stops at 80 s; the last write must begin before 95 s); whole run 39 s
## C. what it would publish, beside the document of 2026-11-12

- `15:45:28`     generated_at         published 11-12: 2026-11-12T14:30:03                today: 2026-12-03T15:44:49
- `15:45:28`     regime               published 11-12: WAIT                               today: WAIT
- `15:45:28`     m1_yoy_pct           published 11-12: None                               today: None
- `15:45:28`     m2_yoy_pct           published 11-12: None                               today: None
- `15:45:28`     credit_impulse_pp    published 11-12: None                               today: None
- `15:45:28`     copper_yoy_pct       published 11-12: 44.806246683209565                 today: 35.08458150210303
- `15:45:28`     cn_flow_period       published 11-12: None                               today: None
- `15:45:28`     cn_flow_trn_cny      published 11-12: None                               today: None
- `15:45:28`     cn_yoy_delta_trn     published 11-12: None                               today: None
- `15:45:28`     cn_via               published 11-12: direct                             today: edge
- `15:45:28`     cn_error             published 11-12: item fetched, flow pattern not fou today: item fetched, flow pattern not found (head recorded)
- `15:45:28`     cn_title             published 11-12: 2026年前三季度地区社会融资规模增量统计表             today: 2026年前三季度地区社会融资规模增量统计表
- `15:45:28`     en_report            published 11-12: None                               today: None
- `15:45:28`     series_reviewed      published 11-12: 11                                 today: 11
- `15:45:28` top-level fields: 29 (published: 29); gone: none; new: none
- `15:45:28`     data/china-liquidity.json                4,029,035 B
- `15:45:28`     data/china-liquidity-history.json        30,736 B
- `15:45:28`     pboc/afre-flow-cache.json                226 B
- `15:45:28` ✅ the run completes on today's pages; nothing was written
