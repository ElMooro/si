# ops 7578 - ECB history recheck

**Status:** failure  
**Duration:** 36.4s  
**Finished:** 2026-12-12T06:26:49+00:00  

## Data

| errors | fresh | last_modified | total |
|---|---|---|---|
|  |  | 2026-12-12T06:25:13.000+0000 |  |
| [{"id": "spf_longterm", "error": "ValueError"}] | 105 |  | 108 |

## Log
## CSV shapes

- `06:26:15` SPF/Q.U2.HICP.POINT.LT.Q.AVG: 106 rows, {'UNIT': {'PCPA': 106}, 'UNIT_MULT': {'0': 106}, 'FREQ': {'Q': 106}, 'OBS_STATUS': {'F': 106}}, duplicate periods 0, first 1999-Q1
- `06:26:17` HICP/M.U2.N.SERV00.4D0.ANR: 359 rows, {'UNIT': {'PCCH': 359}, 'UNIT_MULT': {'0': 359}, 'FREQ': {'M': 359}, 'OBS_STATUS': {'Q': 47, 'D': 204, 'B': 2, 'A': 105, 'E': 1}}, duplicate periods 0, first 1997-01
- `06:26:20` ILM/D.U2.C.EXLIQ.U2.EUR: 805 rows, {'UNIT': {'EUR': 805}, 'UNIT_MULT': {'6': 805}, 'FREQ': {'D': 805}, 'OBS_STATUS': {'A': 587, 'R': 218}}, duplicate periods 0, first 2024-09-27
## Engine run

- `06:26:48` invoke: 200 {"statusCode": 200, "body": "{\"series\": 108, \"fresh\": 105, \"errors\": 1}"}
- `06:26:49` not fresh: esi                      unvalidated 2026-12-11 legacy archive lacks unit metadata
- `06:26:49` not fresh: spf_longterm             unavailable None ValueError
- `06:26:49` not fresh: t2_de_minus_it           unvalidated 2026-04-01 legacy archive lacks unit metadata
- `06:26:49` spf_longterm       unavailable None None first None
- `06:26:49` excess_liquidity   fresh 2026-12-10 2034.263 first 2024-09-27
- `06:26:49` balance_sheet      fresh 2026-12-04 5891.667 first 1999-01-01
- `06:26:49` indprod_total      fresh 2026-09 98.5 first 1997-01
- `06:26:49` indprod_energy     fresh 2026-09 103.1 first 1997-01
- `06:26:49` manuf_turnover     fresh 2026-09 122.3 first 2000-01
- `06:26:49` hicp_services      fresh 2026-11 3.1 first 2018-02
- `06:26:49` ✗ still not fresh: ['spf_longterm']
