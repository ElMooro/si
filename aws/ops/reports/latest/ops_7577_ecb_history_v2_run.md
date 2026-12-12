# ops 7577 - ECB history 2.0 run

**Status:** failure  
**Duration:** 69.8s  
**Finished:** 2026-12-12T06:16:21+00:00  

## Data

| code_sha | errors | fresh | generated | last_modified | total |
|---|---|---|---|---|---|
| 7YHi8fSeQUty |  |  |  | 2026-12-12T06:13:55.000+0000 |  |
|  | [{"id": "spf_longterm", "error": "ValueError"}] | 103 | 2026-12-12T06:16:20.760580+00:00 |  | 108 |

## Log
- `06:16:20` invoke: status 200  {"statusCode": 200, "body": "{\"series\": 108, \"fresh\": 103, \"errors\": 1}"}
## Series the page reads

- `06:16:21` gdp_yoy                fresh       2026-Q3    1.28608  first 1997-Q1  MNA/Q.Y.I10.W2.S1.S1.B.B1GQ._Z._Z._Z.EUR.LR.GY
- `06:16:21` hicp_headline          fresh       2026-11    3.7  first 1997-01  HICP/M.U2.N.000000.4D0.ANR
- `06:16:21` hicp_core              fresh       2026-11    2.4  first 1997-01  HICP/M.U2.N.XEF000.4D0.ANR
- `06:16:21` hicp_services          fresh       2026-11    3.1  first 2018-02  HICP/M.U2.N.SERV00.4D0.ANR
- `06:16:21` hicp_energy            fresh       2026-11    18.1  first 2018-02  HICP/M.U2.N.NRGY00.4D0.ANR
- `06:16:21` indprod_core           fresh       2026-09    97.5  first 1997-01  STBS/M.I10.Y.PROD.NS0020.4D0.N.IX
- `06:16:21` indprod_core_yoy       fresh       2026-09    -1.0152  first 1998-01  Exact same calendar month one year earlier
- `06:16:21` retail_turnover        fresh       2026-10    104.3  first 2000-01  https://ec.europa.eu/eurostat/databrowser/view/sts_trtu_m/default/tabl
- `06:16:21` conf_esi               fresh       2026-11    95.8  first 1980-01  https://ec.europa.eu/eurostat/databrowser/view/ei_bssi_m_r2/default/ta
- `06:16:21` real_m1_growth         fresh       2026-10    -1.5225  first 1997-01  (1 + nominal M1 growth) / (1 + HICP inflation) - 1, matched calendar m
- `06:16:21` unemployment_ea        fresh       2026-10    6.6  first 2000-01  LFSI/M.I10.S.UNEHRT.TOTAL0.15_74.T
- `06:16:21` wages_negotiated       fresh       2026-09    2.58  first 1997-01  INW/M.U2.N.INWR.000000.4F0.GY.IX
- `06:16:21` dfr                    fresh       2026-12-12 2.5  first 1999-01-01  FM/D.U2.EUR.4F.KR.DFR.LEV
- `06:16:21` estr                   fresh       2026-12-10 2.443  first 2019-10-01  EST/B.EU000A2X2A25.WT
- `06:16:21` euribor_3m             fresh       2026-11    2.78748  first 1997-01  FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA
- `06:16:21` m3_yoy                 fresh       2026-10    3.56242  first 1997-01  BSI/M.U2.Y.V.M30.X.I.U2.2300.Z01.A
- `06:16:21` nfc_loans_yoy          fresh       2026-10    4.47473  first 2004-01  BSI/M.U2.Y.U.A20.A.I.U2.2240.Z01.A
- `06:16:21` hh_loans_yoy           fresh       2026-10    3.16547  first 2004-01  BSI/M.U2.Y.U.A20.A.I.U2.2250.Z01.A
- `06:16:21` yc_1y                  fresh       2026-12-10 2.94933  first 2004-09-06  YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_1Y
- `06:16:21` yc_1y1y                fresh       2026-12-10 2.9998  first 2004-09-06  (1 + 2y spot)^2 / (1 + 1y spot) - 1, same day
- `06:16:21` spf_longterm           unavailable None       None  first None  SPF/Q.U2.HICP.POINT.LT.Q.AVG
- `06:16:21` euribor_ois_bp         fresh       2026-11    42.8  first 2020-01  Euribor 3M monthly average minus the month's average of the 3M compoun
- `06:16:21` it_de_10y_bp           fresh       2026-11    120.4  first 1997-01  ECB long-term interest rates for convergence purposes, same month, tim
- `06:16:21` fr_de_10y_bp           fresh       2026-11    151.7  first 1997-01  ECB long-term interest rates for convergence purposes, same month, tim
- `06:16:21` es_de_10y_bp           fresh       2026-11    59.5  first 1997-01  ECB long-term interest rates for convergence purposes, same month, tim
- `06:16:21` pt_de_10y_bp           fresh       2026-11    44.6  first 1997-01  ECB long-term interest rates for convergence purposes, same month, tim
- `06:16:21` gr_de_10y_bp           fresh       2026-11    89.7  first 1997-01  ECB long-term interest rates for convergence purposes, same month, tim
## Everything not fresh

- `06:16:21` balance_sheet                unvalidated 2026-06-01 legacy archive lacks unit metadata
- `06:16:21` esi                          unvalidated 2026-12-11 legacy archive lacks unit metadata
- `06:16:21` excess_liquidity             unvalidated 2026-06-08 legacy archive lacks unit metadata
- `06:16:21` spf_longterm                 unavailable None ValueError
- `06:16:21` t2_de_minus_it               unvalidated 2026-04-01 legacy archive lacks unit metadata
- `06:16:21` ✗ not fresh: spf_longterm
