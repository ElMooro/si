# ops 7575 - ECB dataflows and Eurostat tables

**Status:** success  
**Duration:** 238.5s  
**Finished:** 2026-12-12T05:56:57+00:00  

## Log
## ECB dataflows

- `05:52:59` 106 dataflows
- `05:52:59`   CPP: Commercial Property Price Statistics
- `05:52:59`   EST: Euro Short-Term Rate
- `05:52:59`   EWT: ECB wage tracker
- `05:52:59`   HICP: Indices of Consumer Prices
- `05:52:59`   ICP: Indices of Consumer prices
- `05:52:59`   INW: Indicator of negotiated wage rates
- `05:52:59`   RESC: Commercial Property Prices
- `05:52:59`   RPP: Residential Property Price Index Statistics
- `05:52:59`   STBS: Short-Term Business Statistics
- `05:52:59`   STS: Short-Term Statistics
## Likely keys

- `05:53:00` ICP/M.U2.N.000000.4.ANR: [('2025-12', '1.9', 'HICP - Overall index')]
- `05:53:02` ICP/M.I10.N.000000.4.ANR: HTTP Error 404: Not Found
- `05:53:04` HICP/M.U2.N.000000.4.ANR: HTTP Error 404: Not Found
- `05:53:08` HICP/M.I10.N.000000.4.ANR: HTTP Error 404: Not Found
- `05:53:09` ICP/M.U2.N.TOT000.4.ANR: HTTP Error 404: Not Found
- `05:53:10` ICP/M.U2.N.CP0000.4.ANR: HTTP Error 404: Not Found
- `05:53:12` STS/M.I10.Y.PROD.NS0020.4.000: HTTP Error 404: Not Found
- `05:53:14` STS/M.U2.Y.PROD.NS0020.4.000: HTTP Error 404: Not Found
- `05:53:15` STS/M.I10.Y.PROD.2B_C00.4.000: HTTP Error 404: Not Found
- `05:53:17` STS/M.I9.Y.PROD.2B_C00.4.000: [('2025-09', '98.8', '')]
- `05:53:18` STS/Q.I10.N.INWR.000000.3.ANR: HTTP Error 404: Not Found
- `05:54:23` HICP area U2: 3364 series; newest periods ['2026-06', '2026-10', '2026-11']
- `05:54:23`     HICP.A.U2.N.091290.4D0.INW 2026 = 0.68 
- `05:54:23`     HICP.A.U2.N.091290.4D0.INX 2025 = 100 
- `05:54:23`     HICP.M.U2.N.044320.4D0.INX 2026-10 = 107.31 
- `05:54:23`     HICP.M.U2.N.056000.4D0.INX 2026-10 = 102.27 
- `05:54:23`     HICP.A.U2.N.011480.4D0.INW 2026 = 2.25 
- `05:54:23`     HICP.A.U2.N.011480.4D0.INX 2025 = 100 
- `05:54:23`     HICP.M.U2.N.011400.4D0.INX 2026-10 = 99.82 
- `05:54:23`     HICP.M.U2.N.045210.4D0.INX 2026-10 = 117.58 
- `05:54:23`     HICP.M.U2.N.097100.4D0.ANR 2026-10 = 0.8 
- `05:54:23`     HICP.M.U2.N.FUELL0.4D0.CTR 2026-10 = 38.3 
- `05:54:23`     HICP.M.U2.N.FUELL0.4D0.CTX 2026-10 = 136.31 
- `05:54:23`     HICP.M.U2.N.RECR01.4D0.ANR 2026-10 = 6 
- `05:55:34` HICP area I10: 471 series; newest periods ['2024', '2025', '2026-10']
- `05:55:34`     HICP.A.I10.N.083910.4D0.AVR 2025 = 0.8 
- `05:55:34`     HICP.A.I10.N.RECR02.4D0.AVR 2025 = 3.8 
- `05:55:34`     HICP.A.I10.N.074920.4D0.AVR 2025 = 2.7 
- `05:55:34`     HICP.A.I10.N.032110.4D0.AVR 2025 = -0.1 
- `05:55:34`     HICP.A.I10.N.062320.4D0.AVR 2025 = 10.5 
- `05:55:34`     HICP.A.I10.N.031220.4D0.AVR 2025 = 0.4 
- `05:55:34`     HICP.A.I10.N.041100.4D0.AVR 2025 = 3 
- `05:55:34`     HICP.A.I10.N.097000.4D0.AVR 2025 = 2 
- `05:55:34`     HICP.A.I10.N.102000.4D0.AVR 2025 = 3.6 
- `05:55:34`     HICP.A.I10.N.073110.4D0.AVR 2025 = 3.5 
- `05:55:34`     HICP.A.I10.N.IGOODS.4D0.AVR 2025 = 0 
- `05:55:34`     HICP.A.I10.N.121400.4D0.AVR 2025 = 8.2 
- `05:56:40` HICP area I9: 4 series; newest periods ['2026-10']
- `05:56:40`     HICP.M.I9.N.000000.4D0.CTR 2026-10 = 4.3 
- `05:56:40`     HICP.M.I9.N.000000.4D0.CTX 2026-10 = 105.03 
- `05:56:40`     HICP.M.I9.N.000000.4D0.ANR 2026-10 = 4 
- `05:56:40`     HICP.M.I9.N.000000.4D0.INX 2026-10 = 104.78 
- `05:56:42` INW area U2: 6 series; newest periods ['2025', '2026-09', '2026-Q3']
- `05:56:42`     INW.A.U2.N.INWR.000000.4F0.GY.IX 2025 = 2.85 
- `05:56:42`     INW.A.U2.N.INWX.000000.4F0.GY.IX 2025 = 3.89 
- `05:56:42`     INW.M.U2.N.INWR.000000.4F0.GY.IX 2026-09 = 2.58 
- `05:56:42`     INW.M.U2.N.INWX.000000.4F0.GY.IX 2026-09 = 2.52 
- `05:56:42`     INW.Q.U2.N.INWR.000000.4F0.GY.IX 2026-Q3 = 2.57 
- `05:56:42`     INW.Q.U2.N.INWX.000000.4F0.GY.IX 2026-Q3 = 2.5 
- `05:56:44` INW area I10: 6 series; newest periods ['2025', '2026-09', '2026-Q3']
- `05:56:44`     INW.A.I10.N.INWR.000000.4F0.GY.IX 2025 = 2.85 
- `05:56:44`     INW.A.I10.N.INWX.000000.4F0.GY.IX 2025 = 3.89 
- `05:56:44`     INW.M.I10.N.INWR.000000.4F0.GY.IX 2026-09 = 2.58 
- `05:56:44`     INW.M.I10.N.INWX.000000.4F0.GY.IX 2026-09 = 2.52 
- `05:56:44`     INW.Q.I10.N.INWR.000000.4F0.GY.IX 2026-Q3 = 2.57 
- `05:56:44`     INW.Q.I10.N.INWX.000000.4F0.GY.IX 2026-Q3 = 2.5 
- `05:56:45` INW area I9: 2 series; newest periods ['2025', '2025-Q4']
- `05:56:45`     INW.A.I9.N.INWR.000000.4F0.GY.IX 2025 = 2.81 
- `05:56:45`     INW.Q.I9.N.INWR.000000.4F0.GY.IX 2025-Q4 = 2.95 
## Eurostat

- `05:56:46` ei_bssi_m_r2 EA20: {}  (dims {'freq': 1, 'indic': 1, 's_adj': 1, 'geo': 1, 'time': 2})
- `05:56:47` ei_bssi_m_r2 EA21: {'2026-10': 96.5, '2026-11': 95.8}  (dims {'freq': 1, 'indic': 1, 's_adj': 1, 'geo': 1, 'time': 2})
- `05:56:48` ei_bssi_m_r2 EA: {}  (dims {'freq': 1, 'indic': 1, 's_adj': 1, 'geo': 0, 'time': 2})
- `05:56:48` sts_inpr_m EA20: {'2026-09': 97.6}  (dims {'freq': 1, 'indic_bt': 1, 'nace_r2': 1, 's_adj': 1, 'unit': 1, 'geo': 1, 'time': 2})
- `05:56:49` sts_inpr_m EA21: {'2026-09': 97.5}  (dims {'freq': 1, 'indic_bt': 1, 'nace_r2': 1, 's_adj': 1, 'unit': 1, 'geo': 1, 'time': 2})
- `05:56:50` sts_inpr_m EA: {}  (dims {'freq': 1, 'indic_bt': 1, 'nace_r2': 1, 's_adj': 1, 'unit': 1, 'geo': 0, 'time': 2})
- `05:56:51` sts_trtu_m EA20: {'2026-09': 103.7, '2026-10': 104.1}  (dims {'freq': 1, 'indic_bt': 1, 'nace_r2': 1, 's_adj': 1, 'unit': 1, 'geo': 1, 'time': 2})
- `05:56:52` sts_trtu_m EA21: {'2026-09': 103.9, '2026-10': 104.3}  (dims {'freq': 1, 'indic_bt': 1, 'nace_r2': 1, 's_adj': 1, 'unit': 1, 'geo': 1, 'time': 2})
- `05:56:53` sts_trtu_m EA: {}  (dims {'freq': 1, 'indic_bt': 1, 'nace_r2': 1, 's_adj': 1, 'unit': 1, 'geo': 0, 'time': 2})
- `05:56:53` prc_hicp_manr EA20: {'2025-11': 2.1, '2025-12': 2.0}  (dims {'freq': 1, 'unit': 1, 'coicop': 1, 'geo': 1, 'time': 2})
- `05:56:54` prc_hicp_manr EA21: {}  (dims {'freq': 1, 'unit': 1, 'coicop': 1, 'geo': 0, 'time': 2})
- `05:56:55` prc_hicp_manr EA: {'2025-11': 2.1, '2025-12': 2.0}  (dims {'freq': 1, 'unit': 1, 'coicop': 1, 'geo': 1, 'time': 2})
- `05:56:55` prc_hicp_minr EA20: 2 
- `05:56:56` prc_hicp_minr EA21: 2 
- `05:56:57` prc_hicp_minr EA: 2 
- `05:56:57` ✅ probed
