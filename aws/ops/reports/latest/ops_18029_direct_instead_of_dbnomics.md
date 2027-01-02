- old NZUP: 161 readings, last 2026-01-01 170.0
- old JPUP: 2 readings, last 2024-04-01 1784.6516531139714
**Status:** success  
**Duration:** 26.3s  
**Finished:** 2026-12-25T15:13:28+00:00  

## Log
- old EULTUR: 24 readings, last 2025-01-01 2.0
- old LUBR: 18 readings, last 2024-01-01 1163.0
- old ALRSYY: 237 readings, last 2025-09-01 7.0
- old FIWM: 120 readings, last 2024-10-01 104.6
- old BNINTR: 329 readings, last 2025-05-01 5.5
- old NAINTR: 402 readings, last 2025-02-01 6.75
- old MTCU: 94 readings, last 2026-04-01 43.8
- old KWCOP: 133 readings, last 2026-01-01 2.0743333333
- old swiss_reserves: 829 readings, last 2025-06-01 1019075.95359452
- old ea_reserves: 318 readings, last 2025-06-01 1713290.94817372
## at the publisher

NZUP|OECD.SDD.TPS,DSD_LFS@DF_IALFS_INDIC,1.0/NZL.UNE.PS._Z.N._T.Y15T64._Z.Q?format=csvfile|shared 161|equal 161|corr 1.0|from 1986-01-01|last 2026-07-01 165.0|old then (103.7, 103.7)
JPUP|OECD.SDD.TPS,DSD_LFS@DF_IALFS_INDIC,1.0/JPN.UNE.PS._Z.Y._T.Y_GE15._Z.Q?format=csvfile|shared 2|equal 0|corr None|from 1955-01-01|last 2026-07-01 1703.333|old then (1784.6516531139714, 1793.333)
JPUP|OECD.SDD.TPS,DSD_LFS@DF_IALFS_INDIC,1.0/JPN.UNE.PS._Z.Y._T.Y15T74._Z.Q?format=csvfile|shared 2|equal 0|corr None|from 1978-01-01|last 2026-07-01 1674.422|old then (1784.6516531139714, 1780.815)
EULTUR|OECD.CFE.EDS,DSD_REG_LABOUR@DF_LAB,/A.CTRY.EA21._Z.UNE_LT_RATE.Y_GT15._T.PT_LF_SUB?format=csvfile|shared 24|equal 24|corr 1.0|from 2002-01-01|last 2025-01-01 2.0|old then (3.8, 3.8)
- EULTUR une_ltu_a/A.Y15-74.LTU.PC_ACT.T.EA20?format=SDMX-CSV: HTTP Error 400: Bad Request
- EULTUR une_ltu_a/A.Y15-74.LTU.PC_ACT.T.EA21?format=SDMX-CSV: HTTP Error 400: Bad Request
- LUBR OECD.CFE.SMES,DSD_SMEE_FINANCING@DF_SMEE_SCOREBOARD,/LUX.BANKRUPTCIES._Z.T.NEW.ENT._Z?form: HTTP Error 404: Not Found
ALRSYY|sts_trtu_m/M.NETTUR.G47.CA.PCH_SM.AL?format=SDMX-CSV|shared 237|equal 237|corr 1.0|from 2006-01-01|last 2026-09-01 12.8|old then (7.0, 7.0)
ALRSYY|sts_trtu_m/M.VOL_SLS.G47.CA.PCH_SM.AL?format=SDMX-CSV|shared 237|equal 4|corr 0.93|from 2006-01-01|last 2026-09-01 6.6|old then (7.0, 6.6)
FIWM|sts_inlb_q/Q.WAGE.C.NSA.I21.FI?format=SDMX-CSV|shared 120|equal 119|corr 1.0|from 1995-01-01|last 2026-07-01 113.5|old then (104.6, 104.9)
MTCU|ei_bsin_q_r2/Q.BS-ICU-PC.SA.MT?format=SDMX-CSV|shared 94|equal 94|corr 1.0|from 2003-01-01|last 2026-04-01 43.8|old then (43.8, 43.8)
- MTCU ei_bsin_q_r2/Q.SA.BS-ICU-PC.MT?format=SDMX-CSV: HTTP Error 400: Bad Request
## our own copy of the IMF's file

- 15 candidates
NAINTR|lib:ns-imf-money/NAM.MFS162_RT_PT_A_PT.M Namibia: Lending rate|shared 402|equal 0|corr 0.9847|from 1991-01-01|last 2025-10-01 10.08686295|old then (6.75, 9.99870984)
swiss_reserves|lib:ns-imf-money/CHE.TRGMV_REVS_USD.M Switzerland: Total reserves with gold at market value|shared 829|equal 0|corr 0.9994|from 1950-12-01|last 2026-10-01 1065843662023.631|old then (1019075.95359452, 1019132295247.357)
BNINTR|lib:ns-imf-money/BRN.MFS135_RT_PT_A_PT.M Brunei: Deposit rate|shared 261|equal 0|corr None|from 2003-03-01|last 2026-07-01 0.265|old then (5.5, 0.355)
BNINTR|lib:ns-imf-money/BRN.MFS162_RT_PT_A_PT.M Brunei: Lending rate|shared 329|equal 329|corr 1.0|from 1998-01-01|last 2026-07-01 5.5|old then (5.5, 5.5)
ea_reserves|lib:ns-imf-money/G163.TRGMV_REVS_USD.M Euro Area: Total reserves with gold at market value|shared 318|equal 0|corr 1.0|from 1999-01-01|last 2026-01-01 2330909769669.379|old then (1713290.94817372, 1715328419353.614)
ea_reserves|lib:ns-imf-money/G163.RGV_REVS_FTO.M Euro Area: Gold held in reserves|shared 318|equal 0|corr -0.7416|from 1999-01-01|last 2026-01-01 347499000.0|old then (1713290.94817372, 346096000.0)
NAINTR|lib:ns-imf-money/NAM.MFS135_RT_PT_A_PT.M Namibia: Deposit rate|shared 402|equal 0|corr 0.9688|from 1991-01-01|last 2025-10-01 4.24894825|old then (6.75, 4.77613678)
swiss_reserves|lib:ns-imf-money/CHE.RXF11FX_REVS_USD.M Switzerland: Foreign currency reserves|shared 829|equal 0|corr 0.9993|from 1950-12-01|last 2026-10-01 920088226688.57|old then (1019075.95359452, 894234599913.68)
NAINTR|lib:ns-imf-money/NAM.GSTBILY_RT_PT_A_PT.M Namibia: Treasury bill rate|shared 394|equal 6|corr 0.9525|from 1991-09-01|last 2025-10-01 7.41|old then (6.75, 7.84)
swiss_reserves|lib:ns-imf-money/CHE.RGV_REVS_FTO.M Switzerland: Gold held in reserves|shared 829|equal 0|corr -0.7293|from 1950-12-01|last 2026-10-01 33435000.0|old then (1019075.95359452, 33435000.0)
swiss_reserves|lib:ns-imf-money/CHE.TRGNV_REVS_USD.M Switzerland: Total reserves with gold at national value|shared 829|equal 0|corr 1.0|from 1950-12-01|last 2026-10-01 1065931311234.37|old then (1019075.95359452, 1019075953594.523)
ea_reserves|lib:ns-imf-money/G163.RXF11_REVS_USD.M Euro Area: Reserves without gold|shared 318|equal 0|corr 0.9408|from 1999-01-01|last 2026-01-01 599687126619.379|old then (1713290.94817372, 577555124153.6136)
swiss_reserves|lib:ns-imf-money/CHE.RXF11_REVS_USD.M Switzerland: Reserves without gold|shared 829|equal 0|corr 0.9995|from 1950-12-01|last 2026-10-01 935004148273.6307|old then (1019075.95359452, 909216404497.3568)
ea_reserves|lib:ns-imf-money/G163.RXF11FX_REVS_USD.M Euro Area: Foreign currency reserves|shared 318|equal 0|corr 0.8079|from 1999-01-01|last 2026-01-01 336577000000.0|old then (1713290.94817372, 316343000000.0)
ea_reserves|lib:ns-imf-money/G163.TRGNV_REVS_USD.M Euro Area: Total reserves with gold at national value|shared 318|equal 0|corr 1.0|from 1999-01-01|last 2026-01-01 2365555126619.379|old then (1713290.94817372, 1713269124153.614)
