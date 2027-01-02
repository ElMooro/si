# 7049 - the BIS's dollar exchange rates for the sixteen currencies without a quote, 2026-11-29T17:27+00:00

**Status:** success  
**Duration:** 11.8s  
**Finished:** 2026-11-29T17:27:44+00:00  

## Log
## 1. Which request works

- `17:27:34` v1 monthly, every area, since 2015: {'seconds': 1.4, 'wire': 392150, 'bytes': 6751447, 'type': 'text/csv;charset=UTF-8'}; 52448 rows; columns ['FREQ', 'REF_AREA', 'CURRENCY', 'COLLECTION', 'UNIT_MULT', 'DECIMALS', 'AVAILABILITY', 'TITLE', 'TIME_PERIOD', 'OBS_VALUE', 'OBS_STATUS', 'OBS_PRE_BREAK', 'OBS_CONF']
- `17:27:36` v2 monthly, every area, since 2015: {'seconds': 1.2, 'wire': 392150, 'bytes': 6751447, 'type': 'text/csv;charset=UTF-8'}; 52448 rows; columns ['FREQ', 'REF_AREA', 'CURRENCY', 'COLLECTION', 'UNIT_MULT', 'DECIMALS', 'AVAILABILITY', 'TITLE', 'TIME_PERIOD', 'OBS_VALUE', 'OBS_STATUS', 'OBS_PRE_BREAK', 'OBS_CONF']
- `17:27:39` v2 monthly, stars, since 2015: {'seconds': 1.4, 'wire': 392150, 'bytes': 6751447, 'type': 'text/csv;charset=UTF-8'}; 52448 rows; columns ['FREQ', 'REF_AREA', 'CURRENCY', 'COLLECTION', 'UNIT_MULT', 'DECIMALS', 'AVAILABILITY', 'TITLE', 'TIME_PERIOD', 'OBS_VALUE', 'OBS_STATUS', 'OBS_PRE_BREAK', 'OBS_CONF']
- `17:27:40` ✅ the request to use: v1 monthly, every area, since 2015 (52448 rows, 6.8 MB, 1.4 s)
- `17:27:40` one row: {"FREQ": "M", "REF_AREA": "LR", "CURRENCY": "LRD", "COLLECTION": "E", "UNIT_MULT": "0", "DECIMALS": "6", "AVAILABILITY": "A", "TITLE": " Exchange rates against USD Liberia - Liberian dollar - Monthly - End of period", "TIME_PERIOD": "2015-01", "OBS_VALUE": "84.5", "OBS_STATUS": "A", "OBS_PRE_BREAK": "", "OBS_CONF": "F"}
## 2. What it holds

- `17:27:40` 192 areas; collections {'E': 26232, 'A': 26216}; the newest period of each area: [('2026-03', 1), ('2026-04', 2), ('2026-05', 2), ('2026-06', 2), ('2026-07', 8), ('2026-08', 27), ('2026-09', 51), ('2026-10', 77)]
- `17:27:40` areas whose newest period is before 2026-06: [('AF', '2021-05'), ('BO', '2026-04'), ('CD', '2026-01'), ('ET', '2025-09'), ('GH', '2026-01'), ('GN', '2021-05'), ('GW', '2017-12'), ('IQ', '2026-05'), ('IR', '2024-05'), ('LB', '2026-03'), ('LR', '2025-08'), ('LY', '2026-04'), ('MG', '2025-12'), ('MM', '2024-03'), ('MR', '2024-08'), ('MW', '2024-09'), ('MZ', '2025-08'), ('SD', '2023-02'), ('SL', '2025-04'), ('SS', '2025-05'), ('SV', '2017-12'), ('SY', '2017-07'), ('TZ', '2025-04'), ('UG', '2026-05'), ('VE', '2025-11'), ('YE', '2024-05'), ('ZW', '2023-12')]
- `17:27:40` areas with more than one currency code: {}
## 3. The sixteen (and Somalia)

- `17:27:40` AO AOA (BIS code AOA, A): 141 months 2015-01 to 2026-09; last 912.9234; unchanged for 0 months before it; against the dollar 1M -0.02% 3M -0.0% 12M -0.11%; last six [912.7856190476, 913.116, 912.8781363636, 912.6033913044, 912.7195714286, 912.9234]
- `17:27:40` AO AOA (BIS code AOA, E): 141 months 2015-01 to 2026-09; last 913.0; unchanged for 0 months before it; against the dollar 1M -0.01% 3M -0.05% 12M -0.11%; last six [913.116, 913.116, 912.57, 912.629, 912.912, 913.0]
- `17:27:40` AZ AZN (BIS code AZN, A): 140 months 2015-01 to 2026-08; last 1.7; unchanged for 101 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [1.7, 1.7, 1.7, 1.7, 1.7, 1.7]
- `17:27:40` AZ AZN (BIS code AZN, E): 140 months 2015-01 to 2026-08; last 1.7; unchanged for 101 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [1.7, 1.7, 1.7, 1.7, 1.7, 1.7]
- `17:27:40` BY BYN (BIS code BYN, A): 142 months 2015-01 to 2026-10; last 2.9462; unchanged for 0 months before it; against the dollar 1M 2.79% 3M -1.12% 12M 1.05%; last six [2.7596, 2.9066, 2.9133, 3.0396, 3.0285, 2.9462]
- `17:27:40` BY BYN (BIS code BYN, E): 142 months 2015-01 to 2026-10; last 2.9462; unchanged for 0 months before it; against the dollar 1M 2.79% 3M -1.12% 12M 1.05%; last six [2.7596, 2.9066, 2.9133, 3.0396, 3.0285, 2.9462]
- `17:27:40` ER ERN (BIS code ERN, A): 141 months 2015-01 to 2026-09; last 15.075; unchanged for 117 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [15.075, 15.075, 15.075, 15.075, 15.075, 15.075]
- `17:27:40` ER ERN (BIS code ERN, E): 141 months 2015-01 to 2026-09; last 15.075; unchanged for 117 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [15.075, 15.075, 15.075, 15.075, 15.075, 15.075]
- `17:27:40` IR IRR (BIS code IRR, A): 113 months 2015-01 to 2024-05; last 42000.0; unchanged for 68 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [42000.0, 42000.0, 42000.0, 42000.0, 42000.0, 42000.0]
- `17:27:40` IR IRR (BIS code IRR, E): 113 months 2015-01 to 2024-05; last 42000.0; unchanged for 69 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [42000.0, 42000.0, 42000.0, 42000.0, 42000.0, 42000.0]
- `17:27:40` KG KGS (BIS code KGS, A): 139 months 2015-01 to 2026-07; last 87.44959; unchanged for 0 months before it; against the dollar 1M 0.0% 3M -0.01% 12M -0.04%; last six [87.45, 87.449242, 87.441257, 87.439532, 87.44995, 87.44959]
- `17:27:40` KG KGS (BIS code KGS, E): 139 months 2015-01 to 2026-07; last 87.45; unchanged for 2 months before it; against the dollar 1M 0.0% 3M -0.02% 12M 0.0%; last six [87.45, 87.45, 87.4293, 87.45, 87.45, 87.45]
- `17:27:40` KP KPW: NOT in the BIS's file
- `17:27:40` MN MNT (BIS code MNT, A): 141 months 2015-01 to 2026-09; last 3595.442727; unchanged for 0 months before it; against the dollar 1M -0.03% 3M -0.52% 12M -0.05%; last six [3573.516364, 3576.064286, 3576.654762, 3586.774706, 3594.465714, 3595.442727]
- `17:27:40` MN MNT (BIS code MNT, E): 141 months 2015-01 to 2026-09; last 3595.63; unchanged for 0 months before it; against the dollar 1M -0.01% 3M -0.44% 12M -0.08%; last six [3576.22, 3575.93, 3579.97, 3592.73, 3595.14, 3595.63]
- `17:27:40` MR MRU (BIS code MRO, A): 116 months 2015-01 to 2024-08; last 396.0; unchanged for 0 months before it; against the dollar 1M -0.05% 3M -0.05% 12M -4.47%; last six [397.8, 395.4, 395.8, 392.7, 395.8, 396.0]
- `17:27:40` MR MRU (BIS code MRO, E): 116 months 2015-01 to 2024-08; last 396.0; unchanged for 0 months before it; against the dollar 1M 0.03% 3M -0.78% 12M -4.34%; last six [396.2, 394.7, 392.9, 395.4, 396.1, 396.0]
- `17:27:40` SB SBD (BIS code SBD, A): 141 months 2015-01 to 2026-09; last 8.034815; unchanged for 0 months before it; against the dollar 1M 0.08% 3M 0.49% 12M 2.47%; last six [8.057731, 8.040536, 8.074513, 8.09093, 8.041102, 8.034815]
- `17:27:40` SB SBD (BIS code SBD, E): 141 months 2015-01 to 2026-09; last 8.071025; unchanged for 0 months before it; against the dollar 1M -0.72% 3M 0.57% 12M 2.23%; last six [8.045052, 8.045052, 8.116883, 8.077544, 8.012821, 8.071025]
- `17:27:40` SS SSP (BIS code SSP, A): 125 months 2015-01 to 2025-05; last 4496.539; unchanged for 0 months before it; against the dollar 1M -0.32% 3M -2.27% 12M -65.29%; last six [3838.7093, 4137.7301, 4394.5845, 4462.3275, 4482.3088, 4496.539]
- `17:27:40` SS SSP (BIS code SSP, E): 125 months 2015-01 to 2025-05; last 4503.1948; unchanged for 0 months before it; against the dollar 1M -0.24% 3M -1.16% 12M -65.31%; last six [3939.5856, 4300.1857, 4450.7514, 4459.9538, 4492.5539, 4503.1948]
- `17:27:40` SR SRD (BIS code SRD, A): 141 months 2015-01 to 2026-09; last 37.78175; unchanged for 0 months before it; against the dollar 1M 0.08% 3M -0.88% 12M 2.18%; last six [37.5281, 37.33755, 37.4503, 37.7225, 37.8125, 37.78175]
- `17:27:40` SR SRD (BIS code SRD, E): 141 months 2015-01 to 2026-09; last 37.704; unchanged for 0 months before it; against the dollar 1M 0.22% 3M -0.45% 12M 1.52%; last six [37.461, 37.2725, 37.5325, 37.7975, 37.7855, 37.704]
- `17:27:40` SY SYP (BIS code SYP, A): 31 months 2015-01 to 2017-07; last 11.225; unchanged for 30 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [11.225, 11.225, 11.225, 11.225, 11.225, 11.225]
- `17:27:40` SY SYP (BIS code SYP, E): 31 months 2015-01 to 2017-07; last 11.225; unchanged for 30 months before it; against the dollar 1M 0.0% 3M 0.0% 12M 0.0%; last six [11.225, 11.225, 11.225, 11.225, 11.225, 11.225]
- `17:27:40` VE VES (BIS code VEF, A): 121 months 2015-01 to 2025-11; last 234.36377; unchanged for 0 months before it; against the dollar 1M -14.18% 3M -42.32% 12M -80.73%; last six [101.500706, 116.058708, 135.183409, 161.050075, 201.141699, 234.36377]
- `17:27:40` VE VES (BIS code VEF, E): 121 months 2015-01 to 2025-11; last 245.055526; unchanged for 0 months before it; against the dollar 1M -8.96% 3M -40.13% 12M -80.74%; last six [107.355439, 124.198925, 146.714794, 177.170264, 223.086785, 245.055526]
- `17:27:40` VU VUV (BIS code VUV, A): 140 months 2015-01 to 2026-08; last 116.6; unchanged for 0 months before it; against the dollar 1M 1.03% 3M -0.43% 12M 1.97%; last six [117.4, 116.7, 116.1, 117.2, 117.8, 116.6]
- `17:27:40` VU VUV (BIS code VUV, E): 140 months 2015-01 to 2026-08; last 116.2; unchanged for 0 months before it; against the dollar 1M 0.86% 3M -0.09% 12M 2.5%; last six [118.6, 116.6, 116.1, 118.4, 117.2, 116.2]
- `17:27:40` ZW ZWG (BIS code ZWL, A): 59 months 2019-02 to 2023-12; last 5890.463316; unchanged for 0 months before it; against the dollar 1M -2.34% 3M -16.63% 12M -88.64%; last six [4957.469, 4563.02703, 4910.9861, 5639.290331, 5752.41, 5890.463316]
- `17:27:40` ZW ZWG (BIS code ZWL, E): 59 months 2019-02 to 2023-12; last 6104.7226; unchanged for 0 months before it; against the dollar 1M -5.14% 3M -10.45% 12M -88.79%; last six [4516.8025, 4608.1066, 5466.7466, 5698.9606, 5791.08, 6104.7226]
- `17:27:40` SO SOS: NOT in the BIS's file
## 4. Daily prints for the sixteen?

- `17:27:41` v1 daily: HTTPError HTTP Error 404: 
- `17:27:42` v2 daily: HTTPError HTTP Error 404: 
## 5. A BIS month-end against the price bank's, where both hold the currency

- `17:27:43` XM EUR: [('2026-08', 'BIS end 0.862366 bank 0.8608 (+0.18%)', 'BIS average 0.862603 bank 0.8627 (-0.02%)'), ('2026-09', 'BIS end 0.880669 bank 0.8827 (-0.22%)', 'BIS average 0.86863 bank 0.8692 (-0.06%)'), ('2026-10', 'BIS end 0.895095 bank 0.8962 (-0.12%)', 'BIS average 0.892741 bank 0.8927 (+0.01%)')]
- `17:27:44` JP JPY: [('2026-08', 'BIS end 159.727492 bank 159.733 (-0.00%)', 'BIS average 158.801365 bank 158.9257 (-0.08%)'), ('2026-09', 'BIS end 156.996918 bank 157.395 (-0.25%)', 'BIS average 156.388 bank 156.3702 (+0.01%)'), ('2026-10', 'BIS end 157.250269 bank 157.567 (-0.20%)', 'BIS average 157.934059 bank 157.9101 (+0.02%)')]
- `17:27:44` TR TRY: [('2026-08', 'BIS end 48.262159365298 bank 48.2398 (+0.05%)', 'BIS average 47.88148539527 bank 47.8409 (+0.08%)'), ('2026-09', 'BIS end 49.017701453104 bank 48.925 (+0.19%)', 'BIS average 48.654471745425 bank 48.6072 (+0.10%)'), ('2026-10', 'BIS end 49.947636949517 bank 49.9149 (+0.07%)', 'BIS average 49.47299840464 bank 49.432 (+0.08%)')]
- `17:27:44` BR BRL: [('2026-08', 'BIS end 5.1717833735771 bank 5.1846 (-0.25%)', 'BIS average 5.1481447010831 bank 5.1561 (-0.16%)'), ('2026-09', 'BIS end 5.2027300748569 bank 5.1825 (+0.39%)', 'BIS average 5.1445005885517 bank 5.141 (+0.07%)'), ('2026-10', 'BIS end 5.4325098460437 bank 5.4397 (-0.13%)', 'BIS average 5.12721089803 bank 5.1221 (+0.10%)')]
- `17:27:44` NG NGN: [('2026-06', 'BIS end 1379.6842 bank 1377.96 (+0.13%)', 'BIS average 1366.990164 bank 1363.6214 (+0.25%)'), ('2026-07', 'BIS end 1368.22 bank 1364.2 (+0.29%)', 'BIS average 1373.25218 bank 1370.7626 (+0.18%)'), ('2026-08', 'BIS end 1332.939596 bank 1335.01 (-0.16%)', 'BIS average 1352.97313 bank 1351.399 (+0.12%)')]
- `17:27:44` EG EGP: [('2026-06', 'BIS end 49.1763 bank 49.08 (+0.20%)', 'BIS average 50.6727 bank 50.6568 (+0.03%)'), ('2026-07', 'BIS end 51.0934 bank 51.09 (+0.01%)', 'BIS average 50.2505 bank 50.2339 (+0.03%)'), ('2026-08', 'BIS end 50.8678 bank 50.77 (+0.19%)', 'BIS average 50.3017 bank 50.2414 (+0.12%)')]
- `17:27:44` IN INR: [('2026-08', 'BIS end 95.171611 bank 95.152 (+0.02%)', 'BIS average 95.446733 bank 95.4267 (+0.02%)'), ('2026-09', 'BIS end 95.834875 bank 95.82 (+0.02%)', 'BIS average 95.471159 bank 95.454 (+0.02%)'), ('2026-10', 'BIS end 94.955245 bank 94.94 (+0.02%)', 'BIS average 95.532066 bank 95.5126 (+0.02%)')]
- `17:27:44` ✅ read only: nothing was written, invoked or changed
