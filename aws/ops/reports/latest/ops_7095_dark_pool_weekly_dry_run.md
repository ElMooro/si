# 1. The run (in memory)

**Status:** failure  
**Duration:** 76.5s  
**Finished:** 2026-11-30T16:27:15+00:00  

## Error

```
SystemExit: 1
```

## Data

| as_of | failed_checks | seconds | stocks | tiers | weeks |
|---|---|---|---|---|---|
| {"T1": "2023-05-15", "T2": "2023-05-01", "OTCE": "2023-05-01"} | 3 | 76 | 13550 | {'T1': 2092, 'T2': 11458} | 11 |

## Log
- `16:27:15` the bank's file: 5755000 lines, 5754918 weekly rows folded, 0 unreadable; first line begins {"totalWeeklyShareQuantity":6489206414,"issueSymbolIdentifier":null,"issueName":null,"lastUpdateDate":"2023-12-11","lastReportedDate":"2023-11-10","tierDescription":"Not Applicable","initialPublishedDate":"2023-12-11","tierIdentifier":"NMS","summaryStartDate":
- `16:27:15` rows by tier and kind: {'NMS ATS_W_FIRM': 521, 'NMS ATS_W_SMBL': 167530, 'NMS ATS_W_SMBL_FIRM': 2418999, 'NMS OTC_W_FIRM': 2898, 'NMS OTC_W_SMBL': 185353, 'NMS OTC_W_SMBL_FIRM': 309098, 'OTCE ATS_W_FIRM': 62, 'OTCE ATS_W_SMBL': 21942, 'OTCE ATS_W_SMBL_FIRM': 33844, 'OTCE OTC_W_FIRM': 782, 'OTCE OTC_W_SMBL': 63042, 'OTCE OTC_W_SMBL_FIRM': 63729, 'T1 ATS_W_FIRM': 630, 'T1 ATS_W_SMBL': 41054, 'T1 ATS_W_SMBL_FIRM': 777042, 'T1 OTC_W_FIRM': 2922, 'T1 OTC_W_SMBL': 41048, 'T1 OTC_W_SMBL_FIRM': 132707, 'T2 ATS_W_FIRM': 331, 'T2 ATS_W_SMBL': 90136, 'T2 ATS_W_SMBL_FIRM': 1164704, 'T2 OTC_W_FIRM': 1802, 'T2 OTC_W_SMBL': 101559, 'T2 OTC_W_SMBL_FIRM': 133183}
- `16:27:15` newest week of each: {'NMS ATS_W_FIRM': '2023-11-06', 'NMS ATS_W_SMBL': '2023-11-06', 'NMS ATS_W_SMBL_FIRM': '2023-11-06', 'NMS OTC_W_FIRM': '2023-11-06', 'NMS OTC_W_SMBL': '2023-11-06', 'NMS OTC_W_SMBL_FIRM': '2023-11-06', 'OTCE ATS_W_FIRM': '2023-05-01', 'OTCE ATS_W_SMBL': '2023-05-01', 'OTCE ATS_W_SMBL_FIRM': '2023-05-01', 'OTCE OTC_W_FIRM': '2023-05-01', 'OTCE OTC_W_SMBL': '2023-05-01', 'OTCE OTC_W_SMBL_FIRM': '2023-05-01', 'T1 ATS_W_FIRM': '2023-05-15', 'T1 ATS_W_SMBL': '2023-05-15', 'T1 ATS_W_SMBL_FIRM': '2023-05-15', 'T1 OTC_W_FIRM': '2023-05-15', 'T1 OTC_W_SMBL': '2023-05-15', 'T1 OTC_W_SMBL_FIRM': '2023-05-15', 'T2 ATS_W_FIRM': '2023-05-01', 'T2 ATS_W_SMBL': '2023-05-01', 'T2 ATS_W_SMBL_FIRM': '2023-05-01', 'T2 OTC_W_FIRM': '2023-05-01', 'T2 OTC_W_SMBL': '2023-05-01', 'T2 OTC_W_SMBL_FIRM': '2023-05-01'}; oldest 2022-01-03; FINRA's last update 2024-04-29
- `16:27:15` all-market volume: 21 of 21 weeks read (0 kept now)
- `16:27:15` result: {"ok": true, "dry_run": true, "as_of": {"T1": "2023-05-15", "T2": "2023-05-01", "OTCE": "2023-05-01"}, "stocks": 13550, "current": 11079, "weeks": 21, "documents": 13552, "documents_changed": 13552, "seconds": 76.1}
- `16:27:15` ✅ built in 76 s with 418 MB at its peak: 13550 stocks, 11079 on their tier's newest week, 21 weeks, as of {'T1': '2023-05-15', 'T2': '2023-05-01', 'OTCE': '2023-05-01'}
- `16:27:15` tiers: {"T1": {"week": "2023-05-15", "stocks": 2025, "ats": 266228701205, "otc": 534696465769}, "T2": {"week": "2023-05-01", "stocks": 9054, "ats": 53900932250, "otc": 118176131316}}
- `16:27:15` source: {"file": "data/warm/finra-full/src/otcMarket__weeklySummary.jsonl.gz", "bytes": 215451611, "written": "2026-08-25T21:44:39+00:00", "rows": {"NMS ATS_W_FIRM": 521, "NMS ATS_W_SMBL": 167530, "NMS ATS_W_SMBL_FIRM": 2418999, "NMS OTC_W_FIRM": 2898, "NMS OTC_W_SMBL": 185353, "NMS OTC_W_SMBL_FIRM": 309098, "OTCE ATS_W_FIRM": 62, "OTCE ATS_W_SMBL": 21942, "OTCE ATS_W_SMBL_FIRM": 33844, "OTCE OTC_W_FIRM": 782, "OTCE OTC_W_SMBL": 63042, "OTCE OTC_W_SMBL_FIRM": 63729, "T1 ATS_W_FIRM": 630, "T1 ATS_W_SMBL": 41054, "T1 ATS_W_SMBL_FIRM": 777042, "T1 OTC_W_FIRM": 2922, "T1 OTC_W_SMBL": 41048, "T1 OTC_W_SMBL_FIRM": 132707, "T2 ATS_W_FIRM": 331, "T2 ATS_W_SMBL": 90136, "T2 ATS_W_SMBL_FIRM": 1164704, "T2 OTC_W_FIRM": 1802, "T2 OTC_W_SMBL": 101559, "T2 OTC_W_SMBL_FIRM": 133183}, "weeks": 21, "weeks_with_all_market_volume": 21}
# 2. A stock's week

- `16:27:15` NVDA (NVIDIA Corporation Common Stoc, T1) week 2023-05-15: dark pools $4.80bn (15,821,681 shares, 248,507 trades, 64 a trade), other off-exchange $39.25bn; dark pools 0.66% of all volume, off-exchange 6.05%; against its four weeks: $4.29bn, 12.0%; 21 weeks; venues [('UBSA UBS ATS', 3110, 17.94), ('IATS IBKR ATS', 2968, 17.12), ('SGMT SIGMA X2', 1784, 10.29), ('INCR INTELLIGENT CROSS', 1620, 9.34), ('EBXL LEVEL ATS', 1272, 7.33)]
- `16:27:15`     last weeks: [('2023-04-10', 3798, 25879, 0.74, 5.79), ('2023-04-17', 4616, 30555, 0.82, 6.24), ('2023-04-24', 4583, 24829, 0.95, 6.08), ('2023-05-01', 4764, 29478, 0.83, 5.95), ('2023-05-08', 3189, 24464, 0.68, 5.94), ('2023-05-15', 4801, 39246, 0.66, 6.05)]
- `16:27:15` AAPL (Apple Inc. Common Stock, T1) week 2023-05-15: dark pools $3.08bn (17,784,552 shares, 195,360 trades, 91 a trade), other off-exchange $16.53bn; dark pools 6.88% of all volume, off-exchange 43.81%; against its four weeks: $3.24bn, -4.8%; 20 weeks; venues [('UBSA UBS ATS', 3255, 24.8), ('SGMT SIGMA X2', 1617, 12.32), ('INCR INTELLIGENT CROSS', 1546, 11.78), ('EBXL LEVEL ATS', 1092, 8.32), ('CROS CROSSFINDER', 722, 5.5)]
- `16:27:15`     last weeks: [('2023-04-10', 2943, 16654, 6.87, 45.81), ('2023-04-17', 2902, 16237, 7.01, 46.23), ('2023-04-24', 2674, 15450, 6.29, 42.66), ('2023-05-01', 4508, 25439, 7.34, 48.91), ('2023-05-08', 2862, 17324, 6.62, 46.67), ('2023-05-15', 3082, 16530, 6.88, 43.81)]
- `16:27:15` SPY (SPDR S&P 500 ETF Trust, T1) week 2023-05-15: dark pools $38.33bn (92,246,717 shares, 235,201 trades, 392 a trade), other off-exchange $30.73bn; dark pools 23.08% of all volume, off-exchange 41.59%; against its four weeks: $26.80bn, 43.0%; 21 weeks; venues [('DLTA DEALERWEB', 73925, 60.05), ('UBSA UBS ATS', 8884, 7.22), ('SGMT SIGMA X2', 7070, 5.74), ('LATS THE BARCLAYS ATS', 5918, 4.81), ('INCR INTELLIGENT CROSS', 4770, 3.87)]
- `16:27:15`     last weeks: [('2023-04-10', 26842, 30782, 17.52, 37.61), ('2023-04-17', 22442, 28537, 16.28, 36.97), ('2023-04-24', 33174, 32727, 19.1, 37.92), ('2023-05-01', 30254, 32422, 16.74, 34.69), ('2023-05-08', 21336, 29230, 15.42, 36.55), ('2023-05-15', 38333, 30726, 23.08, 41.59)]
- `16:27:15` TSLA (Tesla, Inc. Common Stock, T1) week 2023-05-15: dark pools $3.95bn (22,823,603 shares, 277,405 trades, 82 a trade), other off-exchange $61.35bn; dark pools 3.97% of all volume, off-exchange 65.79%; against its four weeks: $4.43bn, -10.9%; 20 weeks; venues [('IATS IBKR ATS', 3585, 22.39), ('UBSA UBS ATS', 2453, 15.32), ('INCR INTELLIGENT CROSS', 2152, 13.44), ('SGMT SIGMA X2', 1298, 8.11), ('EBXL LEVEL ATS', 1114, 6.96)]
- `16:27:15`     last weeks: [('2023-04-10', 5151, 72440, 4.53, 68.22), ('2023-04-17', 5665, 68634, 4.89, 63.62), ('2023-04-24', 4546, 66949, 4.29, 67.36), ('2023-05-01', 3575, 58558, 3.92, 68.07), ('2023-05-08', 3942, 61740, 3.97, 66.23), ('2023-05-15', 3951, 61346, 3.97, 65.79)]
- `16:27:15` GME (GameStop Corp. Class A, T1) week 2023-05-15: dark pools $0.03bn (1,209,282 shares, 15,710 trades, 77 a trade), other off-exchange $0.11bn; dark pools 8.35% of all volume, off-exchange 41.98%; against its four weeks: $0.02bn, 32.5%; 21 weeks; venues [('INCR INTELLIGENT CROSS', 17, 19.95), ('UBSA UBS ATS', 11, 13.13), ('SGMT SIGMA X2', 10, 12.03), ('IATS IBKR ATS', 6, 7.02), ('JPMX JPM-X', 6, 6.83)]
- `16:27:15`     last weeks: [('2023-04-10', 22, 75, 8.92, 39.09), ('2023-04-17', 22, 74, 8.32, 36.33), ('2023-04-24', 22, 70, 8.82, 37.38), ('2023-05-01', 20, 82, 7.33, 37.94), ('2023-05-08', 18, 64, 9.04, 41.11), ('2023-05-15', 27, 109, 8.35, 41.98)]
- `16:27:15` IWM (iShares Russell 2000 ETF, T1) week 2023-05-15: dark pools $3.45bn (19,705,173 shares, 81,203 trades, 243 a trade), other off-exchange $3.72bn; dark pools 13.09% of all volume, off-exchange 27.19%; against its four weeks: $2.42bn, 42.4%; 21 weeks; venues [('DLTA DEALERWEB', 4315, 38.88), ('UBSA UBS ATS', 1160, 10.45), ('SGMT SIGMA X2', 1038, 9.35), ('INCR INTELLIGENT CROSS', 906, 8.17), ('EBXL LEVEL ATS', 772, 6.96)]
- `16:27:15`     last weeks: [('2023-04-10', 2494, 2600, 11.41, 23.3), ('2023-04-17', 2032, 3004, 10.46, 25.93), ('2023-04-24', 2713, 3290, 10.98, 24.31), ('2023-05-01', 3216, 4760, 9.86, 24.47), ('2023-05-08', 1724, 2563, 8.5, 21.15), ('2023-05-15', 3448, 3722, 13.09, 27.19)]
- `16:27:15` ✗ NVDA's week reads as a week: $4.8bn in dark pools, 0.66% of its volume there, 6.05% off exchange
# 3. The sums

- `16:27:15` weeks in the totals: 11, 2022-01-24 to 2023-05-01; last six [week, dark pools $bn, other off-exchange $bn, dark pools % of volume, off-exchange %]: [('2023-02-13', 321.0, 735.0, 11.98, 50.19), ('2023-04-03', 238.7, 521.9, 12.21, 49.74), ('2023-04-10', 281.7, 621.4, 12.38, 52.54), ('2023-04-17', 286.0, 597.4, 12.01, 51.07), ('2023-04-24', 335.8, 632.9, 12.77, 51.87), ('2023-05-01', 341.5, 648.6, 12.89, 49.53)]
- `16:27:15` ✗ the totals run 11 weeks, each with dark-pool dollars
- `16:27:15` ✗ dark pools are a median 12.0% of listed volume and all off-exchange trading 50.2% (11 weeks with the whole tape)
- `16:27:15` ✅ no stock's share of volume passes 100% (0 do)
- `16:27:15` stocks on their tier's newest week: 11079; without a share of volume (no tape for that week, or a tape smaller than what traded off it): 1655
- `16:27:15` ✅ at most a quarter of the stocks lack a share of volume
- `16:27:15` ✅ tier T1 week 2023-05-15: 2025 stocks, $266.2bn in dark pools, $534.7bn in other off-exchange trading
- `16:27:15` ✅ tier T2 week 2023-05-01: 9054 stocks, $53.9bn in dark pools, $118.2bn in other off-exchange trading
# 4. Boards and venues

- `16:27:15` largest    [('SPY', 38333, 23.08, 43.0, 6.19, 392), ('QQQ', 7272, 8.94, -6.1, -0.6, 205), ('NVDA', 4801, 0.66, 12.0, -0.16, 64), ('TSLA', 3951, 3.97, -10.9, -0.3, 82), ('IWM', 3448, 13.09, 42.4, 3.14, 243), ('AMZN', 3152, 8.66, 0.2, 0.12, 115), ('AAPL', 3082, 6.88, -4.8, 0.07, 91), ('MSFT', 2588, 6.8, -30.8, -1.81, 66)]
- `16:27:15` ✅ the largest board has 60 stocks
- `16:27:15` share      [('IMCR', 36, 48.61, 60.7, 15.24, 104), ('HEI.A', 116, 46.92, 421.6, 25.7, 75), ('ABCM', 48, 46.45, 241.7, 14.94, 243), ('CATY', 33, 39.28, 348.4, 23.47, 186), ('CNM', 36, 38.3, 5.8, 9.01, 124), ('CR', 58, 36.5, 30.7, 6.05, 101), ('WNS', 59, 36.5, 257.9, 4.45, 116), ('MTSI', 108, 34.13, 231.4, 4.97, 118)]
- `16:27:15` ✅ the share board has 60 stocks
- `16:27:15` off_share  [('VMBS', 27, 6.92, -38.7, -9.21, 188), ('CWB', 42, 19.8, -6.5, -1.18, 134), ('BILS', 31, 10.3, 223.5, 4.05, 305), ('BSCN', 25, 18.37, 348.9, 7.9, 462), ('BIV', 46, 8.48, 11.9, -2.48, 188), ('VB', 59, 7.71, 93.0, 1.74, 80), ('SGOV', 59, 8.42, -34.4, -0.72, 212), ('MINT', 38, 12.97, -70.0, -7.99, 189)]
- `16:27:15` ✅ the off_share board has 60 stocks
- `16:27:15` rise       [('OPCH', 404, 31.74, 1452.9, 10.65, 205), ('ISEE', 790, 25.58, 912.6, -0.22, 211), ('ARNC', 237, 18.08, 677.3, -5.86, 203), ('PRVA', 138, 22.01, 662.6, -1.85, 126), ('HEI.A', 116, 46.92, 421.6, 25.7, 75), ('PRTA', 89, 26.46, 403.1, 5.43, 73), ('STAG', 155, 8.4, 373.3, -8.99, 104), ('HZNP', 889, 23.21, 299.6, 3.23, 144)]
- `16:27:15` ✅ the rise board has 60 stocks
- `16:27:15` fall       [('AI', 39, 5.81, -79.2, -0.67, 84), ('TECK', 112, 17.7, -70.9, -4.41, 119), ('MINT', 38, 12.97, -70.0, -7.99, 189), ('FOUR', 55, 19.51, -67.0, -6.1, 50), ('TRTN', 40, 15.94, -66.8, -0.33, 67), ('TFX', 40, 17.25, -65.1, -9.34, 27), ('CFG', 98, 10.58, -63.1, -5.19, 89), ('CCK', 37, 15.96, -61.3, -6.55, 43)]
- `16:27:15` ✅ the fall board has 60 stocks
- `16:27:15` share_rise [('HEI.A', 116, 46.92, 421.6, 25.7, 75), ('IMCR', 36, 48.61, 60.7, 15.24, 104), ('ABCM', 48, 46.45, 241.7, 14.94, 243), ('ISTB', 28, 27.85, 53.1, 14.06, 133), ('BGNE', 94, 31.2, 101.4, 12.41, 71), ('TFII', 38, 31.5, 40.3, 11.55, 99), ('CPA', 72, 30.61, 81.7, 11.12, 85), ('IWV', 30, 22.61, 132.0, 11.12, 99)]
- `16:27:15` ✅ the share_rise board has 60 stocks
- `16:27:15` share_fall [('TFX', 40, 17.25, -65.1, -9.34, 27), ('VMBS', 27, 6.92, -38.7, -9.21, 188), ('GEHC', 124, 15.25, -38.9, -9.07, 77), ('STAG', 155, 8.4, 373.3, -8.99, 104), ('AKRO', 35, 25.65, -23.5, -8.91, 74), ('PCTY', 86, 21.35, -44.5, -8.41, 53), ('MINT', 38, 12.97, -70.0, -7.99, 189), ('TW', 48, 17.57, -45.7, -7.88, 57)]
- `16:27:15` ✅ the share_fall board has 60 stocks
- `16:27:15` blocks     [('SPIB', 248, 31.06, 2.4, 6.71, 992), ('SH', 79, None, 13.1, None, 886), ('PSQ', 85, None, 6.7, None, 684), ('SPXU', 85, None, 41.2, None, 645), ('IGSB', 117, 18.54, -28.6, -2.49, 624), ('CVT', 37, 21.23, 171.4, 0.89, 621), ('UUP', 48, 19.08, -10.1, 4.75, 561), ('BBD', 44, 10.22, 54.8, 0.72, 551)]
- `16:27:15` ✅ the blocks board has 60 stocks
- `16:27:15` venues, week 2023-05-01: [('UBSA UBS ATS', 57.8, 16.92, 17.0), ('SGMT SIGMA X2', 46.4, 13.57, 16.3), ('INCR INTELLIGENT CROSS LLC', 34.0, 9.95, 18.7), ('JPMX JPM-X', 25.6, 7.49, 33.7), ('EBXL LEVEL ATS', 22.4, 6.56, 21.6), ('DLTA DEALERWEB', 20.2, 5.92, 6.8), ('MLIX INSTINCT X', 17.9, 5.23, 19.0), ('MSPL MS POOL (ATS-4)', 17.2, 5.03, 17.0), ('LATS THE BARCLAYS ATS', 13.2, 3.86, 19.6), ('MSTX MS TRAJECTORY CROSS (', 10.7, 3.13, 35.8), ('BIDS BIDS ATS', 10.3, 3.03, 20.6), ('KCGM VIRTU MATCHIT ATS', 8.3, 2.42, 23.9), ('IATS IBKR ATS', 8.1, 2.38, 9.1), ('CROS CROSSFINDER', 6.7, 1.97, 15.8)]
- `16:27:15` ✅ 31 dark pools listed, the largest UBSA UBS ATS with 16.92% of dark-pool dollars
- `16:27:15` other off-exchange firms, week 2023-05-01: [('CITADEL SECURITIES LLC', 150.1, 23.14), ('VIRTU AMERICAS LLC', 143.4, 22.1), ('JANE STREET CAPITAL, LLC', 76.9, 11.85), ('G1 EXECUTION SERVICES, LLC', 76.0, 11.71), ('GOLDMAN SACHS & CO. LLC', 31.6, 4.87), ('MORGAN STANLEY & CO. LLC', 28.1, 4.34), ('UBS SECURITIES LLC', 17.9, 2.76), ('TWO SIGMA SECURITIES, LLC', 17.4, 2.68), ('BOFA SECURITIES, INC.', 12.5, 1.92), ('DRIVEWEALTH, LLC', 12.1, 1.87)]
# 5. Sizes; no identifier

- `16:27:15` documents 13552, 27.9 MB in all; headline 170 KB; whole table 2105 KB; NVDA's own 3.8 KB
- `16:27:15` ✅ no identifier in 400 documents (0 identifier-shaped values)
- `16:27:15` ✅ headline 170 KB; 76 s on the runner
