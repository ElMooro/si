# 1. The run (in memory)

**Status:** success  
**Duration:** 123.6s  
**Finished:** 2026-11-30T16:44:22+00:00  

## Data

| as_of | failed_checks | seconds | stocks | tiers | weeks |
|---|---|---|---|---|---|
| {"T1": "2026-11-09", "T2": "2026-10-26", "OTCE": null} | 0 | 124 | 13603 | {'T1': 2725, 'T2': 10878} | 10 |

## Log
- `16:44:22` FINRA lists 2434 weekly files for the listed tiers, newest week {'T1': '2026-11-09', 'T2': '2026-10-26'}; 104 wanted (12 weeks, venues for 4), 104 to ask now
- `16:44:22` asked now: 104 weekly files, 1078268 rows (114 s); not answered or left for the next run: none
- `16:44:22` weeks read from the warehouse: 104 files (0 not found); rows by tier and kind: {'T1 ATS_W_FIRM': 402, 'T1 ATS_W_SMBL': 32581, 'T1 ATS_W_SMBL_FIRM': 234592, 'T1 OTC_W_FIRM': 1938, 'T1 OTC_W_SMBL': 32682, 'T2 ATS_W_FIRM': 392, 'T2 ATS_W_SMBL': 112209, 'T2 ATS_W_SMBL_FIRM': 538485, 'T2 OTC_W_FIRM': 2058, 'T2 OTC_W_SMBL': 122929}
- `16:44:22` newest week of each: {'T1 ATS_W_FIRM': '2026-11-09', 'T1 ATS_W_SMBL': '2026-11-09', 'T1 ATS_W_SMBL_FIRM': '2026-11-09', 'T1 OTC_W_FIRM': '2026-11-09', 'T1 OTC_W_SMBL': '2026-11-09', 'T2 ATS_W_FIRM': '2026-10-26', 'T2 ATS_W_SMBL': '2026-10-26', 'T2 ATS_W_SMBL_FIRM': '2026-10-26', 'T2 OTC_W_FIRM': '2026-10-26', 'T2 OTC_W_SMBL': '2026-10-26'}; oldest 2026-08-10; FINRA's last update 2026-11-30
- `16:44:22` all-market volume: 14 of 14 weeks read (0 kept now)
- `16:44:22` result: {"ok": true, "dry_run": true, "as_of": {"T1": "2026-11-09", "T2": "2026-10-26", "OTCE": null}, "stocks": 13603, "current": 13000, "weeks": 14, "weeks_kept": 104, "asked_now": 104, "unanswered": 0, "documents": 13605, "documents_changed": 13605, "seconds": 122.8}
- `16:44:22` FINRA answered the plain request: no credential was used
- `16:44:22` ✅ FINRA answered every weekly file asked: 104 asked, 0 unanswered
- `16:44:22` ✅ built in 124 s with 1206 MB at its peak: 13603 stocks, 13000 on their tier's newest week, 14 weeks, as of {'T1': '2026-11-09', 'T2': '2026-10-26', 'OTCE': None}
- `16:44:22` tiers: {"T1": {"week": "2026-11-09", "stocks": 2717, "ats": 805422922345, "otc": 1214143200519}, "T2": {"week": "2026-10-26", "stocks": 10283, "ats": 155802437620, "otc": 216782683272}}
- `16:44:22` source: {"what": "FINRA OTC transparency weekly summary (api.finra.org), kept under data/warm/dark-pool-weekly/weeks/", "finra_updated": "2026-11-30", "rows": {"T1 ATS_W_FIRM": 402, "T1 ATS_W_SMBL": 32581, "T1 ATS_W_SMBL_FIRM": 234592, "T1 OTC_W_FIRM": 1938, "T1 OTC_W_SMBL": 32682, "T2 ATS_W_FIRM": 392, "T2 ATS_W_SMBL": 112209, "T2 ATS_W_SMBL_FIRM": 538485, "T2 OTC_W_FIRM": 2058, "T2 OTC_W_SMBL": 122929}, "weeks": 14, "weeks_with_all_market_volume": 14}
# 2. A stock's week

- `16:44:22` NVDA (NVIDIA Corporation Common Stoc, T1) week 2026-11-09: dark pools $54.17bn (322,550,756 shares, 3,417,711 trades, 94 a trade), other off-exchange $140.09bn; dark pools 13.77% of all volume, off-exchange 49.38%; against its four weeks: $16.89bn, 220.8%; 12 weeks; venues [('UBSA UBS ATS', 16088, 15.11), ('INCR INTELLIGENT CROSS', 11565, 10.87), ('SGMT SIGMA X2', 9365, 8.8), ('BIDS BIDS ATS', 7466, 7.01), ('IATS IBKR ATS', 7155, 6.72)]
- `16:44:22`     last weeks: [('2026-10-05', 14732, 47581, 12.15, 51.4), ('2026-10-12', 15271, 37794, 13.27, 46.1), ('2026-10-19', 14125, 34189, 13.9, 47.56), ('2026-10-26', 14286, 36076, 13.09, 46.15), ('2026-11-02', 23862, 50396, 14.46, 45.01), ('2026-11-09', 54168, 140088, 13.77, 49.38)]
- `16:44:22` AAPL (Apple Inc. Common Stock, T1) week 2026-11-09: dark pools $10.20bn (28,838,115 shares, 547,640 trades, 53 a trade), other off-exchange $19.63bn; dark pools 15.61% of all volume, off-exchange 45.65%; against its four weeks: $13.61bn, -25.1%; 12 weeks; venues [('UBSA UBS ATS', 7286, 13.84), ('INCR INTELLIGENT CROSS', 5911, 11.23), ('SGMT SIGMA X2', 5051, 9.59), ('EBXL LEVEL ATS', 4312, 8.19), ('PURE PURESTREAM', 3430, 6.51)]
- `16:44:22`     last weeks: [('2026-10-05', 8927, 17997, 15.45, 46.59), ('2026-10-12', 12002, 21175, 16.28, 44.99), ('2026-10-19', 9576, 20654, 14.37, 45.38), ('2026-10-26', 11407, 23793, 14.24, 43.95), ('2026-11-02', 21471, 30191, 18.48, 44.48), ('2026-11-09', 10197, 19630, 15.61, 45.65)]
- `16:44:22` SPY (State Street SPDR S&P 500 ETF , T1) week 2026-11-09: dark pools $32.57bn (43,208,897 shares, 409,134 trades, 106 a trade), other off-exchange $38.28bn; dark pools 20.92% of all volume, off-exchange 45.51%; against its four weeks: $39.76bn, -18.1%; 12 weeks; venues [('DLTA DEALERWEB', 75274, 48.74), ('UBSA UBS ATS', 16138, 10.45), ('INCR INTELLIGENT CROSS', 10956, 7.09), ('SGMT SIGMA X2', 8563, 5.54), ('MLIX INSTINCT X', 7405, 4.79)]
- `16:44:22`     last weeks: [('2026-10-05', 30571, 30891, 22.49, 45.22), ('2026-10-12', 37154, 33870, 23.19, 44.32), ('2026-10-19', 30620, 34491, 20.67, 43.96), ('2026-10-26', 31958, 37666, 20.05, 43.68), ('2026-11-02', 59290, 46265, 23.93, 42.6), ('2026-11-09', 32570, 38283, 20.92, 45.51)]
- `16:44:22` TSLA (Tesla, Inc. Common Stock, T1) week 2026-11-09: dark pools $8.30bn (21,464,950 shares, 473,107 trades, 45 a trade), other off-exchange $21.59bn; dark pools 14.36% of all volume, off-exchange 51.7%; against its four weeks: $11.95bn, -30.6%; 12 weeks; venues [('IATS IBKR ATS', 7121, 15.14), ('UBSA UBS ATS', 6857, 14.58), ('INCR INTELLIGENT CROSS', 5306, 11.28), ('SGMT SIGMA X2', 3895, 8.28), ('EBXL LEVEL ATS', 2700, 5.74)]
- `16:44:22`     last weeks: [('2026-10-05', 8225, 24338, 13.33, 52.78), ('2026-10-12', 9071, 22308, 15.65, 54.15), ('2026-10-19', 11531, 30608, 14.86, 54.3), ('2026-10-26', 12161, 30103, 15.25, 53.01), ('2026-11-02', 15056, 27709, 17.19, 48.82), ('2026-11-09', 8301, 21594, 14.36, 51.7)]
- `16:44:22` GME (GameStop Corp. Class A, T1) week 2026-11-09: dark pools $0.11bn (4,331,528 shares, 52,374 trades, 83 a trade), other off-exchange $0.28bn; dark pools 14.52% of all volume, off-exchange 50.65%; against its four weeks: $0.15bn, -28.1%; 12 weeks; venues [('INCR INTELLIGENT CROSS', 73, 14.55), ('UBSA UBS ATS', 63, 12.47), ('SGMT SIGMA X2', 41, 8.04), ('MSTX MS TRAJECTORY CRO', 38, 7.45), ('EBXL LEVEL ATS', 32, 6.34)]
- `16:44:22`     last weeks: [('2026-10-05', 173, 600, 11.82, 52.82), ('2026-10-12', 223, 660, 12.69, 50.16), ('2026-10-19', 158, 408, 14.41, 51.55), ('2026-10-26', 123, 267, 15.57, 49.42), ('2026-11-02', 112, 232, 15.25, 46.83), ('2026-11-09', 111, 276, 14.52, 50.65)]
- `16:44:22` IWM (iShares Russell 2000 ETF, T1) week 2026-11-09: dark pools $5.71bn (20,423,398 shares, 201,985 trades, 101 a trade), other off-exchange $5.66bn; dark pools 18.8% of all volume, off-exchange 37.43%; against its four weeks: $5.95bn, -4.0%; 12 weeks; venues [('DLTA DEALERWEB', 5153, 22.86), ('INCR INTELLIGENT CROSS', 2826, 12.54), ('UBSA UBS ATS', 2626, 11.65), ('SGMT SIGMA X2', 2589, 11.49), ('MLIX INSTINCT X', 1644, 7.29)]
- `16:44:22`     last weeks: [('2026-10-05', 6054, 6006, 17.5, 34.86), ('2026-10-12', 6983, 6452, 17.12, 32.94), ('2026-10-19', 5226, 4547, 17.48, 32.69), ('2026-10-26', 4440, 4704, 16.03, 33.02), ('2026-11-02', 7159, 6318, 16.8, 31.62), ('2026-11-09', 5715, 5663, 18.8, 37.43)]
- `16:44:22` ✅ NVDA's week reads as a week: $54.2bn in dark pools, 13.77% of its volume there, 49.38% off exchange
# 3. The sums

- `16:44:22` weeks in the totals: 10, 2026-08-24 to 2026-10-26; last six [week, dark pools $bn, other off-exchange $bn, dark pools % of volume, off-exchange %]: [('2026-09-21', 932.1, 1541.3, 18.72, 49.67), ('2026-09-28', 934.2, 1468.6, 18.75, 48.23), ('2026-10-05', 885.7, 1393.5, 18.99, 48.86), ('2026-10-12', 988.8, 1358.5, 20.02, 47.51), ('2026-10-19', 939.8, 1293.6, 20.07, 47.69), ('2026-10-26', 1041.2, 1367.7, 20.09, 46.47)]
- `16:44:22` ✅ the totals run 10 weeks (twelve asked; the smaller stocks are published two weeks later), each with dark-pool dollars
- `16:44:22` ✅ dark pools are a median 19.3% of listed volume and all off-exchange trading 48.5% (10 weeks with the whole tape)
- `16:44:22` ✅ no stock's share of volume passes 100% (0 do)
- `16:44:22` stocks on their tier's newest week: 13000; without a share of volume (no tape for that week, or a tape smaller than what traded off it): 554
- `16:44:22` ✅ at most a quarter of the stocks lack a share of volume
- `16:44:22` ✅ tier T1 week 2026-11-09: 2717 stocks, $805.4bn in dark pools, $1214.1bn in other off-exchange trading
- `16:44:22` ✅ tier T2 week 2026-10-26: 10283 stocks, $155.8bn in dark pools, $216.8bn in other off-exchange trading
# 4. Boards and venues

- `16:44:22` largest    [('NVDA', 54168, 13.77, 220.8, 0.09, 94), ('SPY', 32570, 20.92, -18.1, -1.04, 106), ('AMD', 23807, 17.83, 90.4, 0.0, 48), ('QQQ', 19353, 12.97, -34.6, -4.05, 83), ('MU', 18564, 15.91, -8.6, 0.61, 27), ('AVGO', 13068, 21.9, 72.5, 2.67, 54), ('MSFT', 13049, 19.51, -4.2, -0.36, 46), ('META', 10479, 22.45, -34.1, 3.21, 44)]
- `16:44:22` ✅ the largest board has 60 stocks
- `16:44:22` share      [('PHVS', 50, 45.55, 39.6, 11.11, 107), ('ACCV', 51, 44.64, 12.8, 16.58, 120), ('LYCA', 25, 42.14, 6.3, 4.73, 108), ('KORU', 1024, 41.72, 37.0, 10.45, 314), ('CLH', 332, 41.36, 6.3, 9.21, 32), ('DPC', 124, 40.75, 33.6, 7.74, 82), ('WMS', 198, 40.33, 10.4, 7.98, 39), ('THO', 155, 40.22, 44.9, 9.2, 47)]
- `16:44:22` ✅ the share board has 60 stocks
- `16:44:22` off_share  [('THRO', 143, 4.04, 905.9, -7.39, 556), ('CORO', 195, 5.61, 251.8, -8.1, 398), ('SYSB', 36, 4.89, 1047.5, -2.81, 101), ('XTEN', 37, 9.39, 495.3, -0.46, 666), ('EFG', 181, 9.99, 293.0, -2.97, 246), ('IDEF', 217, 8.18, 1968.9, -1.17, 215), ('GOVT', 430, 6.91, 220.4, -4.68, 1724), ('TBIL', 34, 7.97, -24.7, -0.3, 441)]
- `16:44:22` ✅ the off_share board has 60 stocks
- `16:44:22` rise       [('SGRY', 492, 26.55, 1508.7, 3.66, 240), ('THRO', 143, 4.04, 905.9, -7.39, 556), ('EWD', 91, 26.5, 400.0, 2.11, 115), ('LCII', 166, 28.82, 380.5, 6.61, 70), ('EWI', 57, 12.5, 351.6, -4.69, 91), ('HTO', 151, 26.17, 298.5, 0.98, 71), ('EFG', 181, 9.99, 293.0, -2.97, 246), ('OSW', 65, 31.85, 267.3, 8.43, 65)]
- `16:44:22` ✅ the rise board has 60 stocks
- `16:44:22` fall       [('CZR', 57, 17.27, -72.4, -3.73, 81), ('PHYS', 29, 7.93, -70.3, -6.5, 321), ('CART', 208, 20.92, -69.8, -8.42, 78), ('PCRX', 30, 24.26, -69.5, 1.15, 52), ('RHI', 44, 16.03, -68.9, -14.5, 35), ('VCLT', 103, 7.48, -66.7, -6.97, 164), ('GIL', 35, 19.3, -66.5, -8.37, 47), ('VICR', 105, 24.82, -66.1, -2.1, 25)]
- `16:44:22` ✅ the fall board has 60 stocks
- `16:44:22` share_rise [('ACCV', 51, 44.64, 12.8, 16.58, 120), ('IQLT', 66, 23.95, 83.4, 13.71, 219), ('BUG', 121, 27.67, 45.7, 12.81, 146), ('SPNT', 30, 32.19, 61.9, 12.73, 56), ('BWIN', 59, 30.96, -17.0, 12.23, 111), ('LEGN', 94, 38.15, 90.7, 11.39, 113), ('BBNX', 49, 31.86, 140.0, 11.27, 64), ('PHVS', 50, 45.55, 39.6, 11.11, 107)]
- `16:44:22` ✅ the share_rise board has 60 stocks
- `16:44:22` share_fall [('RHI', 44, 16.03, -68.9, -14.5, 35), ('EXEL', 155, 13.92, -37.2, -13.12, 42), ('STC', 69, 16.12, 126.6, -13.11, 54), ('CFR', 39, 12.25, -56.9, -12.71, 17), ('PTGX', 74, 19.69, -58.0, -11.7, 27), ('DBX', 242, 14.65, 60.9, -11.53, 74), ('EEMV', 52, 6.48, 198.5, -11.28, 125), ('DIN', 33, 16.22, 27.8, -11.23, 45)]
- `16:44:22` ✅ the share_fall board has 60 stocks
- `16:44:22` blocks     [('NVD', 28, 1.09, 30.7, -0.14, 1904), ('SPDN', 47, 1.3, 12.2, -0.55, 1839), ('GOVT', 430, 6.91, 220.4, -4.68, 1724), ('ERY', 38, 4.81, 11.6, 0.61, 1415), ('TSLG', 27, 1.9, 68.9, 0.86, 1275), ('SH', 188, 10.89, 75.7, 4.95, 1202), ('LABD', 56, 7.59, -7.9, 1.62, 1121), ('MSTZ', 57, 5.7, 3.6, -0.67, 1099)]
- `16:44:22` ✅ the blocks board has 60 stocks
- `16:44:22` venues, week 2026-10-26: [('UBSA UBS ATS', 138.7, 13.32, 8.3), ('INCR INTELLIGENT CROSS LLC', 133.7, 12.84, 11.9), ('SGMT SIGMA X2', 99.7, 9.57, 9.1), ('EBXL LEVEL ATS', 71.9, 6.9, 13.7), ('CGXS ONECHRONOS', 64.4, 6.18, 16.4), ('MLIX INSTINCT X', 60.3, 5.79, 6.5), ('MSTX MS TRAJECTORY CROSS (', 52.6, 5.05, 16.5), ('MSPL MS POOL (ATS-4)', 48.3, 4.63, 3.1), ('BIDS BIDS ATS', 44.2, 4.24, 11.5), ('LATS THE BARCLAYS ATS', 33.8, 3.25, 20.2), ('IATS IBKR ATS', 33.7, 3.24, -2.5), ('JPMX JPM-X', 31.8, 3.05, 23.6), ('DLTA DEALERWEB', 30.2, 2.9, -0.7), ('PURE PURESTREAM', 29.2, 2.8, 25.8)]
- `16:44:22` ✅ 34 dark pools listed, the largest UBSA UBS ATS with 13.32% of dark-pool dollars
- `16:44:22` other off-exchange firms, week 2026-10-26: [('CITADEL SECURITIES LLC', 315.1, 23.04), ('VIRTU AMERICAS LLC', 178.6, 13.06), ('HRT FINANCIAL LP', 165.4, 12.1), ('GOLDMAN SACHS & CO. LLC', 119.2, 8.71), ('JANE STREET CAPITAL, LLC', 103.4, 7.56), ('MORGAN STANLEY & CO. LLC', 97.6, 7.14), ('G1 EXECUTION SERVICES, LLC', 87.9, 6.43), ('BOFA SECURITIES, INC.', 36.4, 2.66), ('TWO SIGMA SECURITIES, LLC', 29.4, 2.15), ('J.P. MORGAN SECURITIES LLC', 22.7, 1.66)]
# 5. Sizes; no identifier

- `16:44:22` documents 13605, 31.3 MB in all; headline 171 KB; whole table 2160 KB; NVDA's own 3.3 KB
- `16:44:22` ✅ no identifier in 400 documents (0 identifier-shaped values)
- `16:44:22` ✅ headline 171 KB; 124 s on the runner
