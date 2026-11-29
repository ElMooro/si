# 7051 - the BIS exchange-rate bank and the Dollar desk 1.2.0: first light, 2026-11-29T18:05+00:00

**Status:** success  
**Duration:** 41.3s  
**Finished:** 2026-11-29T18:06:03+00:00  

## Data

| bank_ran | blank | desk_ran | drawn | failed_checks |
|---|---|---|---|---|
| 2026-11-29T18:05:25+00:00 | 8 | 2026-11-29T18:05:35+00:00 | 9 | 0 |

## Log
## 1. The bank's function, its code, its schedule

- `18:05:22` justhodl-bis-xru: python3.12, 512 MB, 120 s, state Active, last update Successful, code changed 2026-11-29T18:02:53
- `18:05:23` ✅ justhodl-bis-xru holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'xru_bank.py']
- `18:05:24` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `18:05:24` ✅ the function and justhodl-bis-xru-daily cron(37 21 * * ? *) (UTC, target justhodl-bis-xru) match config.json; one request to the BIS a day, no self-retry
## 2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `18:05:25` ✅ manifest uploaded: 1046 entries + justhodl-bis-xru-daily cron(37 21 * * ? *); backup backups/schedule-manifest/20261129T180524Z/ in the private bucket
## 3. The bank's first light: one run, one request to the BIS

- `18:05:33` ✅ ONE run of the bank by hand at 18:05:25 UTC, 5.0 s: 192 economies, 121127 monthly values, newest month 2026-10, 15.6 MB from the BIS
- `18:05:34` ✅ the bank holds 192 economies since 2000-01, newest month 2026-10 (economies by their newest month, last four: {'2026-07': 8, '2026-08': 27, '2026-09': 51, '2026-10': 77}); the BIS's own answer is kept beside it (860 KB); the summary names the same answer
## 4. The Dollar desk 1.2.0

- `18:05:34` justhodl-dollar-desk: python3.12, 1024 MB, 300 s, state Active, last update Successful, code changed 2026-11-29T18:03:14
- `18:05:35` ✅ justhodl-dollar-desk holds the repo's 8 modules, byte for byte: ['lambda_function.py', 'dw_catalog.py', 'dw_desk.py', 'dw_dollar.py', 'dw_monthly.py', 'dw_universe.py', 'dw_warehouse.py', 'gm_math.py']
- `18:05:35` the desk's document before: version 1.1.0, generated 2026-11-29T17:01:32+00:00, 167 of 184 countries drawn
- `18:06:01` ✅ ONE run of the desk by hand at 18:05:35 UTC, 25.3 s: 131 currencies for 176 of 184 countries; the resolver was asked for 0 series; 131 currency documents written
## 5. What the desk's document says now

- `18:06:01` ✅ version 1.2.0, generated 2026-11-29T18:05:36+00:00: 176 of 184 countries drawn, 9 of them from the BIS's month-ends; 8 blank; each of the 16 without a daily quote is drawn or says why not
- `18:06:01` ✅ AOA (AGO): 913.0 to the dollar at the end of 2026-09, as the bank holds it; against the dollar {'1M': -0.01, '3M': -0.05, '6M': -0.1, '1Y': -0.11, 'YTD': -0.08} -> STEADY (fixed)
- `18:06:01` ✅ AZN (AZE): 1.7 to the dollar at the end of 2026-08, as the bank holds it; against the dollar {'1M': 0.0, '3M': 0.0, '6M': 0.0, '1Y': 0.0, 'YTD': 0.0} -> STEADY (fixed)
- `18:06:01` ✅ BYN (BLR): 2.9462 to the dollar at the end of 2026-10, as the bank holds it; against the dollar {'1M': 2.79, '3M': -1.12, '6M': -4.18, '1Y': 1.05, 'YTD': -1.48} -> MIXED
- `18:06:01` ✅ ERN (ERI): 15.075 to the dollar at the end of 2026-09, as the bank holds it; against the dollar {'1M': 0.0, '3M': 0.0, '6M': 0.0, '1Y': 0.0, 'YTD': 0.0} -> STEADY (fixed)
- `18:06:01` ✅ KGS (KGZ): 87.45 to the dollar at the end of 2026-07, as the bank holds it; against the dollar {'1M': 0.0, '3M': -0.02, '6M': 0.0, '1Y': 0.0, 'YTD': -0.04} -> STEADY (fixed)
- `18:06:01` ✅ MNT (MNG): 3595.63 to the dollar at the end of 2026-09, as the bank holds it; against the dollar {'1M': -0.01, '3M': -0.44, '6M': -0.75, '1Y': -0.08, 'YTD': -1.08} -> STEADY
- `18:06:01` ✅ SBD (SLB): 8.07103 to the dollar at the end of 2026-09, as the bank holds it; against the dollar {'1M': -0.72, '3M': 0.57, '6M': -0.24, '1Y': 2.23, 'YTD': 0.81} -> STEADY
- `18:06:01` ✅ SRD (SUR): 37.704 to the dollar at the end of 2026-09, as the bank holds it; against the dollar {'1M': 0.22, '3M': -0.45, '6M': -0.73, '1Y': 1.52, 'YTD': 1.12} -> STEADY
- `18:06:01` ✅ VUV (VUT): 116.2 to the dollar at the end of 2026-08, as the bank holds it; against the dollar {'1M': 0.86, '3M': -0.09, '6M': 0.6, '1Y': 2.5, 'YTD': 2.75} -> STEADY
- `18:06:01`   blank IRR: the iranian rial has no quote in any price bank; the BIS's last month-end for it is May 2024 (42000.0 to the dollar, unchanged for 69 months before): too old to draw
- `18:06:01`   blank KPW: the north korean won has no quote in any price bank, and the BIS publishes no rate for it
- `18:06:01`   blank MRU: the mauritanian ouguiya has no quote in any price bank; the BIS's last month-end for it is August 2024 (396.0 to the dollar, in the old MRO): too old to draw
- `18:06:01`   blank SSP: the south sudanese pound has no quote in any price bank; the BIS's last month-end for it is May 2025 (4503.19 to the dollar): too old to draw
- `18:06:01`   blank SYP: the syrian pound has no quote in any price bank; the BIS's last month-end for it is July 2017 (11.225 to the dollar, unchanged for 210 months before): too old to draw
- `18:06:01`   blank VES: the venezuelan bolivar has no quote in any price bank; the BIS's last month-end for it is November 2025 (245.056 to the dollar, in the old VEF): too old to draw
- `18:06:01`   blank ZWG: the zimbabwe gold has no quote in any price bank; the BIS's last month-end for it is December 2023 (6104.72 to the dollar, in the old ZWL): too old to draw
- `18:06:02` ✅ each monthly currency has its own document of month-ends: ['AOA', 'AZN', 'BYN', 'ERN', 'KGS', 'MNT', 'SBD', 'SRD', 'VUV']
- `18:06:02` ✅ the rest is as it was: 103 cards, 15 shortage measures, closes of 2026-11-27
- `18:06:02` ✅ nothing in it that should not be published
- `18:06:03` ✅ the site hands out the same document (2026-11-29T18:05:36+00:00)
- `18:06:03` ✅ the BIS exchange-rate bank is in the warehouse and the Dollar desk draws 9 more countries from it
