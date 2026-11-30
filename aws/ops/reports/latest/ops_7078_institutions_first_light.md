# 7078 - institutions (every 13F filer): first light, 2026-11-30T04:17+00:00

**Status:** success  
**Duration:** 665.4s  
**Finished:** 2026-11-30T04:28:38+00:00  

## Data

| failed_checks | head_sha | managers | period | quarters | ran | tickers |
|---|---|---|---|---|---|---|
| 0 | 48a7fdba6267 | 8857 | 2026-06-30 | 14 | 2026-11-30T04:22:53+00:00 | 15579 |

## Log
## The function, its code, its schedule

- `04:17:33` justhodl-institutions: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T04:10:16
- `04:17:33` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'inst_build.py']
- `04:17:34` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `04:17:34` ✅ the function and justhodl-institutions-daily cron(22 23 * * ? *) (UTC, target justhodl-institutions) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `04:17:35` ✅ manifest uploaded: 1051 entries + justhodl-institutions-daily cron(22 23 * * ? *); backup backups/schedule-manifest/20261130T041734Z/ in the private bucket
## The older quarters, read on the runner and kept

- `04:17:36` 13F windows in the warehouse: 18; the newest two are the function's own; older to read: ['01dec2025-28feb2026_form13f.zip', '01sep2025-30nov2025_form13f.zip', '01jun2025-31aug2025_form13f.zip', '01mar2025-31may2025_form13f.zip', '01dec2024-28feb2025_form13f.zip', '01sep2024-30nov2024_form13f.zip', '01jun2024-31aug2024_form13f.zip', '01mar2024-31may2024_form13f.zip', '01jan2024-29feb2024_form13f.zip', '2023q4_form13f.zip', '2023q3_form13f.zip', '2023q2_form13f.zip']
- `04:18:11` 2025-12-31 kept: 8625 filers, 14128 tickers, $65.4tn, 184 KB (30 s)
- `04:18:39` 2025-09-30 kept: 8024 filers, 13531 tickers, $63.6tn, 177 KB (28 s)
- `04:19:07` 2025-06-30 kept: 8039 filers, 13084 tickers, $75.1tn, 171 KB (28 s)
- `04:19:35` 2025-03-31 kept: 7987 filers, 12578 tickers, $51.9tn, 165 KB (28 s)
- `04:20:03` 2024-12-31 kept: 7947 filers, 12472 tickers, $55.0tn, 163 KB (28 s)
- `04:20:29` 2024-09-30 kept: 7347 filers, 12148 tickers, $52.6tn, 159 KB (26 s)
- `04:20:55` 2024-06-30 kept: 7284 filers, 12220 tickers, $49.5tn, 159 KB (26 s)
- `04:21:20` 2024-03-31 kept: 7223 filers, 11936 tickers, $47.6tn, 156 KB (25 s)
- `04:21:44` 2023-12-31 kept: 7179 filers, 12070 tickers, $44.3tn, 157 KB (24 s)
- `04:22:08` 2023-09-30 kept: 6946 filers, 12002 tickers, $38.8tn, 156 KB (24 s)
- `04:22:30` 2023-06-30 kept: 6913 filers, 11911 tickers, $40.2tn, 155 KB (23 s)
- `04:22:53` 2023-03-31 kept: 6854 filers, 11875 tickers, $38.1tn, 155 KB (23 s)
- `04:22:53` ✅ 12 older quarters are on file for the function's first run
## First light: one run

- `04:22:54` ONE run started by hand at 04:22:53 UTC (HTTP 202)
- `04:28:16` data/institutions.json was written 04:28:13 UTC, 319 s after the start
## What it wrote

- `04:28:24` version 1.0.0, generated 2026-11-30T04:22:55+00:00, quarter 2026-06-30 against 2026-03-31, run 264.3 s
- `04:28:24` quality: {"filings_read": 18081, "rows_read": 6931989, "rows_without_identifier": 0, "managers": 8857, "managers_before": 8871, "managers_in_both": 8455, "amended": 136, "filed_in_thousands": 339, "securities_named": 15579, "securities_unnamed": 10400, "value_named_usd": 74763861117092, "value_unnamed_usd": 205341153181, "named_share_pct": 99.73, "value_as_reported_usd": 72120051607610, "same_security_new_cusip": 207, "splits_read": 43, "positions_set_aside": 5297, "rows_value_and_shares_disagree": 5004, "managers_whose_book_changed_size": 150, "named_by_openfigi_master": 626, "new_listings": 226, "gone": 73}
- `04:28:24` totals: {"managers": 8857, "managers_in_both": 8455, "value_usd": 74969202270273, "bought_usd": 5970650307489, "sold_usd": 5241543390856, "net_usd": 729106916678, "securities": 25979, "stocks_value_usd": 65105250574219, "etfs_value_usd": 9658610542873, "etfs_net_usd": 381839902472, "stocks_net_usd": 521638160959, "new_listings_value_usd": 865201198185, "gone_value_usd": 133159246225}
- `04:28:24` quarters: [('2023-03-31', 6854, False, 11875), ('2023-06-30', 6913, False, 11911), ('2023-09-30', 6946, False, 12002), ('2023-12-31', 7179, False, 12070), ('2024-03-31', 7223, False, 11936), ('2024-06-30', 7284, False, 12220), ('2024-09-30', 7347, False, 12148), ('2024-12-31', 7947, False, 12472), ('2025-03-31', 7987, False, 12578), ('2025-06-30', 8039, False, 13084), ('2025-09-30', 8024, False, 13531), ('2025-12-31', 8625, False, 14128), ('2026-03-31', 8871, True, 14569), ('2026-06-30', 8857, True, 14911)]
- `04:28:24` ✅ 2026-06-30 against 2026-03-31: 8857 managers, 8455 in both quarters, 99.73% of the dollars named by ticker
- `04:28:24` ✅ held $74.97tn; bought $5.97tn, sold $5.24tn; new listings $0.87tn and delistings $0.13tn apart
- `04:28:24` ✅ 14 quarters on file, 2023-03-31 to 2026-06-30
- `04:28:25` ✅ the whole tables: 15579 tickers, 8903 managers (3000 with a page)
- `04:28:28` ✅ 15579 ticker documents and 3000 manager documents are in the bucket
## Against FMP's reading of the same filings

- `04:28:29` AAPL: 6106 holders, 9.695bn shares, new 98, closed 84, added 2461, cut 2855, net $16.38bn, 14 quarters | FMP 6500 holders, 9.782bn shares
- `04:28:29` MSFT: 6205 holders, 5.502bn shares, new 117, closed 116, added 3123, cut 2378, net $9.68bn, 14 quarters | FMP 6616 holders, 5.545bn shares
- `04:28:30` NVDA: 5948 holders, 16.792bn shares, new 201, closed 106, added 2882, cut 2284, net $28.11bn, 14 quarters | FMP 6505 holders, 16.925bn shares
- `04:28:30` XOM: 4253 holders, 2.712bn shares, new 89, closed 603, added 1582, cut 1907, net $-11.87bn, 2 quarters | FMP 4416 holders, 2.749bn shares
- `04:28:31` JPM: 5121 holders, 1.969bn shares, new 152, closed 91, added 2180, cut 2042, net $-5.04bn, 14 quarters | FMP 5331 holders, 1.989bn shares
- `04:28:31` TSLA: 4285 holders, 1.687bn shares, new 215, closed 118, added 2030, cut 1351, net $17.06bn, 14 quarters | FMP 4648 holders, 1.703bn shares
- `04:28:32` SPY: 4634 holders, 0.603bn shares, new 178, closed 103, added 1753, cut 1855, net $35.81bn, 14 quarters | FMP 5222 holders, 0.604bn shares
- `04:28:32` PLTR: 2840 holders, 1.450bn shares, new 154, closed 300, added 1237, cut 1093, net $7.17bn, 14 quarters | FMP 3123 holders, 1.467bn shares
- `04:28:33` COST: 4225 holders, 0.323bn shares, new 129, closed 132, added 1683, cut 1694, net $2.99bn, 14 quarters | FMP 4394 holders, 0.327bn shares
- `04:28:33` KO: 3624 holders, 3.239bn shares, new 159, closed 87, added 1497, cut 1336, net $0.05bn, 14 quarters | FMP 3748 holders, 3.321bn shares
- `04:28:33` ✅ on 10 names shares differ from FMP's by a median of 1.0% (largest 2.5%), holders by 6.1%
- `04:28:33` ✅ AAPL opens with 14 quarters and its 25 largest holders: [('BlackRock, Inc.', 1163), ('VANGUARD CAPITAL MANAG', 959), ('STATE STREET CORP', 615), ('GEODE CAPITAL MANAGEME', 371)]
- `04:28:33` AAPL quarters (holders): [('2023-03-31', 4316), ('2023-06-30', 4413), ('2023-09-30', 4456), ('2023-12-31', 4682), ('2024-03-31', 4794), ('2024-06-30', 4941), ('2024-09-30', 4943), ('2024-12-31', 5404), ('2025-03-31', 5430), ('2025-06-30', 5454), ('2025-09-30', 5478), ('2025-12-31', 5893), ('2026-03-31', 6106), ('2026-06-30', 6106)]
## Through the site

- `04:28:34` ✅ /data/institutions.json answers 200, 506 KB, the document expected
- `04:28:35` ✅ /data/institutions/stocks.json answers 200, 2880 KB, the document expected
- `04:28:35` ✅ /data/institutions/managers.json answers 200, 1488 KB, the document expected
- `04:28:36` ✅ /data/institutions/t/AAPL.json answers 200, 6 KB, the document expected
- `04:28:36` ✅ /data/institutions/m/1067983.json answers 200, 6 KB, the document expected
- `04:28:36` the quarter file through the site: 200 (425160 bytes) - it holds tickers and counts only
## The run's own account

- `04:28:38` ✅ no error, timeout or memory failure in its log: []
- `04:28:38` state: period 2026-06-30, fingerprint set True, quarters read or on file 14, documents marked 18584, unfolded False
- `04:28:38` ✅ institutions is lit: 2026-06-30, 8857 managers, 15579 tickers
