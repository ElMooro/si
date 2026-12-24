- `01:45:56` justhodl-institutions: Successful, 1375452 bytes, 393 files, 6144 MB, 900 s
- `01:46:00` justhodl-smart-money-holdings: Successful, 1347545 bytes, 391 files, 1024 MB, 600 s
**Status:** success  
**Duration:** 380.1s  
**Finished:** 2026-12-24T01:52:12+00:00  

## Data

| followed_bytes | late | managers_in_all | pages | pairs | period | reported | stocks | stocks_bytes | totals |
|---|---|---|---|---|---|---|---|---|---|
| 813369 | ['Oaktree Capital', 'Engine No. 1', 'Norges Bank'] | 8919 | 3006 | 80 | 2026-09-30 | 103 | 7383 | 4687018 | {"followed": 106, "reported": 103, "conviction": 91, "conviction_in_both": 90, "value": 5736097862804, "bought": 721900302170, "sold": 788630120820, "net": -66729818641, "puts": 585626766778, "calls": 530120455587} |

## Log
- `01:46:04` justhodl-whales: Successful, 1347399 bytes, 391 files, 1024 MB, 600 s
- `01:52:08` justhodl-institutions: 363 s, error None
{"ok": true, "dry_run": false, "rebuilt": true, "notes": ["loaded 01jun2026-31aug2026_form13f.zip: 9000 filings, 3519012 rows (37 s)", "loaded 01sep2026-30nov2026_form13f.zip: 9191 filings, 3836983 rows (75 s)", "loaded harvest-2026-12-01.zip: 82 filings, 36776 rows (76 s)", "amendments marked new holdings that are the list again or part of it again, not added a second time: 13 this quarter, 36 the quarter before", "a CUSIP the reference gave to an unrelated company, set right by the name filers write: 21 (['ABTC', 'AGH', 'AREN', 'BBBY', 'BKH', 'BMO', 'CYPH', 'FNGR', 'FWONK', 'GAMB', 'IMMP', 'INDV', 'KRSA', 'LEG', 'LIN', 'MGPI', 'TBRG', 'UL', 'VIVS', 'VRAR'])", "standing filings 8919 / 8974, comparable managers 8547, positions 5130262, priced securities 42255, manager-security pairs 2813913 (215 s)", "securities read: 15932 named, 9467 unnamed, 56 splits, 462 set aside (292 s)", "followed managers: 103 of 106 reported, 7383 stocks (307 s)"], "quarters_read_now": [], "period": "2026-09-30", "prior": "2026-06-30", "quality": {"filings_read": 18273, "rows_read": 7392771, "rows_without_identifier": 0, "managers": 8919, "managers_before": 8974, "managers_in_both": 8547, "amended": 123, "amendments_reread": 13, "amendments_reread_before": 36, "filed_in_thousands": 288, "securities_named": 15932, "securities_unnamed": 9467, "value_named_usd": 73961531311953, "value_unnamed_usd": 102602225171, "named_share_pct": 99.86, "value_as_reported_usd": 71653582776075, "same_security_new_cusip": 185, "splits_read": 56, "positions_set_aside": 6518, "rows_value_and_shares_disagree": 6056, "managers_whose_book_changed_size": 139, "named_by_openfigi_master": 690, "new_listings": 184, "gone": 95}, "totals": {"managers": 8919, "managers_in_both": 8547, "value_usd": 74064133537124, "bought_usd"
- `01:52:09` justhodl-smart-money-holdings: 2 s, error None
{"statusCode": 200, "body": "{\"n_funds\": 60, \"n_symbols\": 4089, \"as_of\": \"Q3 2026\", \"no_report\": [\"Norges Bank Investment Mgmt\", \"Oaktree Capital Mgmt\", \"Engine No. 1\", \"Two Sigma Advisers\"], \"elapsed_seconds\": 0.6}"}
- `01:52:11` justhodl-whales: 2 s, error None
{"ok": true, "quarter": "2026Q3", "n_whales_ok": 33, "n_stocks": 5078}
- `01:52:12` managers whose figure differs from the whole table: none
- `01:52:12` BlackRock                        index    $6767.6B  5552 net +46.12B puts 3.83B calls 11.95B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `01:52:12` Vanguard Capital Management      index    $4762.6B  4071 net +29.29B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `01:52:12` State Street                     index    $3429.5B  4119 net +33.32B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `01:52:12` Fidelity (FMR)                   index    $2314.6B  5542 net +7.77B puts 2.06B calls 0.04B top ['NVDA', 'AAPL', 'MSFT', 'GOOGL', 'AMZN']
- `01:52:12` Vanguard Portfolio Management    index    $2213.8B  3125 net +14.50B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AVGO', 'GOOGL']
- `01:52:12` Morgan Stanley                   bank     $1945.1B  7702 net +41.43B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `01:52:12` Geode                            index    $1925.6B  4374 net +33.40B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `01:52:12` JPMorgan Chase                   bank     $1726.0B  6962 net +0.02B puts 104.94B calls 185.16B top ['NVDA', 'MSFT', 'AAPL', 'GOOG', 'AMZN']
- `01:52:12` Bank of America                  bank     $1557.2B  5620 net +12.46B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'VUG', 'VTV']
- `01:52:12` Goldman Sachs                    bank     $902.4B  5517 net -49.76B puts 171.38B calls 92.58B top ['NVDA', 'AAPL', 'MSFT', 'SPY', 'GOOGL']
- `01:52:12` Capital World                    active   $824.0B   637 net -7.83B puts 0.00B calls 0.00B top ['AVGO', 'MSFT', 'GOOGL', 'META', 'PM']
- `01:52:12` Capital Research Global          active   $704.3B   422 net -7.06B puts 0.00B calls 0.00B top ['MSFT', 'NVDA', 'AVGO', 'META', 'AMZN']
- `01:52:12` Berkshire Hathaway               value    $304.2B    30 net -1.38B puts 0.00B calls 0.00B top ['AAPL', 'AXP', 'KO', 'GOOGL', 'BAC']
- `01:52:12` NVIDIA                           ai       $48.3B     8 net -6.44B puts 0.00B calls 0.00B top ['SPCX', 'INTC', 'CRWV', 'COHR', 'SNPS']
- `01:52:12` Pershing Square (Ackman)         activist $30.8B    16 net -0.05B puts 0.00B calls 0.00B top ['PS', 'UBER', 'AMZN', 'MSFT', 'META']
- `01:52:12` Situational Awareness            ai       $0.5B     5 net +0.00B puts 0.00B calls 1.04B top ['SHAZ', 'CLSK', 'IREN', 'BTDR', 'FRMI']
- `01:52:12` bought: [['META', 7.89, 58, 35, 22], ['INTC', 7.64, 40, 34, 6], ['ORCL', 5.08, 31, 20, 12], ['MSFT', 3.76, 50, 28, 22], ['DHR', 3.61, 34, 17, 20], ['MA', 2.45, 38, 19, 17], ['JPM', 2.4, 30, 12, 20], ['WDC', 2.36, 25, 19, 8]]
- `01:52:12` sold: [['GME 0 04/01/30', -68.06, 0, 0, 1], ['MU', -10.29, 35, 20, 17], ['GME 0 06/15/32', -7.67, 0, 0, 1], ['LLY', -4.81, 32, 11, 20], ['RCL', -3.73, 18, 12, 8], ['GOOGL', -3.5, 49, 20, 35], ['AAPL', -3.33, 31, 9, 20], ['AMD', -3.11, 34, 11, 25]]
- `01:52:12` started: [['MBGL', 0.17, 14, 14, 2], ['PBAM', 0.02, 9, 9, 0], ['META', 7.89, 58, 35, 22], ['MEDP', 0.28, 18, 15, 4], ['AVTR', -0.07, 21, 13, 7], ['QMCO', 0.12, 12, 12, 0], ['SDGR', 0.05, 17, 11, 6], ['UEC', 0.06, 15, 15, 1]]
- `01:52:12` left: [['DBRG', -0.15, 0, 0, 13], ['QCOM', -1.01, 21, 9, 20], ['DPC', -0.01, 17, 10, 12], ['VICR', 0.18, 12, 7, 14], ['GOOGL', -3.5, 49, 20, 35], ['DKS', -0.54, 17, 13, 12], ['DLR', -0.26, 18, 10, 15], ['AVAV', 0.01, 11, 6, 12]]
- `01:52:12` most_held: [['AMZN', -0.7, 59, 25, 32], ['META', 7.89, 58, 35, 22], ['MSFT', 3.76, 50, 28, 22], ['GOOGL', -3.5, 49, 20, 35], ['TSM', 0.07, 48, 29, 19], ['NVDA', -1.02, 47, 26, 22], ['INTC', 7.64, 40, 34, 6], ['V', -1.52, 40, 14, 27]]
- `01:52:12` big_bets: [['META', 7.89, 58, 35, 22], ['AMZN', -0.7, 59, 25, 32], ['MSFT', 3.76, 50, 28, 22], ['NVDA', -1.02, 47, 26, 22], ['TSM', 0.07, 48, 29, 19], ['SPCX', -1.25, 36, 24, 17], ['GOOG', 0.25, 39, 18, 21], ['V', -1.52, 40, 14, 27]]
- `01:52:12` whales: 33 managers, failed []; inflow [['INTC', 4.61], ['CAT', 2.16], ['MU', 1.94], ['CRM', 1.88], ['SHOP', 1.81], ['QQQ', 1.6], ['PG', 1.51], ['PFE', 1.36]]
- `01:52:12` whales before: 33; inflow [['INTC', 4.6], ['SKHY', 2.98], ['CAT', 2.16], ['MU', 1.94], ['CRM', 1.88], ['SHOP', 1.82], ['QQQ', 1.6], ['PG', 1.51]]
- `01:52:12` holdings: 60 of 64 managers, 4089 stocks, no report ['Norges Bank Investment Mgmt', 'Oaktree Capital Mgmt', 'Engine No. 1', 'Two Sigma Advisers']
- `01:52:12` NVDA followed: [['BlackRock, Inc.', 443259526429, 'cut'], ['VANGUARD CAPITAL MANAGEMENT LLC', 351842398380, 'unchanged'], ['STATE STREET CORP', 234106708361, 'added'], ['FMR LLC', 213034650490, 'cut'], ['GEODE CAPITAL MANAGEMENT, LLC', 140166073342, 'added'], ['VANGUARD PORTFOLIO MANAGEMENT LLC', 116984343568, 'cut']]
