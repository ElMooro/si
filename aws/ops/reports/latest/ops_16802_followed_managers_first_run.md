- `02:03:07` justhodl-institutions: Successful, 1376060 bytes, 393 files, 6144 MB, 900 s
- `02:03:11` justhodl-smart-money-holdings: Successful, 1347545 bytes, 391 files, 1024 MB, 600 s
**Status:** success  
**Duration:** 761.4s  
**Finished:** 2026-12-24T02:15:44+00:00  

## Data

| followed_bytes | late | managers_in_all | pages | pairs | period | reported | stocks | stocks_bytes | totals |
|---|---|---|---|---|---|---|---|---|---|
| 814075 | ['Oaktree Capital', 'Engine No. 1', 'Norges Bank'] | 8919 | 3006 | 80 | 2026-09-30 | 103 | 7326 | 4673956 | {"followed": 106, "reported": 103, "conviction": 91, "conviction_in_both": 90, "value": 5729189929519, "bought": 719176562297, "sold": 709326720715, "net": 9849841590, "puts": 585626141396, "calls": 530112925096} |

## Log
- `02:03:15` justhodl-whales: Successful, 1347399 bytes, 391 files, 1024 MB, 600 s
- `02:15:40` justhodl-institutions: 745 s, error None
{"ok": true, "dry_run": false, "rebuilt": true, "notes": ["loaded 01jun2026-31aug2026_form13f.zip: 9000 filings, 3519012 rows (38 s)", "loaded 01sep2026-30nov2026_form13f.zip: 9191 filings, 3836983 rows (77 s)", "loaded harvest-2026-12-01.zip: 82 filings, 36776 rows (77 s)", "amendments marked new holdings that are the list again or part of it again, not added a second time: 13 this quarter, 36 the quarter before", "a CUSIP the reference gave to an unrelated company, set right by the name filers write: 21 (['ABTC', 'AGH', 'AREN', 'BBBY', 'BKH', 'BMO', 'CYPH', 'FNGR', 'FWONK', 'GAMB', 'IMMP', 'INDV', 'KRSA', 'LEG', 'LIN', 'MGPI', 'TBRG', 'UL', 'VIVS', 'VRAR'])", "bonds entered as shares, set aside: 10376 rows, largest [('BA 6 10/15/27', 'Capital World Investors', '2026-06-30', 2213942391), ('ORCL 6.5 01/15/29 D', 'Capital Research Global Investors', '2026-09-30', 2152256357), ('BA 6 10/15/27', 'Capital World Investors', '2026-09-30', 1290518488), ('ORCL 6.5 01/15/29 D', 'Capital Research Global Investors', '2026-06-30', 843594315), ('HPE 7.625 09/01/27', 'Aequim Alternative Investments LP', '2026-09-30', 719664000)]", "standing filings 8919 / 8974, comparable managers 8549, positions 5130262, priced securities 42255, manager-security pairs 2807244 (645 s)", "securities read: 15671 named, 9243 unnamed, 56 splits, 462 set aside (722 s)", "followed managers: 103 of 106 reported, 7326 stocks (738 s)"], "quarters_read_now": [], "period": "2026-09-30", "prior": "2026-06-30", "quality": {"filings_read": 18273, "rows_read": 7392771, "rows_without_identifier": 0, "managers": 8919, "managers_before": 8974, "managers_in_both": 8549, "amended": 123, "amendments_reread": 13, "amendments_reread_before": 36, "filed_in_thousands": 288, "securities_named": 15671, "securities_unnamed": 92
- `02:15:42` justhodl-smart-money-holdings: 2 s, error None
{"statusCode": 200, "body": "{\"n_funds\": 60, \"n_symbols\": 4076, \"as_of\": \"Q3 2026\", \"no_report\": [\"Norges Bank Investment Mgmt\", \"Oaktree Capital Mgmt\", \"Engine No. 1\", \"Two Sigma Advisers\"], \"elapsed_seconds\": 0.8}"}
- `02:15:44` justhodl-whales: 2 s, error None
{"ok": true, "quarter": "2026Q3", "n_whales_ok": 33, "n_stocks": 5044}
- `02:15:44` managers whose figure differs from the whole table: none
- `02:15:44` BlackRock                        index    $6765.9B  5539 net +46.17B puts 3.83B calls 11.95B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:15:44` Vanguard Capital Management      index    $4762.6B  4071 net +29.29B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:15:44` State Street                     index    $3429.1B  4104 net +33.36B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:15:44` Fidelity (FMR)                   index    $2313.8B  5528 net +7.84B puts 2.06B calls 0.04B top ['NVDA', 'AAPL', 'MSFT', 'GOOGL', 'AMZN']
- `02:15:44` Vanguard Portfolio Management    index    $2213.8B  3125 net +14.50B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AVGO', 'GOOGL']
- `02:15:44` Morgan Stanley                   bank     $1944.9B  7674 net +41.40B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:15:44` Geode                            index    $1925.6B  4374 net +33.40B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:15:44` JPMorgan Chase                   bank     $1725.9B  6944 net +0.01B puts 104.94B calls 185.16B top ['NVDA', 'MSFT', 'AAPL', 'GOOG', 'AMZN']
- `02:15:44` Bank of America                  bank     $1557.1B  5603 net +12.47B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'VUG', 'VTV']
- `02:15:44` Goldman Sachs                    bank     $902.4B  5503 net -49.73B puts 171.38B calls 92.58B top ['NVDA', 'AAPL', 'MSFT', 'SPY', 'GOOGL']
- `02:15:44` Capital World                    active   $822.6B   633 net -7.13B puts 0.00B calls 0.00B top ['AVGO', 'MSFT', 'GOOGL', 'META', 'PM']
- `02:15:44` Capital Research Global          active   $701.8B   419 net -8.38B puts 0.00B calls 0.00B top ['MSFT', 'NVDA', 'AVGO', 'META', 'AMZN']
- `02:15:44` Berkshire Hathaway               value    $304.2B    30 net -1.38B puts 0.00B calls 0.00B top ['AAPL', 'AXP', 'KO', 'GOOGL', 'BAC']
- `02:15:44` NVIDIA                           ai       $48.3B     8 net -6.44B puts 0.00B calls 0.00B top ['SPCX', 'INTC', 'CRWV', 'COHR', 'SNPS']
- `02:15:44` Pershing Square (Ackman)         activist $30.8B    16 net -0.05B puts 0.00B calls 0.00B top ['PS', 'UBER', 'AMZN', 'MSFT', 'META']
- `02:15:44` Situational Awareness            ai       $0.5B     5 net +0.00B puts 0.00B calls 1.04B top ['SHAZ', 'CLSK', 'IREN', 'BTDR', 'FRMI']
- `02:15:44` bought: [['META', 7.89, 58, 35, 22], ['INTC', 7.64, 40, 34, 6], ['ORCL', 5.08, 31, 20, 12], ['MSFT', 3.76, 50, 28, 22], ['DHR', 3.61, 34, 17, 20], ['MA', 2.45, 38, 19, 17], ['JPM', 2.4, 30, 12, 20], ['WDC', 2.36, 25, 19, 8]]
- `02:15:44` sold: [['MU', -10.29, 35, 20, 17], ['LLY', -4.81, 32, 11, 20], ['RCL', -3.73, 18, 12, 8], ['GOOGL', -3.5, 49, 20, 35], ['AAPL', -3.33, 31, 9, 20], ['AMD', -3.11, 34, 11, 25], ['BAC', -3.07, 30, 7, 27], ['ILMN', -2.61, 20, 7, 14]]
- `02:15:44` started: [['MBGL', 0.17, 14, 14, 2], ['PBAM', 0.02, 9, 9, 0], ['META', 7.89, 58, 35, 22], ['MEDP', 0.28, 18, 15, 4], ['AVTR', -0.07, 21, 13, 7], ['QMCO', 0.12, 12, 12, 0], ['SDGR', 0.05, 17, 11, 6], ['UEC', 0.06, 15, 15, 1]]
- `02:15:44` left: [['DBRG', -0.15, 0, 0, 13], ['QCOM', -1.01, 21, 9, 20], ['DPC', -0.01, 17, 10, 12], ['VICR', 0.18, 12, 7, 14], ['GOOGL', -3.5, 49, 20, 35], ['DKS', -0.54, 17, 13, 12], ['DLR', -0.26, 18, 10, 15], ['AVAV', 0.01, 11, 6, 12]]
- `02:15:44` most_held: [['AMZN', -0.7, 59, 25, 32], ['META', 7.89, 58, 35, 22], ['MSFT', 3.76, 50, 28, 22], ['GOOGL', -3.5, 49, 20, 35], ['TSM', 0.07, 48, 29, 19], ['NVDA', -1.02, 47, 26, 22], ['INTC', 7.64, 40, 34, 6], ['V', -1.52, 40, 14, 27]]
- `02:15:44` big_bets: [['META', 7.89, 58, 35, 22], ['AMZN', -0.7, 59, 25, 32], ['MSFT', 3.76, 50, 28, 22], ['NVDA', -1.02, 47, 26, 22], ['TSM', 0.07, 48, 29, 19], ['SPCX', -1.25, 36, 24, 17], ['GOOG', 0.25, 39, 18, 21], ['V', -1.52, 40, 14, 27]]
- `02:15:44` whales: 33 managers, failed []; inflow [['INTC', 4.61], ['CAT', 2.16], ['MU', 1.94], ['CRM', 1.88], ['SHOP', 1.81], ['QQQ', 1.6], ['PG', 1.51], ['PFE', 1.36]]
- `02:15:44` whales before: 33; inflow [['INTC', 4.61], ['CAT', 2.16], ['MU', 1.94], ['CRM', 1.88], ['SHOP', 1.81], ['QQQ', 1.6], ['PG', 1.51], ['PFE', 1.36]]
- `02:15:44` holdings: 60 of 64 managers, 4076 stocks, no report ['Norges Bank Investment Mgmt', 'Oaktree Capital Mgmt', 'Engine No. 1', 'Two Sigma Advisers']
- `02:15:44` NVDA followed: [['BlackRock, Inc.', 443259526429, 'cut'], ['VANGUARD CAPITAL MANAGEMENT LLC', 351842398380, 'unchanged'], ['STATE STREET CORP', 234106708361, 'added'], ['FMR LLC', 213034650490, 'cut'], ['GEODE CAPITAL MANAGEMENT, LLC', 140166073342, 'added'], ['VANGUARD PORTFOLIO MANAGEMENT LLC', 116984343568, 'cut']]
