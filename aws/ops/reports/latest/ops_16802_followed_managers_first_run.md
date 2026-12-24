- `02:34:34` justhodl-institutions: Successful, 1380630 bytes, 394 files, 6144 MB, 900 s
- `02:34:38` justhodl-smart-money-holdings: Successful, 1351915 bytes, 392 files, 1024 MB, 600 s
**Status:** success  
**Duration:** 345.7s  
**Finished:** 2026-12-24T02:40:15+00:00  

## Data

| followed_bytes | late | managers_in_all | pages | pairs | period | reported | stocks | stocks_bytes | totals |
|---|---|---|---|---|---|---|---|---|---|
| 814068 | ['Oaktree Capital', 'Engine No. 1', 'Norges Bank'] | 8919 | 3006 | 80 | 2026-09-30 | 103 | 7334 | 4678068 | {"followed": 106, "reported": 103, "conviction": 91, "conviction_in_both": 90, "value": 5734033829794, "bought": 720897722054, "sold": 710337565241, "net": 10560156819, "puts": 585626141396, "calls": 530112925096} |

## Log
- `02:34:42` justhodl-whales: Successful, 1351769 bytes, 392 files, 1024 MB, 600 s
- `02:40:11` justhodl-institutions: 329 s, error None
{"ok": true, "dry_run": false, "rebuilt": true, "notes": ["loaded 01jun2026-31aug2026_form13f.zip: 9000 filings, 3519012 rows (37 s)", "loaded 01sep2026-30nov2026_form13f.zip: 9191 filings, 3836983 rows (75 s)", "loaded harvest-2026-12-01.zip: 82 filings, 36776 rows (76 s)", "amendments marked new holdings that are the list again or part of it again, not added a second time: 13 this quarter, 36 the quarter before", "a CUSIP the reference gave to an unrelated company, set right by the name filers write: 21 (['ABTC', 'AGH', 'AREN', 'BBBY', 'BKH', 'BMO', 'CYPH', 'FNGR', 'FWONK', 'GAMB', 'IMMP', 'INDV', 'KRSA', 'LEG', 'LIN', 'MGPI', 'TBRG', 'UL', 'VIVS', 'VRAR'])", "bonds entered as shares, set aside: 9238 rows, largest [('HPE 7.625 09/01/27', 'Aequim Alternative Investments LP', '2026-09-30', 719664000), ('HPE 7.625 09/01/27', 'VOYA INVESTMENT MANAGEMENT LLC', '2026-09-30', 501041970), ('HPE 7.625 09/01/27', 'Aequim Alternative Investments LP', '2026-06-30', 473931000), ('HPE 7.625 09/01/27', 'D. E. Shaw & Co., Inc.', '2026-09-30', 413764086), ('NEE 7.299 06/01/27', 'VOYA INVESTMENT MANAGEMENT LLC', '2026-06-30', 373146157), ('STX 3.5 06/01/28', 'Ovata Capital Management Ltd', '2026-06-30', 357259839), ('NEE 7.299 06/01/27', 'VOYA INVESTMENT MANAGEMENT LLC', '2026-09-30', 351016096), ('NEE 7.234 11/01/27', 'FRANKLIN RESOURCES INC', '2026-06-30', 325124394), ('NEE 7.234 11/01/27', 'FRANKLIN TEMPLETON INC', '2026-09-30', 315273154), ('NEE 7.299 06/01/27', 'FRANKLIN TEMPLETON INC', '2026-09-30', 310254422), ('HPE 7.625 09/01/27', 'VOYA INVESTMENT MANAGEMENT LLC', '2026-06-30', 306475290), ('HPE 7.625 09/01/27', 'BlackRock, Inc.', '2026-09-30', 300248074)]", "standing filings 8919 / 8974, comparable managers 8549, positions 5130262, priced securities 42255, manager-security pa
- `02:40:13` justhodl-smart-money-holdings: 2 s, error None
{"statusCode": 200, "body": "{\"n_funds\": 60, \"n_symbols\": 4083, \"as_of\": \"Q3 2026\", \"no_report\": [\"Norges Bank Investment Mgmt\", \"Oaktree Capital Mgmt\", \"Engine No. 1\", \"Two Sigma Advisers\"], \"elapsed_seconds\": 0.7}"}
- `02:40:15` justhodl-whales: 2 s, error None
{"ok": true, "quarter": "2026Q3", "n_whales_ok": 33, "n_stocks": 5052}
- `02:40:15` managers whose figure differs from the whole table: none
- `02:40:15` BlackRock                        index    $6767.0B  5547 net +46.13B puts 3.83B calls 11.95B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:40:15` Vanguard Capital Management      index    $4762.6B  4071 net +29.29B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:40:15` State Street                     index    $3429.3B  4112 net +33.33B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:40:15` Fidelity (FMR)                   index    $2314.5B  5535 net +7.77B puts 2.06B calls 0.04B top ['NVDA', 'AAPL', 'MSFT', 'GOOGL', 'AMZN']
- `02:40:15` Vanguard Portfolio Management    index    $2213.8B  3125 net +14.50B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AVGO', 'GOOGL']
- `02:40:15` Morgan Stanley                   bank     $1945.0B  7682 net +41.41B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:40:15` Geode                            index    $1925.6B  4374 net +33.40B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL']
- `02:40:15` JPMorgan Chase                   bank     $1725.9B  6950 net +0.01B puts 104.94B calls 185.16B top ['NVDA', 'MSFT', 'AAPL', 'GOOG', 'AMZN']
- `02:40:15` Bank of America                  bank     $1557.1B  5608 net +12.44B puts 0.00B calls 0.00B top ['NVDA', 'AAPL', 'MSFT', 'VUG', 'VTV']
- `02:40:15` Goldman Sachs                    bank     $902.4B  5506 net -49.75B puts 171.38B calls 92.58B top ['NVDA', 'AAPL', 'MSFT', 'SPY', 'GOOGL']
- `02:40:15` Capital World                    active   $824.0B   636 net -7.83B puts 0.00B calls 0.00B top ['AVGO', 'MSFT', 'GOOGL', 'META', 'PM']
- `02:40:15` Capital Research Global          active   $704.1B   421 net -7.06B puts 0.00B calls 0.00B top ['MSFT', 'NVDA', 'AVGO', 'META', 'AMZN']
- `02:40:15` Berkshire Hathaway               value    $304.2B    30 net -1.38B puts 0.00B calls 0.00B top ['AAPL', 'AXP', 'KO', 'GOOGL', 'BAC']
- `02:40:15` NVIDIA                           ai       $48.3B     8 net -6.44B puts 0.00B calls 0.00B top ['SPCX', 'INTC', 'CRWV', 'COHR', 'SNPS']
- `02:40:15` Pershing Square (Ackman)         activist $30.8B    16 net -0.05B puts 0.00B calls 0.00B top ['PS', 'UBER', 'AMZN', 'MSFT', 'META']
- `02:40:15` Situational Awareness            ai       $0.5B     5 net +0.00B puts 0.00B calls 1.04B top ['SHAZ', 'CLSK', 'IREN', 'BTDR', 'FRMI']
- `02:40:15` bought: [['META', 7.89, 58, 35, 22], ['INTC', 7.64, 40, 34, 6], ['ORCL', 5.08, 31, 20, 12], ['MSFT', 3.76, 50, 28, 22], ['DHR', 3.61, 34, 17, 20], ['MA', 2.45, 38, 19, 17], ['JPM', 2.4, 30, 12, 20], ['WDC', 2.36, 25, 19, 8]]
- `02:40:15` sold: [['MU', -10.29, 35, 20, 17], ['LLY', -4.81, 32, 11, 20], ['RCL', -3.73, 18, 12, 8], ['GOOGL', -3.5, 49, 20, 35], ['AAPL', -3.33, 31, 9, 20], ['AMD', -3.11, 34, 11, 25], ['BAC', -3.07, 30, 7, 27], ['ILMN', -2.61, 20, 7, 14]]
- `02:40:15` started: [['MBGL', 0.17, 14, 14, 2], ['PBAM', 0.02, 9, 9, 0], ['META', 7.89, 58, 35, 22], ['MEDP', 0.28, 18, 15, 4], ['AVTR', -0.07, 21, 13, 7], ['QMCO', 0.12, 12, 12, 0], ['SDGR', 0.05, 17, 11, 6], ['UEC', 0.06, 15, 15, 1]]
- `02:40:15` left: [['DBRG', -0.15, 0, 0, 13], ['QCOM', -1.01, 21, 9, 20], ['DPC', -0.01, 17, 10, 12], ['VICR', 0.18, 12, 7, 14], ['GOOGL', -3.5, 49, 20, 35], ['DKS', -0.54, 17, 13, 12], ['DLR', -0.26, 18, 10, 15], ['AVAV', 0.01, 11, 6, 12]]
- `02:40:15` most_held: [['AMZN', -0.7, 59, 25, 32], ['META', 7.89, 58, 35, 22], ['MSFT', 3.76, 50, 28, 22], ['GOOGL', -3.5, 49, 20, 35], ['TSM', 0.07, 48, 29, 19], ['NVDA', -1.02, 47, 26, 22], ['INTC', 7.64, 40, 34, 6], ['V', -1.52, 40, 14, 27]]
- `02:40:15` big_bets: [['META', 7.89, 58, 35, 22], ['AMZN', -0.7, 59, 25, 32], ['MSFT', 3.76, 50, 28, 22], ['NVDA', -1.02, 47, 26, 22], ['TSM', 0.07, 48, 29, 19], ['SPCX', -1.25, 36, 24, 17], ['GOOG', 0.25, 39, 18, 21], ['V', -1.52, 40, 14, 27]]
- `02:40:15` whales: 33 managers, failed []; inflow [['INTC', 4.61], ['CAT', 2.16], ['MU', 1.94], ['CRM', 1.88], ['SHOP', 1.81], ['QQQ', 1.6], ['PG', 1.51], ['PFE', 1.36]]
- `02:40:15` whales before: 33; inflow [['INTC', 4.61], ['CAT', 2.16], ['MU', 1.94], ['CRM', 1.88], ['SHOP', 1.81], ['QQQ', 1.6], ['PG', 1.51], ['PFE', 1.36]]
- `02:40:15` holdings: 60 of 64 managers, 4083 stocks, no report ['Norges Bank Investment Mgmt', 'Oaktree Capital Mgmt', 'Engine No. 1', 'Two Sigma Advisers']
- `02:40:15` NVDA followed: [['BlackRock, Inc.', 443259526429, 'cut'], ['VANGUARD CAPITAL MANAGEMENT LLC', 351842398380, 'unchanged'], ['STATE STREET CORP', 234106708361, 'added'], ['FMR LLC', 213034650490, 'cut'], ['GEODE CAPITAL MANAGEMENT, LLC', 140166073342, 'added'], ['VANGUARD PORTFOLIO MANAGEMENT LLC', 116984343568, 'cut']]
