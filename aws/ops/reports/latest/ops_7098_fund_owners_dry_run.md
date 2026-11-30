# 1. The run (in memory)

**Status:** success  
**Duration:** 70.6s  
**Finished:** 2026-11-30T17:58:13+00:00  

## Data

| failed_checks | funds | net_assets_bn | seconds | tickers |
|---|---|---|---|---|
| 0 | 13900 | 45326 | 67 | 8060 |

## Log
- `17:58:09` reference: 43112 CUSIPs named, 25984 US listings (6 s)
- `17:58:09` archives fetched: 2026q3_nport.zip 462 MB, 2026q2_nport.zip 441 MB (11 s)
- `17:58:09` census: 12613 funds from 2025q2_ncen_0.zip, 2025q3_ncen.zip, 2025q4_ncen.zip, 2026q1_ncen.zip, 2026q2_ncen.zip, 2026q3_ncen.zip
- `17:58:09` quarter 0: 14066 filings, 13900 funds kept
- `17:58:09` quarter 0: 4885209 holding rows of kept funds, 1178421 common-stock positions with a CUSIP, 657822 without, 85 set aside
- `17:58:09` quarter 1: 14416 filings, 13622 funds kept
- `17:58:09` quarter 1: 4841957 holding rows of kept funds, 1164063 common-stock positions with a CUSIP, 655117 without, 70 set aside
- `17:58:09` a CUSIP the reference does not name, joined to its ticker by the name funds write: ALIT (earlier archive, 181 funds), AUD (newest archive, 20 funds), CLBK (earlier archive, 151 funds), CRTO (earlier archive, 32 funds), CYBR (newest archive, 30 funds), DD (earlier archive, 685 funds), DMRC (earlier archive, 93 funds), FFICX (newest archive, 42 funds), GTES (earlier archive, 152 funds), HON (earlier archive, 1011 funds), MQ (earlier archive, 200 funds), MRX (earlier archive, 61 funds), RBKB (earlier archive, 71 funds), SA (earlier archive, 48 funds), SKHY (earlier archive, 66 funds), SVC (earlier archive, 130 funds), TEVA (newest archive, 274 funds), TRI (earlier archive, 207 funds), UPLD (earlier archive, 22 funds), WSE (earlier archive, 24 funds), XOM (earlier archive, 1487 funds), XPRO (earlier archive, 93 funds)
- `17:58:09` a large move: AMD net $16.5bn, split None, same identifier, funds hold 28.57% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 385), (0.9, 137), (1.1, 98), (0.8, 76)] of 1250
- `17:58:09` a large move: NVDA net $15.8bn, split None, same identifier, funds hold 28.15% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 1034), (0.9, 358), (1.1, 228), (0.8, 120)] of 2161
- `17:58:09` a large move: MSFT net $-14.9bn, split None, same identifier, funds hold 27.96% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 912), (0.9, 329), (1.1, 230), (0.8, 148)] of 2363
- `17:58:09` a large move: SNDK net $11.9bn, split None, same identifier, funds hold 3.99% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 254), (0.9, 60), (1.1, 42), (0.8, 36)] of 668
- `17:58:09` a large move: GOOGL net $11.9bn, split None, same identifier, funds hold 13.9% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 873), (0.9, 300), (1.1, 208), (0.8, 119)] of 1997
- `17:58:09` a large move: GOOG net $10.2bn, split None, same identifier, funds hold 10.43% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 663), (0.9, 218), (1.1, 136), (0.8, 84)] of 1379
- `17:58:09` a large move: AVGO net $10.1bn, split None, same identifier, funds hold 33.77% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 844), (0.9, 336), (1.1, 226), (0.8, 148)] of 2052
- `17:58:09` a large move: MU net $-9.8bn, split None, same identifier, funds hold 32.66% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 384), (0.9, 152), (0.8, 118), (1.1, 109)] of 1358
- `17:58:09` a large move: AMAT net $8.6bn, split None, same identifier, funds hold 33.77% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 444), (0.9, 165), (1.1, 98), (0.8, 73)] of 1206
- `17:58:09` a large move: UNH net $8.5bn, split None, same identifier, funds hold 36.25% of its shares; continuing holders' shares now / before, the commonest: [(1.0, 522), (0.9, 168), (1.1, 128), (1.2, 80)] of 1357
- `17:58:09` result: {"ok": true, "version": "1.0.0", "archives": ["2026q3_nport.zip", "2026q2_nport.zip"], "dry_run": true, "rebuilt": true, "period": {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}, "totals": {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 304432696151, "stocks": 8060, "stocks_value": 25219844377809, "bought": 1882178945416, "sold": 1784646047622}, "tickers": 8060, "quality": {"newest": {"rows": 4885209, "stock_lines_without_a_cusip": 657822, "set_aside": 85, "positions": 1178421, "funds": 13900, "filings": 14066}, "before": {"rows": 4841957, "stock_lines_without_a_cusip": 655117, "positions": 1164063, "set_aside": 70, "funds": 13622, "filings": 14416}, "tickers_named": 8060, "splits_read": 12, "common_stock_lines_not_named": {"newest": {"lines": 103964, "value": 3308184720668}, "before": {"lines": 104633, "value": 3169802305459}}, "joined_by_name": ["ALIT", "AUD", "CLBK", "CRTO", "CYBR", "DD", "DMRC", "FFICX", "GTES", "HON", "MQ", "MRX", "RBKB", "SA", "SKHY", "SVC", "TEVA", "TRI", "UPLD", "WSE", "XOM", "XPRO"], "funds_in_the_census": 11786}, "documents": 8063, "documents_changed": 8063, "bytes_changed": 87664173, "seconds": 67.5}
- `17:58:09` ✅ built in 67 s with 924 MB at its peak: 8060 tickers, 8063 documents
- `17:58:09` period: {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}
- `17:58:09` totals: {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 304432696151, "stocks": 8060, "stocks_value": 25219844377809, "bought": 1882178945416, "sold": 1784646047622}
- `17:58:09` quality: {"newest": {"rows": 4885209, "stock_lines_without_a_cusip": 657822, "set_aside": 85, "positions": 1178421, "funds": 13900, "filings": 14066}, "before": {"rows": 4841957, "stock_lines_without_a_cusip": 655117, "positions": 1164063, "set_aside": 70, "funds": 13622, "filings": 14416}, "tickers_named": 8060, "splits_read": 12, "common_stock_lines_not_named": {"newest": {"lines": 103964, "value": 3308184720668}, "before": {"lines": 104633, "value": 3169802305459}}, "joined_by_name": ["ALIT", "AUD", "CLBK", "CRTO", "CYBR", "DD", "DMRC", "FFICX", "GTES", "HON", "MQ", "MRX", "RBKB", "SA", "SKHY", "SVC", "TEVA", "TRI", "UPLD", "WSE", "XOM", "XPRO"], "funds_in_the_census": 11786}
- `17:58:09` ✅ 13900 funds with $45326.2bn of net assets; 13375 report in both archives
- `17:58:09` ✅ at least four funds in five report in both archives (13375 of 13900)
# 2. Dollars in and out

- `17:58:09` three months of each fund's report: sold $3677.8bn, redeemed $3373.3bn, new money $304.4bn; distributions reinvested $185.2bn
- `17:58:09` ✅ new money is shares sold less shares redeemed
- `17:58:09`   Stock             6510 funds, $30885.2bn of assets: sold $2234.7bn, redeemed $2207.7bn, net $27.0bn (0.09%)
- `17:58:09`   Bond              3409 funds, $8573.8bn of assets: sold $749.8bn, redeemed $520.9bn, net $228.9bn (2.74%)
- `17:58:09`   Fund of funds     2255 funds, $3072.4bn of assets: sold $191.8bn, redeemed $203.1bn, net $-11.3bn (-0.37%)
- `17:58:09`   Mixed             1591 funds, $2528.8bn of assets: sold $323.8bn, redeemed $286.3bn, net $37.5bn (1.5%)
- `17:58:09`   Money and cash     135 funds, $265.9bn of assets: sold $177.7bn, redeemed $155.4bn, net $22.3bn (9.16%)
- `17:58:09`   Mutual and other funds          8656 funds, $26592.9bn of assets: sold $1547.4bn, redeemed $1766.9bn, new money $-219.5bn (-0.82%)
- `17:58:09`   ETF                             5175 funds, $10130.7bn of assets: sold $1687.4bn, redeemed $1251.5bn, new money $436.0bn (4.5%)
- `17:58:09`   Fund with an ETF share class      69 funds, $8602.6bn of assets: sold $442.9bn, redeemed $355.0bn, new money $87.9bn (1.03%)
- `17:58:09`   Active funds                    9266 funds, $21718.7bn of assets: sold $1478.9bn, redeemed $1580.7bn, new money $-101.7bn (-0.47%)
- `17:58:09`   Index funds                     2520 funds, $20710.4bn of assets: sold $1770.2bn, redeemed $1441.1bn, new money $329.1bn (1.61%)
- `17:58:09` ✅ the census knows 11786 of 13900 funds: 5175 ETFs, 69 funds with an ETF share class
- `17:58:09`   2025-09*     3 funds: sold $0.0bn, redeemed $0.0bn, net $-0.0bn; by kind {'Bond': -0.0, 'Fund of funds': 0.0, 'Stock': -0.0}
- `17:58:09`   2025-10*     3 funds: sold $0.0bn, redeemed $0.0bn, net $-0.0bn; by kind {'Bond': 0.0, 'Fund of funds': 0.0, 'Stock': -0.0}
- `17:58:09`   2025-11*    18 funds: sold $0.0bn, redeemed $0.1bn, net $-0.1bn; by kind {'Bond': 0.0, 'Fund of funds': -0.0, 'Mixed': 0.0, 'Stock': -0.1}
- `17:58:09`   2025-12*  2688 funds: sold $221.7bn, redeemed $192.8bn, net $28.9bn; by kind {'Bond': 15.3, 'Fund of funds': -4.7, 'Mixed': 4.8, 'Money and cash': 3.4, 'Stock': 10.0}
- `17:58:09`   2026-01*  9480 funds: sold $834.7bn, redeemed $750.5bn, net $84.2bn; by kind {'Bond': 80.6, 'Fund of funds': -9.1, 'Mixed': -13.0, 'Money and cash': 4.7, 'Stock': 21.0}
- `17:58:09`   2026-02  13601 funds: sold $998.4bn, redeemed $833.8bn, net $164.5bn; by kind {'Bond': 87.9, 'Fund of funds': 2.4, 'Mixed': 3.3, 'Money and cash': 15.5, 'Stock': 55.5}
- `17:58:09`   2026-03  13609 funds: sold $1274.8bn, redeemed $1198.3bn, net $76.4bn; by kind {'Bond': 42.6, 'Fund of funds': 0.9, 'Mixed': 7.9, 'Money and cash': 9.6, 'Stock': 15.4}
- `17:58:09`   2026-04  13838 funds: sold $1056.1bn, redeemed $958.5bn, net $97.6bn; by kind {'Bond': 45.5, 'Fund of funds': -5.6, 'Mixed': -8.0, 'Money and cash': 1.5, 'Stock': 64.2}
- `17:58:09`   2026-05  13902 funds: sold $1078.7bn, redeemed $966.0bn, net $112.7bn; by kind {'Bond': 105.3, 'Fund of funds': -0.1, 'Mixed': 10.4, 'Money and cash': 13.5, 'Stock': -16.3}
- `17:58:09`   2026-06* 11219 funds: sold $1268.8bn, redeemed $1220.6bn, net $48.2bn; by kind {'Bond': 51.4, 'Fund of funds': -4.1, 'Mixed': 9.0, 'Money and cash': 5.0, 'Stock': -13.0}
- `17:58:09`   2026-07*  4194 funds: sold $257.1bn, redeemed $243.2bn, net $14.0bn; by kind {'Bond': 16.7, 'Fund of funds': 0.0, 'Mixed': 9.1, 'Money and cash': -5.9, 'Stock': -5.9}
- `17:58:09` ✅ 4 calendar months are covered by nine funds in ten, each with over $100bn sold and redeemed
- `17:58:09` ✅ redemptions and sales are of one size ($3373.3bn against $3862.9bn)
- `17:58:09` largest inflows: [('iShares Core S&P 500 ETF', 60.6, 7.33), ('VANGUARD 500 INDEX FUND', 34.1, 2.08), ('Roundhill Memory ETF', 20.0, 335.48), ('State Street(R) SPDR(R) Portfolio ', 17.9, 13.18), ('iShares 0-3 Month Treasury Bond ET', 16.8, 22.39), ('VANGUARD TOTAL BOND MARKET II INDE', 14.4, 3.89), ('Invesco QQQ Trust, Series 1', 10.8, 2.26), ('Invesco NASDAQ 100 ETF', 9.8, 11.27), ('iShares iBoxx $ Investment Grade C', 9.8, 49.34), ('VANGUARD TOTAL BOND MARKET INDEX F', 9.3, 2.39)]
- `17:58:09` largest outflows: [('VANGUARD INSTITUTIONAL INDEX FUND', -12.6, -3.46), ('Washington Mutual Investors Fund', -7.1, -3.16), ('Investment Co of America', -6.9, -3.61), ('Fidelity SAI U.S. Momentum Index F', -6.4, -72.15), ('iShares MSCI USA Quality Factor ET', -6.4, -12.03), ('Growth Fund of America', -6.1, -1.65), ('Fidelity International Discovery F', -6.0, -46.64), ('ProShares UltraPro QQQ', -5.4, -11.92), ('Fidelity Diversified International', -5.4, -35.78), ('American Balanced Fund', -5.3, -1.81)]
- `17:58:09` registrants in: [('iShares Trust', 129.4), ('VANGUARD INDEX FUNDS', 35.1), ('SPDR SERIES TRUST', 26.9), ('VANGUARD BOND INDEX FUNDS', 25.5), ('Roundhill ETF Trust', 20.3), ('SCHWAB STRATEGIC TRUST', 17.1), ('Fidelity Rutland Square Trust ', 16.8), ('Invesco Exchange-Traded Fund T', 16.5), ('J.P. Morgan Exchange-Traded Fu', 15.1), ('Dimensional ETF Trust', 14.8)]
- `17:58:09` registrants out: [('Fidelity Investment Trust', -14.5), ('Principal Funds, Inc', -11.7), ('VANGUARD INSTITUTIONAL INDEX F', -10.1), ('American Funds Target Date Ret', -8.9), ('JPMorgan Trust II', -8.5), ('JPMorgan Trust I', -8.0), ('VANGUARD CHESTER FUNDS', -7.5), ('Washington Mutual Investors Fu', -7.1), ('Investment Co of America', -6.9), ('Growth Fund of America', -6.1)]
# 3. What funds hold, by asset class

- `17:58:09`   US stocks                    $24298.2bn; the same funds a quarter before $21541.4bn -> $24277.7bn (12.7%)
- `17:58:09`   Foreign stocks               $7134.5bn; the same funds a quarter before $6709.9bn -> $7117.6bn (6.08%)
- `17:58:09`   Preferred stock              $162.7bn; the same funds a quarter before $159.4bn -> $161.9bn (1.54%)
- `17:58:09`   Treasuries                   $2333.9bn; the same funds a quarter before $2279.0bn -> $2326.8bn (2.1%)
- `17:58:09`   Agency and GSE               $1316.8bn; the same funds a quarter before $1308.1bn -> $1315.2bn (0.54%)
- `17:58:09`   Municipal bonds              $1212.4bn; the same funds a quarter before $1172.1bn -> $1205.9bn (2.88%)
- `17:58:09`   Corporate bonds              $2816.6bn; the same funds a quarter before $2732.0bn -> $2807.3bn (2.76%)
- `17:58:09`   Foreign government bonds     $564.7bn; the same funds a quarter before $533.2bn -> $562.4bn (5.48%)
- `17:58:09`   Mortgage and asset-backed    $890.5bn; the same funds a quarter before $843.0bn -> $879.2bn (4.3%)
- `17:58:09`   Loans                        $262.0bn; the same funds a quarter before $250.0bn -> $252.5bn (1.01%)
- `17:58:09`   Other funds                  $4247.8bn; the same funds a quarter before $4026.6bn -> $4235.2bn (5.18%)
- `17:58:09`   Cash, repo and money funds   $530.8bn; the same funds a quarter before $501.1bn -> $539.0bn (7.55%)
- `17:58:09`   Derivatives                  $176.4bn; the same funds a quarter before $141.2bn -> $173.8bn (23.07%)
- `17:58:09`   Commodities and real estate  $18.3bn; the same funds a quarter before $19.1bn -> $18.0bn (-5.86%)
- `17:58:09`   Other                        $46.7bn; the same funds a quarter before $47.6bn -> $46.4bn (-2.51%)
- `17:58:09` ✅ US stocks $24298.2bn, Treasuries $2333.9bn, corporate bonds $2816.6bn, municipal bonds $1212.4bn
# 4. A stock's fund holders

- `17:58:09` AAPL Apple Inc.: 2108 funds (1925 before) hold $1051.5bn, 24.37% of its shares; new 193, closed 23, added 682, cut 981; bought $55.4bn, sold $58.3bn, net $-2.9bn; split None; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 134.9, 5.8716, 'unchanged'), ('VANGUARD 500 INDEX FUND', 110.1, 6.59, 'added'), ('Fidelity 500 Index Fund', 58.6, 7.0454, 'cut'), ('iShares Core S&P 500 ETF', 58.5, 6.5823, 'added'), ('VANGUARD GROWTH INDEX FUND', 44.3, 11.6694, 'cut'), ('Invesco QQQ Trust, Series 1', 32.7, 6.6676, 'added')]
- `17:58:09`     buyers: [('iShares Russell 1000 Value E', 4282), ('iShares Core S&P 500 ETF', 3924), ('Putnam Large Cap Value Fund', 3566), ('State Street(R) Technology S', 2914)]; sellers: [('iShares Russell 1000 Growth ', -6337), ('JPMorgan Large Cap Growth Fu', -4111), ('T. Rowe Price Blue Chip Grow', -3559), ('T. Rowe Price Growth Stock F', -2772)]
- `17:58:09` NVDA NVIDIA Corporation: 2345 funds (2221 before) hold $1375.1bn, 28.15% of its shares; new 133, closed 28, added 835, cut 1085; bought $45.0bn, sold $29.3bn, net $15.8bn; split None; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 146.0, 6.3554, 'cut'), ('VANGUARD 500 INDEX FUND', 125.6, 7.5142, 'added'), ('iShares Core S&P 500 ETF', 66.7, 7.5059, 'added'), ('Fidelity 500 Index Fund', 65.7, 7.8901, 'added'), ('VANGUARD GROWTH INDEX FUND', 47.9, 12.6294, 'cut'), ('Invesco QQQ Trust, Series 1', 37.2, 7.5968, 'added')]
- `17:58:09`     buyers: [('VanEck Semiconductor ETF', 4367), ('iShares Core S&P 500 ETF', 4183), ('State Street(R) Technology S', 3224), ('VANGUARD INFORMATION TECHNOL', 2300)]; sellers: [('Growth Fund of America', -1684), ('American Balanced Fund', -1564), ('Washington Mutual Investors ', -1324), ('VANGUARD WELLINGTON FUND', -1253)]
- `17:58:09` XOM Exxonmobil Holdings Corporat: 1468 funds (1481 before) hold $165.5bn, 28.44% of its shares; new 50, closed 67, added 513, cut 710; bought $8.0bn, sold $7.9bn, net $0.1bn; split None; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 18.0, 0.7829, 'cut'), ('VANGUARD 500 INDEX FUND', 14.7, 0.8786, 'added'), ('State Street(R) Energy Select Sect', 8.1, 22.6716, 'cut'), ('iShares Core S&P 500 ETF', 7.8, 0.8777, 'added'), ('Fidelity 500 Index Fund', 7.8, 0.9335, 'cut'), ('VANGUARD VALUE INDEX FUND', 5.4, 2.1194, 'added')]
- `17:58:09`     buyers: [('iShares MSCI USA Quality Fac', 1016), ('Fidelity SAI U.S. Low Volati', 593), ('Invesco S&P 500 Momentum ETF', 553), ('Capital Group Dividend Value', 473)]; sellers: [('First Trust Morningstar Divi', -812), ('Columbia Dividend Income Fun', -358), ('VANGUARD WELLINGTON FUND', -353), ('BNY Mellon Dynamic Value Fun', -343)]
- `17:58:09` KLAC KLA Corporation: 1289 funds (1221 before) hold $141.3bn, 34.39% of its shares; new 110, closed 52, added 430, cut 629; bought $9.5bn, sold $8.4bn, net $1.1bn; split 10; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 12.5, 0.5445, 'cut'), ('VANGUARD 500 INDEX FUND', 10.2, 0.6111, 'added'), ('Invesco QQQ Trust, Series 1', 8.4, 1.707, 'added'), ('iShares Core S&P 500 ETF', 5.4, 0.6104, 'added'), ('VanEck Semiconductor ETF', 4.3, 5.574, 'added'), ('VANGUARD GROWTH INDEX FUND', 4.2, 1.1028, 'cut')]
- `17:58:09`     buyers: [('iShares Semiconductor ETF', 1003), ('New Perspective Fund', 580), ('American Balanced Fund', 509), ('Select Technology Portfolio', 496)]; sellers: [('VANGUARD PRIMECAP FUND', -824), ('VANGUARD DIVIDEND GROWTH FUN', -701), ('iShares MSCI USA Quality Fac', -529), ('ACAP Strategic Fund', -311)]
- `17:58:09` BKNG Booking Holdings Inc.: 1189 funds (1233 before) hold $49.8bn, 37.54% of its shares; new 71, closed 120, added 386, cut 580; bought $4.1bn, sold $4.1bn, net $-0.0bn; split 25; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 4.4, 0.1908, 'cut'), ('VANGUARD 500 INDEX FUND', 3.6, 0.214, 'cut'), ('Invesco QQQ Trust, Series 1', 2.9, 0.5982, 'cut'), ('Dodge & Cox Stock Fund', 2.1, 1.8155, 'added'), ('iShares Core S&P 500 ETF', 1.9, 0.2139, 'added'), ('Fidelity 500 Index Fund', 1.7, 0.2075, 'added')]
- `17:58:09`     buyers: [('First Eagle Global Fund', 670), ('Investment Co of America', 508), ('College Retirement Equities ', 191), ('Growth Fund of America', 173)]; sellers: [('Janus Henderson Forty Fund', -340), ('JPMorgan Large Cap Growth Fu', -267), ('T. Rowe Price Value Fund, In', -186), ('Invesco American Franchise F', -135)]
- `17:58:09` HON Honeywell International Inc.: 998 funds (1007 before) hold $28.0bn, 38.02% of its shares; new 58, closed 73, added 352, cut 439; bought $1.8bn, sold $2.3bn, net $-0.5bn; split 0.5; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 2.3, 0.098, 'cut'), ('Fidelity 500 Index Fund', 1.9, 0.2322, 'added'), ('VANGUARD 500 INDEX FUND', 1.8, 0.11, 'added'), ('Invesco QQQ Trust, Series 1', 1.5, 0.3072, 'added'), ('N/A', 1.2, 2.7509, 'cut'), ('MFS Value Fund', 1.1, 2.082, 'added')]
- `17:58:09`     buyers: [('MFS Value Fund', 297), ('MFS Growth Fund', 179), ('VANGUARD WELLINGTON FUND', 133), ('Capital Income Builder', 111)]; sellers: [('Invesco Aerospace & Defense ', -353), ('VANGUARD EQUITY INCOME FUND', -226), ('BlackRock Equity Dividend Fu', -135), ('ClearBridge Appreciation Fun', -117)]
- `17:58:09` HONA Honeywell Aerospace Inc: 772 funds (0 before) hold $17.7bn, 25.79% of its shares; new 757, closed 0, added 0, cut 6; bought $0.0bn, sold $0.0bn, net $-0.0bn; split None; new listing
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 2.2, 0.0968, 'new listing'), ('VANGUARD 500 INDEX FUND', 1.8, 0.1086, 'new listing'), ('Invesco QQQ Trust, Series 1', 1.5, 0.3034, 'new listing'), ('iShares Core S&P 500 ETF', 1.0, 0.1087, 'new listing'), ('VANGUARD VALUE INDEX FUND', 0.7, 0.2621, 'new listing'), ('Putnam Large Cap Value Fund', 0.4, 0.809, 'new listing')]
- `17:58:09`     buyers: []; sellers: [('JPMorgan U.S. Large Cap Core', -5), ('First Trust Long/Short Equit', -5), ('JPMorgan Research Market Neu', -2), ('Spectrum Fund', -1)]
- `17:58:09` DD DuPont de Nemours, Inc.: 671 funds (679 before) hold $5.8bn, 40.82% of its shares; new 35, closed 46, added 209, cut 317; bought $0.3bn, sold $0.5bn, net $-0.2bn; split 0.3333; None
- `17:58:09`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 0.6, 0.0256, 'added'), ('VANGUARD 500 INDEX FUND', 0.5, 0.0287, 'added'), ('VANGUARD SMALL-CAP INDEX FUND', 0.4, 0.2252, 'cut'), ('VANGUARD SMALL-CAP VALUE INDEX FUN', 0.3, 0.3971, 'cut'), ('iShares Core S&P 500 ETF', 0.3, 0.0287, 'added'), ('Fidelity 500 Index Fund', 0.3, 0.0305, 'cut')]
- `17:58:09`     buyers: [('Invesco S&P 500 Quality ETF', 48), ('State Street(R) Materials Se', 41), ('Victory Sycamore Established', 24), ('Invesco S&P 500 Equal Weight', 17)]; sellers: [('College Retirement Equities ', -48), ('Nuveen Dividend Value Fund', -43), ('Nuveen Large Cap Value Fund', -40), ('Invesco Main Street Fund', -33)]
- `17:58:09` VDE Vanguard Energy ETF: 17 funds (19 before) hold $0.1bn, 0.77% of its shares; new 0, closed 2, added 2, cut 14; bought $0.0bn, sold $0.0bn, net $-0.0bn; split None; None
- `17:58:09`     largest: [('2030 Lifetime Blend Portfolio', 0.0, 1.0356, 'cut'), ('Lifestyle Blend Growth Portfolio', 0.0, 0.7358, 'cut'), ('2025 Lifetime Blend Portfolio', 0.0, 1.2546, 'cut'), ('2035 Lifetime Blend Portfolio', 0.0, 0.7926, 'cut'), ('Lifestyle Blend Balanced Portfolio', 0.0, 0.5414, 'cut'), ('Lifestyle Blend Aggressive Portfol', 0.0, 0.8996, 'cut')]
- `17:58:09`     buyers: [('SOUND MIND INVESTING DYNAMIC', 1), ('SMI MULTI-STRATEGY FUND', 0)]; sellers: [('2030 Lifetime Blend Portfoli', -3), ('Lifestyle Blend Growth Portf', -3), ('Lifestyle Blend Balanced Por', -3), ('2025 Lifetime Blend Portfoli', -3)]
- `17:58:09` SPY State Street SPDR S&P 500 ET: 102 funds (103 before) hold $4.4bn, 0.55% of its shares; new 10, closed 15, added 39, cut 44; bought $0.7bn, sold $1.0bn, net $-0.3bn; split None; None
- `17:58:09`     largest: [('Swan Hedged Equity US Large Cap ET', 0.6, 92.2914, 'added'), ('Easterly Hedged Equity Fund', 0.6, 88.6487, 'added'), ('Catalyst/Millburn Hedge Strategy F', 0.4, 3.7755, 'added'), ('State Street Moderate ETF Portfoli', 0.3, 20.8864, 'added'), ('Calamos Market Neutral Income Fund', 0.3, 1.5795, 'added'), ('HCM Sector Plus Fund', 0.2, 9.8183, 'unchanged')]
- `17:58:09`     buyers: [('Neuberger Quality Equity Fun', 68), ('Vest US Large Cap 10% Buffer', 56), ('Nuveen S&P 500 Dynamic Overw', 56), ('Guggenheim Macro Opportuniti', 56)]; sellers: [('TappAlpha S&P 500 Growth & D', -239), ('VANGUARD WINDSOR II FUND', -198), ('Touchstone Strategic Trust-T', -75), ('Bramshill Income Performance', -75)]
- `17:58:09` ✅ Apple: 2108 funds hold $1051.5bn, 24.37% of its shares
- `17:58:09` ✅ Exxon Mobil: 1468 funds, 50 of them new (an identifier that changed is not read as every fund buying)
- `17:58:09` stocks whose funds hold over 60% of the shares: 43 ['KDP', 'CNP', 'ELAN', 'ESE', 'NPO', 'MTN', 'VSEC', 'LGND', 'CWST', 'ESAB', 'DIOD', 'SLM', 'VCYT', 'WING', 'ATMU', 'WHD', 'VECO', 'OSIS', 'AAP', 'JOE']
- `17:58:09` splits read from the holders: 12 [('KLAC', 10), ('CRWD', 4), ('BKNG', 25), ('HON', 0.5), ('CVNA', 5), ('MLI', 2), ('DD', 0.3333), ('SNEX', 1.5), ('POWL', 3), ('VUG', 6), ('SBS', 5), ('UPLD', 0.1)]
# 5. Boards

- `17:58:09` new listings (holders received them; not counted as buying): [('SPCX', 581, 27.8), ('HONA', 772, 17.7), ('CCL', 236, 6.3), ('FDXF', 552, 5.4), ('CBRS', 313, 4.4), ('FRVO', 225, 1.2), ('QNT', 94, 0.8), ('BXDC', 111, 0.7), ('AADX', 71, 0.4), ('COAG', 59, 0.3), ('LCLN', 84, 0.3), ('MFP', 91, 0.3), ('KARD', 49, 0.3), ('HAWK', 96, 0.3)]
- `17:58:09` gone (holders were paid out; not counted as selling): [('COG', 661, 11.1), ('HOLX', 386, 3.7), ('AL', 207, 1.9), ('SEE', 202, 1.7), ('TPH', 291, 1.6), ('TERN', 227, 1.2), ('APLS', 227, 1.2), ('CSGS', 246, 1.0), ('FOLD', 151, 1.0), ('EXAS', 62, 1.0), ('CFLT', 48, 0.7), ('VRE', 237, 0.6), ('SLNO', 199, 0.6), ('CWEN-A', 216, 0.5)]
- `17:58:09` every holder's shares moved together, no split (a merger paid in shares; not counted as buying or selling) [ticker, shares now for one before, funds, held $bn, net beyond it $bn]: [('DVN', 1.68, 933, 19.0, 4.77), ('ALGT', 1.53, 308, 1.4, 0.14), ('IWF', 3.79, 29, 1.3, 0.02), ('SMR', 1.63, 180, 0.9, 0.17), ('CDNL', 1.42, 188, 0.9, 0.35), ('MBC', 1.59, 254, 0.8, 0.01), ('NTSK', 1.53, 88, 0.5, 0.24), ('RDW', 1.52, 152, 0.5, 0.06), ('PDBC', 0.68, 28, 0.3, 0.05), ('COUR', 1.54, 195, 0.3, 0.04), ('SNDA', 4.39, 117, 0.3, 0.1), ('FSUN', 1.58, 166, 0.2, 0.05), ('VIA', 2.83, 120, 0.2, 0.02), ('BBUC', 3.09, 109, 0.2, 0.03), ('IMMX', 1.49, 81, 0.1, 0.06), ('VGT', 6.36, 24, 0.1, 0.02), ('OVID', 1.47, 86, 0.1, 0.04), ('BKKT', 1.88, 113, 0.0, 0.01), ('BETR', 1.47, 85, 0.0, -0.0), ('FBYD', 1.7, 70, 0.0, 0.0), ('TLSI', 1.82, 73, 0.0, -0.0), ('KRRO', 1.47, 92, 0.0, 0.0)]
- `17:58:09` ✅ stocks whose share count changed for every holder are few (22)
- `17:58:09` ✅ no stock is bought for more than $60bn net in a quarter (the most: AMD, $16.5bn)
- `17:58:09` bought     [('AMD', 16.54, 1583, 28.57), ('NVDA', 15.76, 2345, 28.15), ('SNDK', 11.89, 1049, 3.99), ('GOOGL', 11.87, 2100, 13.9), ('GOOG', 10.2, 1465, 10.43), ('AVGO', 10.09, 2174, 33.77), ('AMAT', 8.6, 1429, 33.77), ('UNH', 8.49, 1532, 36.25), ('INTC', 7.35, 1227, 26.35), ('ALAB', 5.22, 576, 36.87)]
- `17:58:09` ✅ the bought board has 100 stocks
- `17:58:09` sold       [('MSFT', -14.89, 2533, 27.96), ('MU', -9.85, 1719, 32.66), ('META', -6.49, 2145, 27.2), ('CRM', -5.75, 1179, 30.38), ('NFLX', -5.51, 1454, 33.65), ('LLY', -4.35, 1729, 28.69), ('INTU', -3.92, 1096, 30.61), ('HLT', -3.83, 954, 38.96), ('VLO', -3.78, 973, 34.79), ('C', -3.73, 1223, 28.69)]
- `17:58:09` ✅ the sold board has 100 stocks
- `17:58:09` held       [('NVDA', 15.76, 2345, 28.15), ('AAPL', -2.92, 2108, 24.37), ('MSFT', -14.89, 2533, 27.96), ('AMZN', 1.49, 2229, 24.35), ('AVGO', 10.09, 2174, 33.77), ('GOOGL', 11.87, 2100, 13.9), ('GOOG', 10.2, 1465, 10.43), ('META', -6.49, 2145, 27.2), ('MU', -9.85, 1719, 32.66), ('LLY', -4.35, 1729, 28.69)]
- `17:58:09` ✅ the held board has 100 stocks
- `17:58:09` most_funds [('MSFT', -14.89, 2533, 27.96), ('NVDA', 15.76, 2345, 28.15), ('AMZN', 1.49, 2229, 24.35), ('AVGO', 10.09, 2174, 33.77), ('META', -6.49, 2145, 27.2), ('AAPL', -2.92, 2108, 24.37), ('GOOGL', 11.87, 2100, 13.9), ('LLY', -4.35, 1729, 28.69), ('MU', -9.85, 1719, 32.66), ('V', -0.15, 1675, 27.23)]
- `17:58:09` ✅ the most_funds board has 100 stocks
- `17:58:09` new        [('MRVL', 3.87, 1006, 34.96), ('SNDK', 11.89, 1049, 3.99), ('MU', -9.85, 1719, 32.66), ('AMD', 16.54, 1583, 28.57), ('LITE', 3.62, 986, 37.11), ('INTC', 7.35, 1227, 26.35), ('COHR', 0.99, 982, 37.64), ('VEEV', 1.02, 787, 32.64), ('WDC', 2.24, 1198, 39.81), ('CASY', -0.78, 827, 40.68)]
- `17:58:09` ✅ the new board has 100 stocks
- `17:58:09` closed     [('INTU', -3.92, 1096, 30.61), ('MASI', -2.19, 69, 6.11), ('BLD', -2.61, 285, 39.43), ('EPAM', -0.43, 368, 51.39), ('POOL', 0.33, 449, 46.1), ('TMHC', -0.78, 266, 38.44), ('BSX', -0.67, 951, 32.88), ('THR', -0.69, 40, 3.79), ('CAG', 0.03, 392, 38.37), ('NUVL', -1.27, 188, 22.29)]
- `17:58:09` ✅ the closed board has 100 stocks
- `17:58:09` share      [('GPMT', 0.0, 28, 98.78), ('GRYP', 0.01, 15, 92.85), ('MTN', 0.14, 363, 78.57), ('DBD', 0.29, 281, 70.02), ('PATK', 0.02, 338, 68.63), ('OSIS', -0.01, 337, 68.15), ('VC', 0.01, 408, 67.35), ('AKR', 0.18, 268, 66.91), ('ASO', -0.04, 343, 65.9), ('MTX', 0.08, 324, 65.22)]
- `17:58:09` ✅ the share board has 100 stocks
# 6. No identifier; sizes

- `17:58:12` ✅ no CUSIP of the reference (43112 known) stands in any of 8063 documents (0 found); no series number
- `17:58:13` documents 8063, 87.7 MB in all; headline 346 KB; stocks table 1354 KB; funds table 2755 KB; a stock's own: median 4.2 KB, largest 24.7 KB
- `17:58:13` ✅ 67 s on the runner; headline 346 KB; funds table 2.8 MB
