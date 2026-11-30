# 1. The run (in memory)

**Status:** success  
**Duration:** 81.4s  
**Finished:** 2026-11-30T16:46:26+00:00  

## Data

| failed_checks | funds | net_assets_bn | seconds | tickers |
|---|---|---|---|---|
| 0 | 13900 | 45326 | 78 | 8060 |

## Log
- `16:46:23` reference: 43112 CUSIPs named, 25984 US listings (8 s)
- `16:46:23` archives fetched: 2026q3_nport.zip 462 MB, 2026q2_nport.zip 441 MB (12 s)
- `16:46:23` quarter 0: 14066 filings, 13900 funds kept
- `16:46:23` quarter 0: 4885209 holding rows of kept funds, 1178421 common-stock positions with a CUSIP, 657822 without, 85 set aside
- `16:46:23` quarter 1: 14416 filings, 13622 funds kept
- `16:46:23` quarter 1: 4841957 holding rows of kept funds, 1164063 common-stock positions with a CUSIP, 655117 without, 70 set aside
- `16:46:23` a CUSIP the reference does not name, joined to its ticker by the name funds write: ALIT (earlier archive, 181 funds), AUD (newest archive, 20 funds), CLBK (earlier archive, 151 funds), CRTO (earlier archive, 32 funds), CYBR (newest archive, 30 funds), DD (earlier archive, 685 funds), DMRC (earlier archive, 93 funds), FFICX (newest archive, 42 funds), GTES (earlier archive, 152 funds), HON (earlier archive, 1011 funds), MQ (earlier archive, 200 funds), MRX (earlier archive, 61 funds), RBKB (earlier archive, 71 funds), SA (earlier archive, 48 funds), SKHY (earlier archive, 66 funds), SVC (earlier archive, 130 funds), TEVA (newest archive, 274 funds), TRI (earlier archive, 207 funds), UPLD (earlier archive, 22 funds), WSE (earlier archive, 24 funds), XOM (earlier archive, 1487 funds), XPRO (earlier archive, 93 funds)
- `16:46:23` result: {"ok": true, "version": "1.0.0", "archives": ["2026q3_nport.zip", "2026q2_nport.zip"], "dry_run": true, "rebuilt": true, "period": {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}, "totals": {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 489590391803, "stocks": 8060, "stocks_value": 25219844377809, "bought": 2138351854097, "sold": 1821431034636}, "tickers": 8060, "quality": {"newest": {"rows": 4885209, "stock_lines_without_a_cusip": 657822, "set_aside": 85, "positions": 1178421, "funds": 13900, "filings": 14066}, "before": {"rows": 4841957, "stock_lines_without_a_cusip": 655117, "positions": 1164063, "set_aside": 70, "funds": 13622, "filings": 14416}, "tickers_named": 8060, "splits_read": 25, "common_stock_lines_not_named": {"newest": {"lines": 103964, "value": 3308184720668}, "before": {"lines": 104633, "value": 3169802305459}}, "joined_by_name": ["ALIT", "AUD", "CLBK", "CRTO", "CYBR", "DD", "DMRC", "FFICX", "GTES", "HON", "MQ", "MRX", "RBKB", "SA", "SKHY", "SVC", "TEVA", "TRI", "UPLD", "WSE", "XOM", "XPRO"]}, "documents": 8063, "documents_changed": 8063, "bytes_changed": 86900551, "seconds": 78.0}
- `16:46:23` ✅ built in 78 s with 922 MB at its peak: 8060 tickers, 8063 documents
- `16:46:23` period: {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}
- `16:46:23` totals: {"funds": 13900, "funds_in_both": 13375, "net_assets": 45326158048312, "sales": 3677767884580, "reinvest": 185157695652, "redeem": 3373335188429, "flow": 489590391803, "stocks": 8060, "stocks_value": 25219844377809, "bought": 2138351854097, "sold": 1821431034636}
- `16:46:23` quality: {"newest": {"rows": 4885209, "stock_lines_without_a_cusip": 657822, "set_aside": 85, "positions": 1178421, "funds": 13900, "filings": 14066}, "before": {"rows": 4841957, "stock_lines_without_a_cusip": 655117, "positions": 1164063, "set_aside": 70, "funds": 13622, "filings": 14416}, "tickers_named": 8060, "splits_read": 25, "common_stock_lines_not_named": {"newest": {"lines": 103964, "value": 3308184720668}, "before": {"lines": 104633, "value": 3169802305459}}, "joined_by_name": ["ALIT", "AUD", "CLBK", "CRTO", "CYBR", "DD", "DMRC", "FFICX", "GTES", "HON", "MQ", "MRX", "RBKB", "SA", "SKHY", "SVC", "TEVA", "TRI", "UPLD", "WSE", "XOM", "XPRO"]}
- `16:46:23` ✅ 13900 funds with $45326.2bn of net assets; 13375 report in both archives
- `16:46:23` ✅ at least four funds in five report in both archives (13375 of 13900)
# 2. Dollars in and out

- `16:46:23` three months of each fund's report: sold $3677.8bn, reinvested $185.2bn, redeemed $3373.3bn, net $489.6bn
- `16:46:23`   Stock             6510 funds, $30885.2bn of assets: sold $2234.7bn, redeemed $2207.7bn, net $120.0bn (0.39%)
- `16:46:23`   Bond              3409 funds, $8573.8bn of assets: sold $749.8bn, redeemed $520.9bn, net $285.4bn (3.44%)
- `16:46:23`   Fund of funds     2255 funds, $3072.4bn of assets: sold $191.8bn, redeemed $203.1bn, net $6.6bn (0.22%)
- `16:46:23`   Mixed             1591 funds, $2528.8bn of assets: sold $323.8bn, redeemed $286.3bn, net $54.8bn (2.22%)
- `16:46:23`   Money and cash     135 funds, $265.9bn of assets: sold $177.7bn, redeemed $155.4bn, net $22.7bn (9.33%)
- `16:46:23`   Mutual and other funds    8647 funds, $35069.7bn of assets: net $54.7bn (0.16%)
- `16:46:23`   Named as an ETF           5253 funds, $10256.5bn of assets: net $434.9bn (4.43%)
- `16:46:23`   2025-09*     3 funds: sold $0.0bn, redeemed $0.0bn, net $-0.0bn; by kind {'Bond': -0.0, 'Fund of funds': 0.0, 'Stock': -0.0}
- `16:46:23`   2025-10*     3 funds: sold $0.0bn, redeemed $0.0bn, net $-0.0bn; by kind {'Bond': 0.0, 'Fund of funds': 0.0, 'Stock': -0.0}
- `16:46:23`   2025-11*    18 funds: sold $0.0bn, redeemed $0.1bn, net $0.1bn; by kind {'Bond': 0.0, 'Fund of funds': -0.0, 'Mixed': 0.0, 'Stock': 0.1}
- `16:46:23`   2025-12*  2688 funds: sold $221.7bn, redeemed $192.8bn, net $215.9bn; by kind {'Bond': 21.0, 'Fund of funds': 17.7, 'Mixed': 28.7, 'Money and cash': 3.4, 'Stock': 145.0}
- `16:46:23`   2026-01*  9480 funds: sold $834.7bn, redeemed $750.5bn, net $101.2bn; by kind {'Bond': 93.6, 'Fund of funds': -7.4, 'Mixed': -11.3, 'Money and cash': 4.8, 'Stock': 21.5}
- `16:46:23`   2026-02  13601 funds: sold $998.4bn, redeemed $833.8bn, net $190.7bn; by kind {'Bond': 104.2, 'Fund of funds': 3.6, 'Mixed': 4.8, 'Money and cash': 15.6, 'Stock': 62.4}
- `16:46:23`   2026-03  13609 funds: sold $1274.8bn, redeemed $1198.3bn, net $134.3bn; by kind {'Bond': 61.3, 'Fund of funds': 2.0, 'Mixed': 13.0, 'Money and cash': 9.7, 'Stock': 48.2}
- `16:46:23`   2026-04  13838 funds: sold $1056.1bn, redeemed $958.5bn, net $132.2bn; by kind {'Bond': 62.8, 'Fund of funds': -4.9, 'Mixed': -3.6, 'Money and cash': 1.6, 'Stock': 76.3}
- `16:46:23`   2026-05  13902 funds: sold $1078.7bn, redeemed $966.0bn, net $147.3bn; by kind {'Bond': 122.1, 'Fund of funds': 9.3, 'Mixed': 11.5, 'Money and cash': 13.6, 'Stock': -9.3}
- `16:46:23`   2026-06* 11219 funds: sold $1268.8bn, redeemed $1220.6bn, net $152.5bn; by kind {'Bond': 69.8, 'Fund of funds': 3.4, 'Mixed': 19.4, 'Money and cash': 5.1, 'Stock': 54.8}
- `16:46:23`   2026-07*  4194 funds: sold $257.1bn, redeemed $243.2bn, net $21.0bn; by kind {'Bond': 20.4, 'Fund of funds': 0.3, 'Mixed': 9.5, 'Money and cash': -5.9, 'Stock': -3.2}
- `16:46:23` ✅ 4 calendar months are covered by nine funds in ten, each with over $100bn sold and redeemed
- `16:46:23` ✅ redemptions and sales are of one size ($3373.3bn against $3862.9bn)
- `16:46:23` largest inflows: [('iShares Core S&P 500 ETF', 60.6, 7.33), ('VANGUARD 500 INDEX FUND', 35.8, 2.19), ('Roundhill Memory ETF', 20.0, 335.48), ('VANGUARD TOTAL BOND MARKET II INDE', 18.2, 4.97), ('State Street(R) SPDR(R) Portfolio ', 17.9, 13.18), ('iShares 0-3 Month Treasury Bond ET', 16.8, 22.39), ('VANGUARD TOTAL BOND MARKET INDEX F', 11.5, 2.99), ('Invesco QQQ Trust, Series 1', 10.8, 2.26), ('Invesco NASDAQ 100 ETF', 9.8, 11.27), ('iShares iBoxx $ Investment Grade C', 9.8, 49.34)]
- `16:46:23` largest outflows: [('VANGUARD INSTITUTIONAL INDEX FUND', -11.6, -3.2), ('Fidelity SAI U.S. Momentum Index F', -6.4, -72.15), ('iShares MSCI USA Quality Factor ET', -6.4, -12.03), ('Growth Fund of America', -6.1, -1.65), ('Investment Co of America', -6.0, -3.16), ('Fidelity International Discovery F', -6.0, -46.64), ('ProShares UltraPro QQQ', -5.4, -11.92), ('Fidelity Diversified International', -5.4, -35.78), ('iShares MSCI USA Value Factor ETF', -4.9, -35.05), ('AMCAP Fund', -4.8, -4.67)]
- `16:46:23` registrants in: [('iShares Trust', 129.4), ('VANGUARD INDEX FUNDS', 42.6), ('VANGUARD BOND INDEX FUNDS', 32.1), ('SPDR SERIES TRUST', 26.9), ('Fidelity Rutland Square Trust ', 20.9), ('Roundhill ETF Trust', 20.3), ('SCHWAB STRATEGIC TRUST', 17.1), ('Invesco Exchange-Traded Fund T', 16.5), ('J.P. Morgan Exchange-Traded Fu', 15.1), ('Dimensional ETF Trust', 14.8)]
- `16:46:23` registrants out: [('Fidelity Investment Trust', -14.5), ('Principal Funds, Inc', -11.2), ('VANGUARD INSTITUTIONAL INDEX F', -9.0), ('American Funds Target Date Ret', -8.9), ('JPMorgan Trust I', -7.3), ('VANGUARD CHESTER FUNDS', -7.3), ('JPMorgan Trust II', -7.1), ('Growth Fund of America', -6.1), ('Investment Co of America', -6.0), ('College Retirement Equities Fu', -6.0)]
# 3. What funds hold, by asset class

- `16:46:23`   US stocks                    $24298.2bn; the same funds a quarter before $21541.4bn -> $24277.7bn (12.7%)
- `16:46:23`   Foreign stocks               $7134.5bn; the same funds a quarter before $6709.9bn -> $7117.6bn (6.08%)
- `16:46:23`   Preferred stock              $162.7bn; the same funds a quarter before $159.4bn -> $161.9bn (1.54%)
- `16:46:23`   Treasuries                   $2333.9bn; the same funds a quarter before $2279.0bn -> $2326.8bn (2.1%)
- `16:46:23`   Agency and GSE               $1316.8bn; the same funds a quarter before $1308.1bn -> $1315.2bn (0.54%)
- `16:46:23`   Municipal bonds              $1212.4bn; the same funds a quarter before $1172.1bn -> $1205.9bn (2.88%)
- `16:46:23`   Corporate bonds              $2816.6bn; the same funds a quarter before $2732.0bn -> $2807.3bn (2.76%)
- `16:46:23`   Foreign government bonds     $564.7bn; the same funds a quarter before $533.2bn -> $562.4bn (5.48%)
- `16:46:23`   Mortgage and asset-backed    $890.5bn; the same funds a quarter before $843.0bn -> $879.2bn (4.3%)
- `16:46:23`   Loans                        $262.0bn; the same funds a quarter before $250.0bn -> $252.5bn (1.01%)
- `16:46:23`   Other funds                  $4247.8bn; the same funds a quarter before $4026.6bn -> $4235.2bn (5.18%)
- `16:46:23`   Cash, repo and money funds   $530.8bn; the same funds a quarter before $501.1bn -> $539.0bn (7.55%)
- `16:46:23`   Derivatives                  $176.4bn; the same funds a quarter before $141.2bn -> $173.8bn (23.07%)
- `16:46:23`   Commodities and real estate  $18.3bn; the same funds a quarter before $19.1bn -> $18.0bn (-5.86%)
- `16:46:23`   Other                        $46.7bn; the same funds a quarter before $47.6bn -> $46.4bn (-2.51%)
- `16:46:23` ✅ US stocks $24298.2bn, Treasuries $2333.9bn, corporate bonds $2816.6bn, municipal bonds $1212.4bn
# 4. A stock's fund holders

- `16:46:23` AAPL Apple Inc.: 2108 funds (1925 before) hold $1051.5bn, 24.37% of its shares; new 193, closed 23, added 682, cut 981; bought $55.3bn, sold $58.4bn, net $-3.1bn; split None
- `16:46:23`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 134.9, 5.8716, 'unchanged'), ('VANGUARD 500 INDEX FUND', 110.1, 6.59, 'added'), ('Fidelity 500 Index Fund', 58.6, 7.0454, 'cut'), ('iShares Core S&P 500 ETF', 58.5, 6.5823, 'added'), ('VANGUARD GROWTH INDEX FUND', 44.3, 11.6694, 'cut'), ('Invesco QQQ Trust, Series 1', 32.7, 6.6676, 'added')]
- `16:46:23`     buyers: [('iShares Russell 1000 Value E', 4394), ('iShares Core S&P 500 ETF', 3924), ('Putnam Large Cap Value Fund', 3428), ('State Street(R) Technology S', 2914)]; sellers: [('iShares Russell 1000 Growth ', -6337), ('JPMorgan Large Cap Growth Fu', -4111), ('T. Rowe Price Blue Chip Grow', -3559), ('T. Rowe Price Growth Stock F', -2772)]
- `16:46:23` NVDA NVIDIA Corporation: 2345 funds (2221 before) hold $1375.1bn, 28.15% of its shares; new 133, closed 28, added 835, cut 1085; bought $45.1bn, sold $29.3bn, net $15.8bn; split None
- `16:46:23`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 146.0, 6.3554, 'cut'), ('VANGUARD 500 INDEX FUND', 125.6, 7.5142, 'added'), ('iShares Core S&P 500 ETF', 66.7, 7.5059, 'added'), ('Fidelity 500 Index Fund', 65.7, 7.8901, 'added'), ('VANGUARD GROWTH INDEX FUND', 47.9, 12.6294, 'cut'), ('Invesco QQQ Trust, Series 1', 37.2, 7.5968, 'added')]
- `16:46:23`     buyers: [('VanEck Semiconductor ETF', 4367), ('iShares Core S&P 500 ETF', 4183), ('State Street(R) Technology S', 3224), ('VANGUARD INFORMATION TECHNOL', 2300)]; sellers: [('Growth Fund of America', -1684), ('American Balanced Fund', -1564), ('Washington Mutual Investors ', -1324), ('VANGUARD WELLINGTON FUND', -1253)]
- `16:46:23` XOM Exxonmobil Holdings Corporat: 1468 funds (1481 before) hold $165.5bn, 28.44% of its shares; new 50, closed 67, added 513, cut 710; bought $7.8bn, sold $7.7bn, net $0.2bn; split None
- `16:46:23`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 18.0, 0.7829, 'cut'), ('VANGUARD 500 INDEX FUND', 14.7, 0.8786, 'added'), ('State Street(R) Energy Select Sect', 8.1, 22.6716, 'cut'), ('iShares Core S&P 500 ETF', 7.8, 0.8777, 'added'), ('Fidelity 500 Index Fund', 7.8, 0.9335, 'cut'), ('VANGUARD VALUE INDEX FUND', 5.4, 2.1194, 'added')]
- `16:46:23`     buyers: [('iShares MSCI USA Quality Fac', 932), ('Fidelity SAI U.S. Low Volati', 544), ('Invesco S&P 500 Momentum ETF', 543), ('iShares Core S&P 500 ETF', 466)]; sellers: [('First Trust Morningstar Divi', -683), ('Columbia Dividend Income Fun', -358), ('VANGUARD WELLINGTON FUND', -353), ('BNY Mellon Dynamic Value Fun', -321)]
- `16:46:23` MSFT Microsoft Corporation: 2533 funds (2450 before) hold $839.3bn, 27.96% of its shares; new 131, closed 56, added 945, cut 1146; bought $43.6bn, sold $58.7bn, net $-15.1bn; split None
- `16:46:23`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 88.0, 3.8283, 'unchanged'), ('VANGUARD 500 INDEX FUND', 71.8, 4.2966, 'added'), ('Fidelity 500 Index Fund', 42.8, 5.1414, 'added'), ('iShares Core S&P 500 ETF', 38.1, 4.2917, 'added'), ('VANGUARD GROWTH INDEX FUND', 28.9, 7.6145, 'cut'), ('Invesco QQQ Trust, Series 1', 21.3, 4.3473, 'added')]
- `16:46:23`     buyers: [('iShares Russell 1000 Value E', 3354), ('iShares Core S&P 500 ETF', 2699), ('Putnam Large Cap Value Fund', 2164), ('State Street(R) Technology S', 2006)]; sellers: [('iShares Russell 1000 Growth ', -5033), ('JPMorgan Large Cap Growth Fu', -3600), ('T. Rowe Price Blue Chip Grow', -3506), ('T. Rowe Price Growth Stock F', -2156)]
- `16:46:23` ANET Arista Networks, Inc.: 1206 funds (1177 before) hold $55.6bn, 26.03% of its shares; new 100, closed 80, added 459, cut 505; bought $4.6bn, sold $3.9bn, net $0.7bn; split None
- `16:46:23`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 5.8, 0.2512, 'added'), ('VANGUARD 500 INDEX FUND', 4.5, 0.272, 'added'), ('iShares Core S&P 500 ETF', 2.4, 0.2717, 'added'), ('Fidelity 500 Index Fund', 2.1, 0.2532, 'added'), ('VANGUARD GROWTH INDEX FUND', 2.0, 0.5166, 'cut'), ('State Street(R) Technology Select ', 1.2, 0.9773, 'cut')]
- `16:46:23`     buyers: [('New Perspective Fund', 279), ('T. Rowe Price Capital Apprec', 278), ('Growth Fund of America', 199), ('Columbia Seligman Technology', 168)]; sellers: [('Invesco American Franchise F', -216), ('AMCAP Fund', -191), ('T. Rowe Price Communications', -178), ('iShares MSCI USA Quality Fac', -126)]
- `16:46:23` SNDK Sandisk Corporation: 1049 funds (786 before) hold $89.3bn, 3.99% of its shares; new 365, closed 113, added 280, cut 326; bought $25.4bn, sold $18.3bn, net $7.1bn; split None
- `16:46:23`     largest: [('VANGUARD TOTAL STOCK MARKET INDEX ', 10.7, 0.4652, 'added'), ('VANGUARD 500 INDEX FUND', 8.7, 0.5219, 'added'), ('Invesco QQQ Trust, Series 1', 7.1, 1.4584, 'new'), ('iShares Core S&P 500 ETF', 4.6, 0.5215, 'added'), ('Fidelity Growth Company Fund', 3.8, 3.8904, 'cut'), ('VANGUARD GROWTH INDEX FUND', 3.6, 0.9436, 'cut')]
- `16:46:23`     buyers: [('Invesco QQQ Trust, Series 1', 6186), ('JPMorgan Large Cap Growth Fu', 2440), ('Invesco NASDAQ 100 ETF', 1235), ('iShares Russell 1000 Growth ', 1094)]; sellers: [('Fidelity Growth Company Fund', -4402), ('iShares Russell Mid-Cap ETF', -1075), ('Fidelity Growth Company K6 F', -1046), ('Fidelity Mid Cap Index Fund', -1043)]
- `16:46:23` SPY State Street SPDR S&P 500 ET: 102 funds (103 before) hold $4.4bn, 0.55% of its shares; new 10, closed 15, added 39, cut 44; bought $0.7bn, sold $1.0bn, net $-0.3bn; split None
- `16:46:23`     largest: [('Swan Hedged Equity US Large Cap ET', 0.6, 92.2914, 'added'), ('Easterly Hedged Equity Fund', 0.6, 88.6487, 'added'), ('Catalyst/Millburn Hedge Strategy F', 0.4, 3.7755, 'added'), ('State Street Moderate ETF Portfoli', 0.3, 20.8864, 'added'), ('Calamos Market Neutral Income Fund', 0.3, 1.5795, 'added'), ('HCM Sector Plus Fund', 0.2, 9.8183, 'unchanged')]
- `16:46:23`     buyers: [('Neuberger Quality Equity Fun', 68), ('Vest US Large Cap 10% Buffer', 56), ('Nuveen S&P 500 Dynamic Overw', 56), ('Guggenheim Macro Opportuniti', 56)]; sellers: [('TappAlpha S&P 500 Growth & D', -275), ('VANGUARD WINDSOR II FUND', -198), ('Touchstone Strategic Trust-T', -75), ('Bramshill Income Performance', -75)]
- `16:46:23` ✅ Apple: 2108 funds hold $1051.5bn, 24.37% of its shares
- `16:46:23` ✅ Exxon Mobil: 1468 funds, 50 of them new (an identifier that changed is not read as every fund buying)
- `16:46:23` stocks whose funds hold over 60% of the shares: 43 ['KDP', 'CNP', 'ELAN', 'ESE', 'NPO', 'MTN', 'VSEC', 'LGND', 'CWST', 'ESAB', 'DIOD', 'SLM', 'VCYT', 'WING', 'ATMU', 'WHD', 'VECO', 'OSIS', 'AAP', 'JOE']
- `16:46:23` splits read from the holders: 25 [('HON', 0.5), ('CVNA', 5.0), ('DD', 0.3333), ('VUG', 6.0), ('PIEQ', 0.7778), ('JDVI', 984.2662), ('SLS', 1.2), ('FHEQ', 0.8333), ('VO', 4.0), ('MGK', 5.0), ('SWANX', 0.7778), ('SBS', 5.0), ('ASST', 1.3333), ('AVO', 1.4), ('ICVT', 0.8889), ('SPHIX', 0.8), ('FRWD', 4.0), ('LRGG', 1.3333), ('VDE', 0.7778), ('SWMCX', 0.8333), ('GUNR', 1.1667), ('EXUS', 1.3333), ('EAGG', 1.1667), ('MUA', 2.8571), ('XTIA', 1.25)]
# 5. Boards

- `16:46:23` bought     [('KLAC', 124.18, 1289, 34.39), ('BKNG', 42.21, 1189, 37.54), ('SPCX', 27.74, 581, 1.31), ('CRWD', 18.63, 1060, 10.11), ('HONA', 17.71, 772, 25.79), ('NVDA', 15.78, 2345, 28.15), ('AMD', 15.57, 1583, 28.57), ('GOOGL', 11.23, 2100, 13.9), ('AVGO', 9.89, 2174, 33.77), ('GOOG', 9.89, 1465, 10.43)]
- `16:46:23` ✅ the bought board has 100 stocks
- `16:46:23` sold       [('MSFT', -15.1, 2533, 27.96), ('MU', -13.99, 1719, 32.66), ('META', -6.28, 2145, 27.2), ('CSCO', -5.51, 1537, 30.98), ('CRM', -5.46, 1179, 30.38), ('NFLX', -4.69, 1454, 33.65), ('LLY', -4.64, 1729, 28.69), ('VLO', -4.56, 973, 34.79), ('BE', -4.54, 628, 24.11), ('HLT', -3.93, 954, 38.96)]
- `16:46:23` ✅ the sold board has 100 stocks
- `16:46:23` held       [('NVDA', 15.78, 2345, 28.15), ('AAPL', -3.11, 2108, 24.37), ('MSFT', -15.1, 2533, 27.96), ('AMZN', 1.49, 2229, 24.35), ('AVGO', 9.89, 2174, 33.77), ('GOOGL', 11.23, 2100, 13.9), ('GOOG', 9.89, 1465, 10.43), ('META', -6.28, 2145, 27.2), ('MU', -13.99, 1719, 32.66), ('LLY', -4.64, 1729, 28.69)]
- `16:46:23` ✅ the held board has 100 stocks
- `16:46:23` most_funds [('MSFT', -15.1, 2533, 27.96), ('NVDA', 15.78, 2345, 28.15), ('AMZN', 1.49, 2229, 24.35), ('AVGO', 9.89, 2174, 33.77), ('META', -6.28, 2145, 27.2), ('AAPL', -3.11, 2108, 24.37), ('GOOGL', 11.23, 2100, 13.9), ('LLY', -4.64, 1729, 28.69), ('MU', -13.99, 1719, 32.66), ('V', -0.2, 1675, 27.23)]
- `16:46:23` ✅ the most_funds board has 100 stocks
- `16:46:23` new        [('HONA', 17.71, 772, 25.79), ('SPCX', 27.74, 581, 1.31), ('FDXF', 5.42, 552, 24.39), ('MRVL', -1.57, 1006, 34.96), ('SNDK', 7.08, 1049, 3.99), ('MU', -13.99, 1719, 32.66), ('CBRS', 4.35, 313, 8.7), ('AMD', 15.57, 1583, 28.57), ('LITE', 3.2, 986, 37.11), ('INTC', 6.86, 1227, 26.35)]
- `16:46:23` ✅ the new board has 100 stocks
- `16:46:23` closed     [('INTU', -2.3, 1096, 30.61), ('MASI', -2.2, 69, 6.11), ('BLD', -2.5, 285, 39.43), ('EPAM', -0.07, 368, 51.39), ('POOL', 0.3, 449, 46.1), ('TMHC', -0.95, 266, 38.44), ('BSX', 0.06, 951, 32.88), ('THR', -0.77, 40, 3.79), ('CAG', 0.11, 392, 38.37), ('NUVL', -1.5, 188, 22.29)]
- `16:46:23` ✅ the closed board has 100 stocks
- `16:46:23` share      [('GPMT', 0.0, 28, 98.78), ('GRYP', 0.01, 15, 92.85), ('MTN', 0.13, 363, 78.57), ('DBD', 0.28, 281, 70.02), ('PATK', 0.05, 338, 68.63), ('OSIS', 0.02, 337, 68.15), ('VC', 0.01, 408, 67.35), ('AKR', 0.18, 268, 66.91), ('ASO', -0.03, 343, 65.9), ('MTX', 0.08, 324, 65.22)]
- `16:46:23` ✅ the share board has 100 stocks
# 6. No identifier; sizes

- `16:46:25` ✅ no CUSIP of the reference (43112 known) stands in any of 8063 documents (0 found); no series number
- `16:46:26` documents 8063, 86.9 MB in all; headline 256 KB; stocks table 1247 KB; funds table 2331 KB; a stock's own: median 4.4 KB, largest 24.7 KB
- `16:46:26` ✅ 78 s on the runner; headline 256 KB; funds table 2.4 MB
