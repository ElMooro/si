# 1. The run (in memory)

**Status:** success  
**Duration:** 9.0s  
**Finished:** 2026-11-30T17:18:34+00:00  

## Data

| failed_checks | insider_trades | seconds | stake_filings | stocks |
|---|---|---|---|---|
| 0 | 3745 | 9 | 5527 | 3220 |

## Log
- `17:18:34` stake filings read: 14179 over months ['2026-07', '2026-08', '2026-09', '2026-10', '2026-11']; insider trades on file: 3745 (written 2026-11-29T21:10:22+00:00); companies named by SEC number: 9435
- `17:18:34` result: {"ok": true, "dry_run": true, "as_of": {"stakes": "2026-11-27", "insiders": "2026-11-27"}, "counts": {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "insider_buys": 725, "insider_sells": 3020, "insider_bought": 819281999, "insider_sold": 11153445174}, "stocks": 3220, "documents": 4400, "documents_changed": 4400, "seconds": 8.7}
- `17:18:34` ✅ built in 9 s: 4400 documents, 3220 stocks
- `17:18:34` as of {'stakes': '2026-11-27', 'insiders': '2026-11-27'}; window {'since': '2026-10-16', 'days': 45, 'stake_history_days': 200}
- `17:18:34` counts: {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "insider_buys": 725, "insider_sells": 3020, "insider_bought": 819281999, "insider_sold": 11153445174}
- `17:18:34` ✅ 5527 stake filings and 3745 insider trades in the last 45 days
- `17:18:34` ✅ 4941 of 5527 stake filings are on a company with a US ticker
- `17:18:34` ✅ amendments held against the filing before: raised 565, cut 447, unchanged 170, below 5% 1591, the one before not on file 1104
# 2. The boards

- `17:18:34`   new 13D 2026-11-27: Ezra Beyman took 17.9% of Reliance Global Group, Inc. (None) worth $0.0m; On October 15, 2026, GNK Holdings LLC ("GNK") and Gabrielle Philipson delivered to the Issuer a demand that the Issuer call a spec
- `17:18:34`   new 13D 2026-11-25: Greenland Energy Co took 9.66% of Vision Marine Technologies Inc. (VMAR) worth $0.3m; The Reporting Person purchased the Common Shares based on the Reporting Person's belief that the Common Shares, when purchased, we
- `17:18:34`   new 13D 2026-11-25: Luo Feng took 6.6% of Vesicor Therapeutics Holdings, Inc (VESI) worth $0.5m; The Reporting Person acquired the securities reported herein as consideration in the Merger in exchange for the Reporting Person's
- `17:18:34`   new 13D 2026-11-25: Warren Hosseinion took 6.7% of Vesicor Therapeutics Holdings, Inc (VESI) worth $0.5m; The Reporting Person acquired the securities reported herein as consideration in the Merger in exchange for the Reporting Person's
- `17:18:34`   new 13D 2026-11-25: Elisa Luqman took 5.6% of Vesicor Therapeutics Holdings, Inc (VESI) worth $0.4m; The Reporting Person acquired the securities reported herein as consideration in the Merger in exchange for the Reporting Person's
- `17:18:34`   new 13D 2026-11-25: Rafael Furst took 6.0% of Crypto Co (None) worth $0.0m; The Reporting Persons acquired the Common Stock for investment purposes. Mr. Furst is an officer of the Issuer and, in that capaci
- `17:18:34`   new 13D 2026-11-25: David Rees-Jones took 5.3% of Suncrete, Inc. Class A Common Stoc (RMIX) worth $18.9m; The information set forth in Item 3 and Item 6 of this Schedule 13D is incorporated by reference in its entirety into this Item 4.
- `17:18:34`   new 13D 2026-11-25: Platin S.a r.l. took 22.3% of Oatly Group AB (OTLY) worth $2072.7m; Platin effected the Open Market Purchases and the Swap based on the Reporting Persons' belief that the Ordinary Shares represent a
- `17:18:34`   new 13D 2026-11-25: OrbiMed Advisors LLC took 27.5% of Clywedog Therapeutics Holdings Inc (CLYD) worth $12.8m; This Statement on Schedule 13D relates to the acquisition of Shares by the Reporting Persons. The Shares acquired by the Reporting
- `17:18:34`   new 13D 2026-11-24: Field Jacob Robert took 9.48% of Zone Frontier Inc. (ZONE) worth $2.9m; The Reporting Person acquired the Common Stock for investment purposes. Depending on the factors discussed herein, the Reporting P
- `17:18:34` raised: [('BROOKFIELD CORPORATION', 'BIPC', 9.6, 100.0, 90.4), ('BROOKFIELD CORPORATION', 'BROOKFIELD INFRAST', 31.5, 100.0, 68.5), ('BlackRock Portfolio Mana', 'iShares Internatio', 3.6, 71.3, 67.7), ('BlackRock Portfolio Mana', 'iShares Enhanced L', 25.1, 88.2, 63.1), ('BlackRock Portfolio Mana', 'iShares iBonds 203', 4.8, 57.1, 52.3), ('BlackRock Portfolio Mana', 'ISHARES MSCI THAIL', 0.3, 48.0, 47.7), ('Inversiones ASPI S.A.', 'CPAC', 50.01, 93.65, 43.64), ('BlackRock Portfolio Mana', 'iShares Breakthrou', 1.6, 43.8, 42.2)]
- `17:18:34` cut: [('BlackRock Portfolio Mana', 'iShares Nasdaq Pre', 90.9, 25.1, -65.8), ('BlackRock Portfolio Mana', 'iShares Large Cap ', 66.7, 19.6, -47.1), ('Franklin Templeton, Inc.', 'CPREX', 66.6, 23.6, -43.0), ('WTFJ Investments, LLC', 'Bravo Multinationa', 59.4, 16.7, -42.7), ('BlackRock Portfolio Mana', 'iShares Large Cap ', 57.1, 15.6, -41.5), ('BlackRock Portfolio Mana', 'iShares MSCI Polan', 66.3, 26.5, -39.8), ('BlackRock Portfolio Mana', 'iShares Core 1-5 Y', 43.5, 8.8, -34.7), ('BlackRock Portfolio Mana', 'ISHARES MSCI GERMA', 48.0, 13.7, -34.3)]
- `17:18:34` largest new stakes: [('BlackRock, Inc.', 'TSM', '13G', 5.1, '$469206.2m'), ('Vanguard Capital Managem', 'XOM', '13G', 7.62, '$50232.7m'), ('BlackRock, Inc.', 'XOM', '13G', 7.2, '$47651.4m'), ('STATE STREET CORPORATION', 'XOM', '13G', 5.1, '$34109.3m'), ('CREDIT AGRICOLE S A', 'VOD', '13G', 6.04, '$19974.1m'), ('SK square Co., Ltd.', 'SKHY', '13G', 20.0, '$17459.0m'), ('FMR LLC', 'TMO', '13G', 6.0, '$15205.4m'), ('Vanguard Capital Managem', 'RY', '13G', 5.12, '$13455.7m')]
- `17:18:34` below 5%: [('STARTEEPO SICAV a.s.', 'XRX', 1.27), ('Feis Equities LLC', 'SSACR', 4.64), ('Royal Bank of Canada', 'Blue Owl Credit In', 0.79), ('Upender V. Rao', 'Direxion Shares ET', 0.0), ('International Finance Co', 'LSAK', 3.82), ('Stephen J. Donaghy', 'UVE', 3.9), ('Alibaba Group Holding Li', 'ZTO', 2.9), ('Brown, Tice', 'EMPD', 2.3)]
- `17:18:34` insiders' largest buys: [('Harrison Street Real A', 'NFRX', '10% Owner', '$45.2m', '2026-11-09'), ('RA CAPITAL MANAGEMENT,', 'BBTX', 'Director, 10% Owner', '$37.4m', '2026-11-03'), ('Seglem Trygve', 'KNOP', 'Director', '$34.9m', '2026-11-20'), ('ARCH Venture Fund XIII', 'LYEL', '10% Owner', '$25.0m', '2026-11-05'), ('ARCH Venture Partners ', 'LYEL', '10% Owner', '$25.0m', '2026-11-05'), ('Harrison Street Real A', 'NFRX', '10% Owner', '$24.5m', '2026-11-10'), ('BAKER BROS. ADVISORS L', 'MDGL', 'Director', '$23.1m', '2026-11-06'), ('BERKSHIRE HATHAWAY INC', 'SIRI', '10% Owner', '$21.5m', '2026-11-03')]
- `17:18:34` insiders' largest sales: [('Lee Tony W', 'PRMB', 'Director, 10% Owner', '$614.9m', '2026-11-20'), ('ORCP III DE TopCo GP, ', 'PRMB', '10% Owner', '$614.9m', '2026-11-20'), ('BX Mozart ML-2 Holdco ', 'MDLN', '10% Owner', '$499.1m', '2026-11-25'), ('BCP 8 Holdings Mozart ', 'MDLN', '10% Owner', '$499.1m', '2026-11-25'), ('Hellman & Friedman Cap', 'MDLN', '10% Owner', '$417.3m', '2026-11-25'), ('TC Group Cayman Invest', 'MDLN', '10% Owner', '$384.6m', '2026-11-25'), ('CP Circle ML Holdco GP', 'MDLN', '10% Owner', '$384.6m', '2026-11-25'), ('Carlyle Group Inc.', 'MDLN', '10% Owner', '$384.6m', '2026-11-25')]
- `17:18:34` clusters: [('MTDR', 6, '$0.4m'), ('ASPE', 4, '$68.0m'), ('AN', 4, '$1.7m'), ('CTSO', 4, '$0.5m'), ('DTI', 4, '$0.4m'), ('FF', 4, '$0.3m'), ('BBTX', 3, '$58.6m'), ('GLXY', 3, '$16.1m'), ('BA', 3, '$2.0m'), ('ATEC', 3, '$0.8m')]
- `17:18:34` insiders buying where a stake was taken or raised: [('ASPE', 4, '$68.0m', 6, 0), ('KNOP', 1, '$34.9m', 0, 1), ('COUR', 1, '$31.5m', 1, 0), ('CRBG', 1, '$28.3m', 0, 1), ('BH', 1, '$20.4m', 1, 0), ('DOLE', 1, '$12.9m', 0, 1), ('FUN', 2, '$9.3m', 2, 0), ('DXYZ', 1, '$9.0m', 1, 1), ('LRN', 1, '$8.1m', 1, 0), ('ETRA', 2, '$7.2m', 2, 0)]
- `17:18:34` sectors, insiders' net: [('Not stated', '$-0.7m'), ('Real Estate', '$-7.5m'), ('Energy', '$-13.3m'), ('Basic Materials', '$-19.7m'), ('Utilities', '$-29.7m'), ('Communication Services', '$-118.7m'), ('Financial Services', '$-304.1m'), ('Consumer Cyclical', '$-521.9m'), ('Industrials', '$-1301.8m'), ('Consumer Defensive', '$-1691.7m'), ('Technology', '$-1907.5m'), ('Healthcare', '$-4417.6m')]
- `17:18:34` ✅ the new_activist board has 100 rows
- `17:18:34` ✅ the new_passive board has 100 rows
- `17:18:34` ✅ the raised board has 100 rows
- `17:18:34` ✅ the cut board has 100 rows
- `17:18:34` ✅ the below_5 board has 100 rows
- `17:18:34` ✅ the insider_buys board has 100 rows
- `17:18:34` ✅ the insider_sells board has 100 rows
- `17:18:34` ✅ no insider purchase above $5bn stands in the feed (0 do)
# 3. Filings a day

- `17:18:34` 29 days; last eight: [('2026-11-17', 3, 25, 12, 40, 52, 208, 27, 118), ('2026-11-18', 4, 21, 10, 2, 40, 257, 53, 1356), ('2026-11-19', 2, 10, 12, 4, 48, 174, 16, 116), ('2026-11-20', 9, 22, 11, 8, 95, 384, 56, 1619), ('2026-11-23', 8, 24, 19, 3, 46, 56, 30, 697), ('2026-11-24', 6, 20, 11, 9, 46, 190, 32, 230), ('2026-11-25', 8, 24, 11, 8, 108, 412, 67, 4263), ('2026-11-27', 1, 7, 4, 1, 34, 178, 14, 290)]
- `17:18:34` ✅ 29 days carry a filing
# 4. A stock's own page

- `17:18:34` stocks in the table: 3220; with a stake filing 2780; with an insider trade 977; with both 537
- `17:18:34` YARW Yarrow Bioscience Inc: 11 stake filings in the window (25 on its page), holders above 5%: [('Bellevue Group AG', '13G', 10.6), ('Perceptive Advisors LLC', '13G/A', 9.99), ('venBio Global Strategic Fu', '13G/A', 9.99), ('ORBIMED ADVISORS LLC', '13D', 9.97), ('RTW Fund Group GP, LLC', '13G/A', 9.9), ('Logos Global Management LP', '13G/A', 9.5)]; insiders bought $0.0m, sold $0.0m
- `17:18:34` SRZN Surrozen, Inc.: 10 stake filings in the window (17 on its page), holders above 5%: [('The Column Group III GP, L', '13D/A', 18.2), ('Boxer Capital Management, ', '13G/A', 11.6), ('AI Biotechnology LLC', '13G/A', 9.9), ('Commodore Capital LP', '13G', 7.5), ('Point72 Asset Management, ', '13G/A', 6.9), ('BALYASNY ASSET MANAGEMENT ', '13G', 5.61)]; insiders bought $0.0m, sold $0.0m
- `17:18:34` ANDG Andersen: 9 stake filings in the window (18 on its page), holders above 5%: [('BROWN ADVISORY INC', '13G/A', 10.72), ('Durable Capital Partners L', '13G/A', 9.2), ('DRIEHAUS CAPITAL MANAGEMEN', '13G/A', 8.07), ('Kayne Anderson Rudnick Inv', '13G/A', 7.8), ('JPMORGAN CHASE & CO.', '13G/A', 6.9), ('Franklin Resources, Inc.', '13G/A', 6.7)]; insiders bought $0.0m, sold $0.0m
- `17:18:34` NFRX 2023 ETF Series Trust: 0 stake filings in the window (0 on its page), holders above 5%: []; insiders bought $80.5m, sold $0.0m
- `17:18:34` ASPE Aspen Neuroscience Inc.: 6 stake filings in the window (6 on its page), holders above 5%: [('ARCH Venture Fund X, L.P.', '13D', 12.9), ('ORBIMED ADVISORS LLC', '13D', 12.3), ('FMR LLC', '13G', 11.2), ('GILEAD SCIENCES, INC.', '13G', 9.9), ('Qatar Investment Authority', '13G', 6.7), ('Frazier Life Sciences X, L', '13G', 5.8)]; insiders bought $68.0m, sold $0.0m
- `17:18:34` stocks whose holders above 5% add to over 100%: 7 [('BIPC', 107.8), ('HMH', 144.3), ('KMRK', 265.26), ('MAIR', 112.41), ('PNI', 105.85), ('PS', 117.9), ('MPA', 106.6)]
# 5. No identifier; sizes

- `17:18:34` ✅ no identifier field in 4400 documents
- `17:18:34` documents 4400, 11.0 MB in all; headline 403 KB; feed 1919 KB; stocks table 298 KB; a stock's own: median 1.6 KB, largest 22.8 KB
- `17:18:34` ✅ 9 s on the runner; headline 403 KB; feed 2.0 MB
