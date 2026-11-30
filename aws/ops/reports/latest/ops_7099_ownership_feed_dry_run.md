# 1. The run (in memory)

**Status:** success  
**Duration:** 8.3s  
**Finished:** 2026-11-30T17:41:30+00:00  

## Data

| failed_checks | insider_trades | seconds | stake_filings | stocks |
|---|---|---|---|---|
| 0 | 3647 | 8 | 5527 | 3220 |

## Log
- `17:41:30` stake filings read: 14179 over months ['2026-07', '2026-08', '2026-09', '2026-10', '2026-11']; insider trades on file: 3745 (written 2026-11-29T21:10:22+00:00); companies named by SEC number: 9435
- `17:41:30` result: {"ok": true, "dry_run": true, "as_of": {"stakes": "2026-11-27", "insiders": "2026-11-27"}, "counts": {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "on_funds": 428, "by_what_companies": {"raised": 456, "amended": 1042, "cut": 361, "new activist stake": 117, "new passive stake": 1449, "unchanged": 165, "below 5%": 1509}, "insider_buys": 707, "insider_sells": 2940, "insider_bought": 751327031, "insider_sold": 7199394730}, "stocks": 3220, "documents": 4400, "documents_changed": 4400, "seconds": 8.1}
- `17:41:30` ✅ built in 8 s: 4400 documents, 3220 stocks
- `17:41:30` as of {'stakes': '2026-11-27', 'insiders': '2026-11-27'}; window {'since': '2026-10-16', 'days': 45, 'stake_history_days': 200}
- `17:41:30` counts: {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "on_funds": 428, "by_what_companies": {"raised": 456, "amended": 1042, "cut": 361, "new activist stake": 117, "new passive stake": 1449, "unchanged": 165, "below 5%": 1509}, "insider_buys": 707, "insider_sells": 2940, "insider_bought": 751327031, "insider_sold": 7199394730}
- `17:41:30` ✅ 5527 stake filings and 3647 insider trades in the last 45 days
- `17:41:30` ✅ 4941 of 5527 stake filings are on a company with a US ticker
- `17:41:30` ✅ amendments held against the filing before: raised 565, cut 447, unchanged 170, below 5% 1591, the one before not on file 1104
# 2. The boards

- `17:41:30`   new 13D 2026-11-27: Ezra Beyman took 17.9% of Reliance Global Group, Inc. (None) worth $0.0m; On October 15, 2026, GNK Holdings LLC ("GNK") and Gabrielle Philipson delivered to the Issuer a demand that the Issuer call a spec
- `17:41:30`   new 13D 2026-11-25: Greenland Energy Co took 9.66% of Vision Marine Technologies Inc. (VMAR) worth $0.3m; The Reporting Person purchased the Common Shares based on the Reporting Person's belief that the Common Shares, when purchased, we
- `17:41:30`   new 13D 2026-11-25: Luo Feng took 6.6% of Vesicor Therapeutics Holdings, Inc (VESI) worth $0.2m; The Reporting Person acquired the securities reported herein as consideration in the Merger in exchange for the Reporting Person's
- `17:41:30`   new 13D 2026-11-25: Warren Hosseinion took 6.7% of Vesicor Therapeutics Holdings, Inc (VESI) worth $0.2m; The Reporting Person acquired the securities reported herein as consideration in the Merger in exchange for the Reporting Person's
- `17:41:30`   new 13D 2026-11-25: Elisa Luqman took 5.6% of Vesicor Therapeutics Holdings, Inc (VESI) worth $0.2m; The Reporting Person acquired the securities reported herein as consideration in the Merger in exchange for the Reporting Person's
- `17:41:30`   new 13D 2026-11-25: Rafael Furst took 6.0% of Crypto Co (None) worth $0.0m; The Reporting Persons acquired the Common Stock for investment purposes. Mr. Furst is an officer of the Issuer and, in that capaci
- `17:41:30`   new 13D 2026-11-25: David Rees-Jones took 5.3% of Suncrete, Inc. Class A Common Stoc (RMIX) worth $8.1m; The information set forth in Item 3 and Item 6 of this Schedule 13D is incorporated by reference in its entirety into this Item 4.
- `17:41:30`   new 13D 2026-11-25: Platin S.a r.l. took 22.3% of Oatly Group AB (OTLY) worth $98.8m; Platin effected the Open Market Purchases and the Swap based on the Reporting Persons' belief that the Ordinary Shares represent a
- `17:41:30`   new 13D 2026-11-25: OrbiMed Advisors LLC took 27.5% of Clywedog Therapeutics Holdings Inc (CLYD) worth $4.4m; This Statement on Schedule 13D relates to the acquisition of Shares by the Reporting Persons. The Shares acquired by the Reporting
- `17:41:30`   new 13D 2026-11-24: Field Jacob Robert took 9.48% of Zone Frontier Inc. (ZONE) worth $2.9m; The Reporting Person acquired the Common Stock for investment purposes. Depending on the factors discussed herein, the Reporting P
- `17:41:30` raised: [('BROOKFIELD CORPORATION', 'BIPC', 9.6, 100.0, 90.4), ('BROOKFIELD CORPORATION', 'BROOKFIELD INFRAST', 31.5, 100.0, 68.5), ('Inversiones ASPI S.A.', 'CPAC', 50.01, 93.65, 43.64), ('Family Trading Inc.', 'TOPS', 21.95, 59.56, 37.61), ('Byland Christina Elisabe', 'RCT', 38.39, 68.81, 30.42), ('Colden Investments S.A.', 'GPRK', 27.9, 56.3, 28.4), ('GLENBROOK CAPITAL MANAGE', 'SNES', 19.95, 38.04, 18.09), ('Saadi Ryan H.', 'Tevogen Inc.', 74.4, 91.1, 16.7)]
- `17:41:30` cut: [('WTFJ Investments, LLC', 'Bravo Multinationa', 59.4, 16.7, -42.7), ('R01 Fund LP', 'SDEV', 52.4, 30.7, -21.7), ('Corvus Capital Ltd.', 'CDT Equity Inc.', 43.7, 22.1, -21.6), ('Framework Ventures IV L.', 'SDEV', 46.6, 30.7, -15.9), ('JEFF TOGHRAIE', 'AXIL', 46.9, 31.2, -15.7), ('THRIVENT FINANCIAL FOR L', 'GLOO', 22.4, 7.7, -14.7), ('Pacific Investment Manag', 'VG', 32.4, 17.7, -14.7), ('TPG GP A, LLC', 'LFST', 25.7, 11.2, -14.5)]
- `17:41:30` largest new stakes: [('SK square Co., Ltd.', 'SKHY', '13G', 20.0, '$168536.4m'), ('BlackRock, Inc.', 'TSM', '13G', 5.1, '$93462.1m'), ('Vanguard Capital Managem', 'XOM', '13G', 7.62, '$49789.8m'), ('BlackRock, Inc.', 'XOM', '13G', 7.2, '$47045.5m'), ('STATE STREET CORPORATION', 'XOM', '13G', 5.1, '$33323.9m'), ('FMR LLC', 'TMO', '13G', 6.0, '$15184.6m'), ('Vanguard Capital Managem', 'RY', '13G', 5.12, '$13441.3m'), ('FMR LLC', 'DHR', '13G', 5.6, '$9017.7m')]
- `17:41:30` below 5%: [('STARTEEPO SICAV a.s.', 'XRX', 1.27), ('Feis Equities LLC', 'SSACR', 4.64), ('Royal Bank of Canada', 'Blue Owl Credit In', 0.79), ('International Finance Co', 'LSAK', 3.82), ('Stephen J. Donaghy', 'UVE', 3.9), ('Alibaba Group Holding Li', 'ZTO', 2.9), ('Brown, Tice', 'EMPD', 2.3), ('238 Plan Associates LLC', 'BOC', 0.0)]
- `17:41:30` insiders' largest buys: [('RA CAPITAL MANAGEMENT,', 'BBTX', 'Director, 10% Owner', '$37.4m', '2026-11-03'), ('Seglem Trygve', 'KNOP', 'Director', '$34.9m', '2026-11-20'), ('ARCH Venture Partners ', 'LYEL', '10% Owner', '$25.0m', '2026-11-05'), ('BAKER BROS. ADVISORS L', 'MDGL', 'Director', '$23.1m', '2026-11-06'), ('BERKSHIRE HATHAWAY INC', 'SIRI', '10% Owner', '$21.5m', '2026-11-03'), ('Bonita David P', 'WWB', 'Director, 10% Owner', '$20.0m', '2026-11-18'), ('ARCH Venture Fund X, L', 'ASPE', '10% Owner', '$18.0m', '2026-11-02'), ('ORBIMED ADVISORS LLC a', 'ASPE', 'Director, 10% Owner', '$15.0m', '2026-11-04')]
- `17:41:30` insiders' largest sales: [('ORCP III DE TopCo GP, ', 'PRMB', '10% Owner', '$614.9m', '2026-11-20'), ('BX Mozart ML-2 Holdco ', 'MDLN', '10% Owner', '$499.1m', '2026-11-25'), ('Hellman & Friedman Cap', 'MDLN', '10% Owner', '$417.3m', '2026-11-25'), ('TC Group Cayman Invest', 'MDLN', '10% Owner', '$384.6m', '2026-11-25'), ('PLATINUM EQUITY, LLC', 'INGM', '10% Owner', '$325.8m', '2026-11-06'), ('SLTA V (GP), L.L.C.', 'FA', 'Director, 10% Owner', '$324.0m', '2026-11-13'), ('Hellman & Friedman Cap', 'MDLN', '10% Owner', '$319.3m', '2026-11-25'), ('Amodei Daniela and 1 m', 'ANT', 'Director, President', '$280.4m', '2026-11-23')]
- `17:41:30` clusters: [('MTDR', 6, '$0.4m'), ('AN', 4, '$1.7m'), ('CTSO', 4, '$0.5m'), ('DTI', 4, '$0.4m'), ('FF', 4, '$0.3m'), ('ASPE', 3, '$35.0m'), ('GLXY', 3, '$16.1m'), ('BA', 3, '$2.0m'), ('ATEC', 3, '$0.8m'), ('SEI', 3, '$0.6m')]
- `17:41:30` insiders buying where a stake was taken or raised: [('ASPE', 3, '$35.0m', 6, 0), ('KNOP', 1, '$34.9m', 0, 1), ('COUR', 1, '$31.5m', 1, 0), ('CRBG', 1, '$28.3m', 0, 1), ('BH', 1, '$20.4m', 1, 0), ('DOLE', 1, '$12.9m', 0, 1), ('FUN', 2, '$9.3m', 2, 0), ('LRN', 1, '$8.1m', 1, 0), ('PLBY', 1, '$7.0m', 0, 2), ('IMDX', 1, '$6.0m', 1, 0)]
- `17:41:30` sectors, insiders' net: [('Not stated', '$-4.5m'), ('Real Estate', '$-8.1m'), ('Energy', '$-13.3m'), ('Basic Materials', '$-19.7m'), ('Utilities', '$-29.7m'), ('Communication Services', '$-118.7m'), ('Financial Services', '$-394.3m'), ('Consumer Cyclical', '$-521.9m'), ('Industrials', '$-570.4m'), ('Consumer Defensive', '$-841.6m'), ('Technology', '$-1555.1m'), ('Healthcare', '$-2472.2m')]
- `17:41:30` ✅ the new_activist board has 100 rows
- `17:41:30` ✅ the new_passive board has 100 rows
- `17:41:30` ✅ the raised board has 100 rows
- `17:41:30` ✅ the cut board has 100 rows
- `17:41:30` ✅ the below_5 board has 100 rows
- `17:41:30` ✅ the insider_buys board has 100 rows
- `17:41:30` ✅ the insider_sells board has 100 rows
- `17:41:30` ✅ stakes in funds (428 of the filings) are in the whole feed and off the boards
- `17:41:30` ✅ the largest new stake is worth $168.5bn (SK square Co., Ltd. in SKHY): its percent of the company's market value
- `17:41:30` trades reported by several related filers, counted once: [('ORCP III DE TopCo GP, LLC and 1 more', 'PRMB', '$614.9m'), ('BX Mozart ML-2 Holdco L.P. and 1 more', 'MDLN', '$499.1m'), ('TC Group Cayman Investment Holdings, L.P', 'MDLN', '$384.6m'), ('Amodei Daniela and 1 more', 'ANT', '$280.4m'), ('BX Mozart ML-2 Holdco L.P. and 1 more', 'MDLN', '$230.5m'), ('ABRAMS CAPITAL MANAGEMENT, L.P. and 4 mo', 'LOAR', '$181.2m'), ('BX Mozart ML-2 Holdco L.P. and 1 more', 'MDLN', '$57.1m'), ('Longitude Capital Partners V, LLC and 1 ', 'MANE', '$37.6m')]
- `17:41:30` ✅ no insider purchase above $5bn stands in the feed (0 do)
# 3. Filings a day

- `17:41:30` 29 days; last eight: [('2026-11-17', 3, 25, 12, 40, 51, 208, 27, 118), ('2026-11-18', 4, 21, 10, 2, 40, 231, 53, 474), ('2026-11-19', 2, 10, 12, 4, 48, 174, 16, 116), ('2026-11-20', 9, 22, 11, 8, 95, 383, 56, 1004), ('2026-11-23', 8, 24, 19, 3, 43, 55, 30, 416), ('2026-11-24', 6, 20, 11, 9, 46, 189, 32, 139), ('2026-11-25', 8, 24, 11, 8, 108, 400, 67, 2286), ('2026-11-27', 1, 7, 4, 1, 34, 173, 14, 276)]
- `17:41:30` ✅ 29 days carry a filing
# 4. A stock's own page

- `17:41:30` stocks in the table: 3220; with a stake filing 2780; with an insider trade 977; with both 537
- `17:41:30` YARW Yarrow Bioscience Inc: 11 stake filings in the window (25 on its page), holders above 5%: [('Bellevue Group AG', '13G', 10.6), ('Perceptive Advisors LLC', '13G/A', 9.99), ('venBio Global Strategic Fu', '13G/A', 9.99), ('ORBIMED ADVISORS LLC', '13D', 9.97), ('RTW Fund Group GP, LLC', '13G/A', 9.9), ('Logos Global Management LP', '13G/A', 9.5)]; insiders bought $0.0m, sold $0.0m
- `17:41:30` SRZN Surrozen, Inc.: 10 stake filings in the window (17 on its page), holders above 5%: [('The Column Group III GP, L', '13D/A', 18.2), ('Boxer Capital Management, ', '13G/A', 11.6), ('AI Biotechnology LLC', '13G/A', 9.9), ('Commodore Capital LP', '13G', 7.5), ('Point72 Asset Management, ', '13G/A', 6.9), ('BALYASNY ASSET MANAGEMENT ', '13G', 5.61)]; insiders bought $0.0m, sold $0.0m
- `17:41:30` ANDG Andersen: 9 stake filings in the window (18 on its page), holders above 5%: [('BROWN ADVISORY INC', '13G/A', 10.72), ('Durable Capital Partners L', '13G/A', 9.2), ('DRIEHAUS CAPITAL MANAGEMEN', '13G/A', 8.07), ('Kayne Anderson Rudnick Inv', '13G/A', 7.8), ('JPMORGAN CHASE & CO.', '13G/A', 6.9), ('Franklin Resources, Inc.', '13G/A', 6.7)]; insiders bought $0.0m, sold $0.0m
- `17:41:30` NFRX 2023 ETF Series Trust: 0 stake filings in the window (0 on its page), holders above 5%: []; insiders bought $80.5m, sold $0.0m
- `17:41:30` BBTX Bambusa Therapeutics, Inc.: 0 stake filings in the window (0 on its page), holders above 5%: []; insiders bought $52.6m, sold $0.0m
- `17:41:30` stocks whose holders above 5% add to over 100%: 7 [('BIPC', 107.8), ('HMH', 144.3), ('KMRK', 265.26), ('MAIR', 112.41), ('PNI', 105.85), ('PS', 117.9), ('MPA', 106.6)]
# 5. No identifier; sizes

- `17:41:30` ✅ no identifier field in 4400 documents
- `17:41:30` documents 4400, 11.3 MB in all; headline 415 KB; feed 1963 KB; stocks table 298 KB; a stock's own: median 1.6 KB, largest 23.9 KB
- `17:41:30` ✅ 8 s on the runner; headline 415 KB; feed 2.0 MB
