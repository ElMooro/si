# 7116 - justhodl-etf-assets: every US-listed fund's net assets and description from FMP, a dry run (nothing written)

**Status:** success  
**Duration:** 474.8s  
**Finished:** 2026-11-30T20:32:14+00:00  

## Data

| asked | failed | fine_bn | fine_funds | read_only | rounded_bn | seconds |
|---|---|---|---|---|---|---|
| 7450 | 0 | 3522 | 4274 | True | 4865 | 473 |

## Log
## 1. The run (in memory)

- `20:32:12` {"ok": true, "engine": "justhodl-etf-assets", "version": "1.0.0", "schema": "etf-assets.v1", "generated_at": "2026-11-30T20:32:12+00:00", "run_seconds": 473.0, "us_listed_funds": 7450, "asked": 7450, "answers": {"status 200": 7450}, "refused_too_many": 0, "bytes_read": 5756241, "readings": {"coarse": 881, "added": 6312, "none": 257}, "funds_in_ledger": 6312, "newest_days": {"2026-11-27": 5048, "2026-11-23": 3, "2026-11-20": 33, "2026-11-19": 1, "2026-11-18": 1, "2026-11-13": 3}, "net_assets_given_finely": 11447879242497, "net_assets_given_rounded": 4906819352369, "rounded_by_issuer": {"Vanguard": 4623552600000, "Fidelity": 175590970000, "ARK": 15659800000, "Janus Henderson": 14115650000, "Principal Funds": 13815000000, "GMO": 11494000000, "Allspring": 6386700000, "Calamos": 4787800000, "Bahl & Gaynor": 4771000000, "Fundstrat Capital": 4035000000, "SPDR": 3686030000, "Lazard": 3109500000}, "fmp_read_days": {"2026-11-30": 5729, "2026-11-29": 64, "2026-11-27": 1, "2026-11-24": 3, "2026-11-23": 33, "2026-11-22": 2, "2026-11-20": 2, "2026-11-19": 2}, "sessions_known": 420, "described": 7450, "dry_run": true}
- `20:32:12` whole run 473 s, peak memory 721 MB; 15.8 documents a second; 5.8 MB read
- `20:32:12` ✅ FMP answered for 7450 of 7450 funds in 473 s; told 'too many requests' 0 times
- `20:32:12` readings: {'coarse': 881, 'added': 6312, 'none': 257}
- `20:32:12` the days FMP read the pages on: {'2026-11-30': 5729, '2026-11-29': 64, '2026-11-27': 1, '2026-11-24': 3, '2026-11-23': 33, '2026-11-22': 2, '2026-11-20': 2, '2026-11-19': 2}
- `20:32:12` the sessions the readings are dated on: {'2026-11-27': 5048, '2026-11-23': 3, '2026-11-20': 33, '2026-11-19': 1, '2026-11-18': 1, '2026-11-13': 3}
## 2. The session a reading is dated on, against the NAV ETF Global has for that fund and day

- `20:32:13` ETF Global's files: ['2026-10.json.gz', '2026-11.json.gz']; 5869 funds
- `20:32:13` readings whose day ETF Global also has: 4783; the NAV is that day's on 4690 (98.1%); not: {'ETF Global has that NAV on an earlier day': 68, 'ETF Global has that NAV on no day': 25}; ETF Global has no row that day for 288 funds
- `20:32:13` ✅ the session a reading is dated on carries that session's NAV at ETF Global on 98.1% of 4783 funds
## 3. Net assets and shares against ETF Global's on that session, by issuer

- `20:32:13`   iShares                         487 funds   $4.52tn: the day's NAV on 485; net assets within 0.1% on 406, within 1% on 466; shares within 0.5% on 444
- `20:32:13`   SSgA                            129 funds   $2.07tn: the day's NAV on 126; net assets within 0.1% on 98, within 1% on 121; shares within 0.5% on 116
- `20:32:13`   Invesco                         251 funds  $956.4bn: the day's NAV on 250; net assets within 0.1% on 213, within 1% on 234; shares within 0.5% on 229
- `20:32:13`   Charles Schwab                   34 funds  $616.5bn: the day's NAV on 34; net assets within 0.1% on 30, within 1% on 34; shares within 0.5% on 34
- `20:32:13`   JPMorgan                         79 funds  $353.9bn: the day's NAV on 79; net assets within 0.1% on 79, within 1% on 79; shares within 0.5% on 79
- `20:32:13`   Dimensional Fund Advisors        31 funds  $313.8bn: the day's NAV on 28; net assets within 0.1% on 24, within 1% on 27; shares within 0.5% on 26
- `20:32:13`   First Trust                     331 funds  $285.0bn: the day's NAV on 331; net assets within 0.1% on 331, within 1% on 331; shares within 0.5% on 331
- `20:32:13`   Capital Group                    20 funds  $161.4bn: the day's NAV on 16; net assets within 0.1% on 12, within 1% on 18; shares within 0.5% on 15
- `20:32:13`   American Century Investments     50 funds  $160.8bn: the day's NAV on 48; net assets within 0.1% on 40, within 1% on 44; shares within 0.5% on 43
- `20:32:13`   Van Eck                          94 funds  $144.7bn: the day's NAV on 93; net assets within 0.1% on 81, within 1% on 89; shares within 0.5% on 83
- `20:32:13`   ProShares                       174 funds  $105.4bn: the day's NAV on 164; net assets within 0.1% on 164, within 1% on 164; shares within 0.5% on 164
- `20:32:13`   WisdomTree                       94 funds  $102.2bn: the day's NAV on 94; net assets within 0.1% on 94, within 1% on 94; shares within 0.5% on 94
- `20:32:13`   Global X                        122 funds   $82.1bn: the day's NAV on 122; net assets within 0.1% on 122, within 1% on 122; shares within 0.5% on 122
- `20:32:13`   Goldman Sachs                    36 funds   $67.1bn: the day's NAV on 36; net assets within 0.1% on 36, within 1% on 36; shares within 0.5% on 36
- `20:32:13`   PIMCO                            25 funds   $65.6bn: the day's NAV on 14; net assets within 0.1% on 14, within 1% on 14; shares within 0.5% on 14
- `20:32:13`   Franklin Templeton Investments   74 funds   $53.2bn: the day's NAV on 73; net assets within 0.1% on 73, within 1% on 73; shares within 0.5% on 73
- `20:32:13`   Direxion                        137 funds   $48.5bn: the day's NAV on 133; net assets within 0.1% on 99, within 1% on 103; shares within 0.5% on 101
- `20:32:13`   PGIM Investments                 70 funds   $44.3bn: the day's NAV on 0; net assets within 0.1% on 0, within 1% on 0; shares within 0.5% on 0
- `20:32:13`   Pacer Financial                  74 funds   $43.5bn: the day's NAV on 74; net assets within 0.1% on 74, within 1% on 74; shares within 0.5% on 74
- `20:32:13`   Dimensional ETF Trust             6 funds   $41.6bn: the day's NAV on 6; net assets within 0.1% on 5, within 1% on 5; shares within 0.5% on 5
- `20:32:13`   Innovator Capital Management    181 funds   $37.9bn: the day's NAV on 181; net assets within 0.1% on 181, within 1% on 181; shares within 0.5% on 181
- `20:32:13`   T. Rowe Price                    39 funds   $35.0bn: the day's NAV on 39; net assets within 0.1% on 30, within 1% on 35; shares within 0.5% on 35
- `20:32:13`   NEOS Investment Management       20 funds   $35.0bn: the day's NAV on 20; net assets within 0.1% on 20, within 1% on 20; shares within 0.5% on 20
- `20:32:13`   Janus Henderson                   6 funds   $34.8bn: the day's NAV on 6; net assets within 0.1% on 6, within 1% on 6; shares within 0.5% on 6
- `20:32:13`   DWS                              42 funds   $32.6bn: the day's NAV on 42; net assets within 0.1% on 42, within 1% on 42; shares within 0.5% on 42
- `20:32:13`   VictoryShares                    25 funds   $30.0bn: the day's NAV on 25; net assets within 0.1% on 25, within 1% on 25; shares within 0.5% on 25
- `20:32:13`   Northern Trust                   49 funds   $28.4bn: the day's NAV on 49; net assets within 0.1% on 49, within 1% on 49; shares within 0.5% on 49
- `20:32:13`   Nuveen                           26 funds   $26.0bn: the day's NAV on 26; net assets within 0.1% on 22, within 1% on 24; shares within 0.5% on 22
- `20:32:13`   Alpha Architect                  14 funds   $22.7bn: the day's NAV on 14; net assets within 0.1% on 14, within 1% on 14; shares within 0.5% on 14
- `20:32:13`   Morgan Stanley                   20 funds   $22.6bn: the day's NAV on 19; net assets within 0.1% on 20, within 1% on 20; shares within 0.5% on 20
- `20:32:13`   Roundhill Investments            57 funds   $22.5bn: the day's NAV on 57; net assets within 0.1% on 57, within 1% on 57; shares within 0.5% on 57
- `20:32:13`   ALPS                             26 funds   $22.2bn: the day's NAV on 26; net assets within 0.1% on 26, within 1% on 26; shares within 0.5% on 26
- `20:32:13`   AllianceBernstein                21 funds   $22.0bn: the day's NAV on 21; net assets within 0.1% on 21, within 1% on 21; shares within 0.5% on 21
- `20:32:13`   BNY Mellon Investment Manageme   22 funds   $20.4bn: the day's NAV on 22; net assets within 0.1% on 22, within 1% on 22; shares within 0.5% on 22
- `20:32:13`   Amplify                          48 funds   $19.2bn: the day's NAV on 48; net assets within 0.1% on 48, within 1% on 48; shares within 0.5% on 48
- `20:32:13`   abrdn ETFs Advisors              11 funds   $17.4bn: the day's NAV on 6; net assets within 0.1% on 6, within 1% on 6; shares within 0.5% on 6
- `20:32:13`   Empowered Funds                  26 funds   $17.0bn: the day's NAV on 26; net assets within 0.1% on 26, within 1% on 26; shares within 0.5% on 26
- `20:32:13`   Putnam Investments                4 funds   $16.3bn: the day's NAV on 4; net assets within 0.1% on 4, within 1% on 4; shares within 0.5% on 4
- `20:32:13`   John Hancock                     20 funds   $16.3bn: the day's NAV on 20; net assets within 0.1% on 16, within 1% on 17; shares within 0.5% on 16
- `20:32:13`   Grayscale Advisors               16 funds   $14.0bn: the day's NAV on 5; net assets within 0.1% on 5, within 1% on 5; shares within 0.5% on 5
- `20:32:13`   Columbia                         25 funds   $13.4bn: the day's NAV on 25; net assets within 0.1% on 7, within 1% on 16; shares within 0.5% on 15
- `20:32:13`   Fidelity                         26 funds   $12.0bn: the day's NAV on 22; net assets within 0.1% on 0, within 1% on 2; shares within 0.5% on 0
- `20:32:13`   Simplify Asset Management        43 funds   $10.9bn: the day's NAV on 3; net assets within 0.1% on 3, within 1% on 3; shares within 0.5% on 3
- `20:32:13`   F/m Investments                   8 funds   $10.1bn: the day's NAV on 8; net assets within 0.1% on 8, within 1% on 8; shares within 0.5% on 8
- `20:32:13`   Hartford Funds                   22 funds    $9.7bn: the day's NAV on 22; net assets within 0.1% on 20, within 1% on 21; shares within 0.5% on 21
- `20:32:13` ✅ of 4783 funds compared, net assets are within 1% of ETF Global's on 4596 (within 0.1% on 4358) and shares within 0.5% on 4556
## 4. What is kept

- `20:32:13` ✅ a fund's description holds the named fields only (none other); 7450 funds described
- `20:32:13` ✅ no fund with a rounded figure has a row (0 found)
- `20:32:13`   SCHD  {'issuer': 'Schwab', 'asset_class': 'Equity', 'expense_ratio': 0.06, 'holdings': 102, 'aum': 124071547788.0, 'nav': 35.65, 'read_by_fmp': '2026-11-30T15:20:20', 'fine': True} | rows [['2026-11-27', 35.65, 3480267820.14, 124071547788.0]]
- `20:32:13`   JEPI  {'issuer': 'J.P. Morgan', 'asset_class': 'US Equity', 'expense_ratio': 0.35, 'holdings': 134, 'aum': 46040704970.0, 'nav': 56.7, 'read_by_fmp': '2026-11-30T11:30:40', 'fine': True} | rows [['2026-11-27', 56.7, 812005378.66, 46040704970.0]]
- `20:32:13`   VOO   {'issuer': 'Vanguard', 'asset_class': 'Large Cap Equity', 'expense_ratio': 0.03, 'holdings': 506, 'aum': 1000000000000.0, 'nav': 669.31, 'read_by_fmp': '2026-11-30T10:38:30', 'fine': False} | rows None
- `20:32:13`   FBND  {'issuer': 'Fidelity', 'asset_class': 'Equity', 'expense_ratio': 0.36, 'holdings': 2742, 'aum': 28430000000.0, 'nav': 43.95, 'read_by_fmp': '2026-11-30T13:19:30', 'fine': False} | rows None
- `20:32:13`   RDVY  {'issuer': 'First Trust', 'asset_class': 'Equity Income', 'expense_ratio': 0.47, 'holdings': 72, 'aum': 25146276439.0, 'nav': 77.55, 'read_by_fmp': '2026-11-30T10:16:30', 'fine': True} | rows [['2026-11-27', 77.55, 324258883.8, 25146276439.0]]
- `20:32:13`   DFAC  {'issuer': 'Dimensional', 'asset_class': 'US Equity', 'expense_ratio': 0.21, 'holdings': 2598, 'aum': 85311003957.0, 'nav': 43.58, 'read_by_fmp': '2026-11-30T13:28:50', 'fine': True} | rows [['2026-11-27', 43.58, 1957572371.66, 85311003957.0]]
- `20:32:13`   ARKK  {'issuer': 'ARK', 'asset_class': 'Equity', 'expense_ratio': 0.75, 'holdings': 44, 'aum': 6123000000.0, 'nav': 69.54, 'read_by_fmp': '2026-11-30T15:56:50', 'fine': False} | rows None
- `20:32:13`   IBIT  {'issuer': 'IShares', 'asset_class': 'Alternatives', 'expense_ratio': 0.25, 'holdings': 1, 'aum': 44440220462.0, 'nav': 33.8, 'read_by_fmp': '2026-11-30T07:18:00', 'fine': True} | rows [['2026-11-27', 33.8, 1314799421.95, 44440220462.0]]
## 5. What this covers of the funds still on ETF Global

- `20:32:14` every US fund: 5962, $15.94tn. Still on ETF Global once State Street and Invesco are the issuers': 5014 funds, $8.39tn
- `20:32:14`   FMP carries the issuer's own figure, finely: 4274 funds, $3.52tn (42.0% of those dollars)
- `20:32:14`   FMP carries a rounded figure:               694 funds, $4.87tn
- `20:32:14`   FMP has no figure:                          46 funds, $1.2bn
- `20:32:14`   the rounded figures, by issuer: [('Vanguard', '$4.61tn'), ('Fidelity', '$163.5bn'), ('Janus Henderson', '$14.1bn'), ('Principal', '$14.0bn'), ('ARK', '$11.8bn'), ('GMO', '$10.4bn'), ('Tidal ETF Services', '$5.1bn'), ('Calamos Advisors', '$4.8bn'), ('Bahl & Gaynor', '$4.8bn'), ('Lazard Asset Management', '$3.2bn'), ('Elevate Shares', '$2.7bn'), ('TCW Investment Management Company', '$2.7bn')]
- `20:32:14`   no figure, by issuer: [('US Commodity Funds', '$0.5bn'), ('Vulcan Value Partners', '$0.2bn'), ('Fidelity', '$0.1bn'), ('Zacks Investment Management', '$0.1bn'), ('Other', '$0.0bn'), ('Hartford Funds', '$0.0bn'), ('Vanguard', '$0.0bn'), ('AXS Investments', '$0.0bn')]; the largest: [('CPER', '$0.5bn'), ('VVPL', '$0.2bn'), ('FSOL', '$0.1bn'), ('OBTC', '$0.0bn'), ('ALLZ', '$0.0bn'), ('VEMB', '$0.0bn'), ('ZCAP', '$0.0bn'), ('ANTT', '$0.0bn'), ('ANUU', '$0.0bn'), ('ACSM', '$0.0bn')]
- `20:32:14` ✅ FMP's copy of the issuers' own figures covers $3.52tn of the $8.39tn still on ETF Global; $4.87tn is rounded at the issuer (Vanguard, Fidelity, Janus Henderson, Principal)
## 6. FMP's asset class against ETF Global's (a measure)

- `20:32:14` ETF Global's profile files in the warehouse: [['etf-global-profiles', 'CPTL.json.gz'], ['etf-global-profiles', 'CPU.json.gz'], ['etf-global-profiles', 'CPXR.json.gz']]
- `20:32:14` the universe's class (ETF Global's) -> FMP's words, the forty commonest pairs: []
- `20:32:14` FMP's words, all: {'Equity': 4674, 'Fixed Income': 905, 'Alternatives': 391, 'Multi-Asset': 233, 'US Equity': 210, None: 178, 'Leveraged/Inverse': 155, 'International Equity': 109, 'Sector Equity': 81, 'Commodities': 75, 'Asset allocation': 52, 'Large Cap Equity': 47, 'Core Investment Grade Bond': 34, 'Global Equity': 30, 'Municipal Bond': 26, 'Emerging Markets Equity': 24, 'Small/Micro Cap Equity': 23, 'Equity Income': 21, 'Global Bond': 17, 'Real Estate (Listed/REITs)': 16, 'High Yield & Loans': 16, 'Mid Cap Equity': 13, 'fixed-income': 12, 'Government Bond': 10, 'Target Maturity': 10, 'Cash & Cash Equivalents': 9, 'Growth': 5, 'U.S. Equities': 4, 'Autocallable': 4, 'Gold': 3, 'Emerging Market Bond': 3, 'Multi-Sector': 3, 'Real Assets / Commodities': 3, 'Municipals': 3, 'Active Equity': 3, 'Active Equities': 3, 'Municipal Fixed Income': 3, 'Multi Cap Growth': 2, 'Investment Grade Credit': 2, 'Equity Class': 2}
- `20:32:14` FMP's issuer names, the commonest: {'IShares': 606, None: 407, 'First Trust': 365, 'Invesco': 361, 'SPDR': 217, 'Corgi Funds': 211, 'Innovator': 201, 'Direxion': 198, 'ProShares': 190, 'Global X': 174, 'WisdomTree': 134, 'LeverageShares': 129, 'Defiance': 118, 'Vanguard': 117, 'VanEck': 113, 'Franklin Templeton': 109, 'GraniteShares': 103, 'J.P. Morgan': 99, 'Fidelity': 93, 'Tradr': 85, 'iPath': 84, 'Pacer': 81, 'Rexshares': 73, 'PGIM': 71, 'YieldMax': 70, 'AllianzIM': 67, 'Roundhill Investments': 66, 'Xtrackers': 65, 'Amplify': 64, 'Goldman': 63, 'FlexShares': 56, 'KraneShares': 53, 'Simplify': 53, 'Harbor': 51, 'Calamos': 47, 'Dimensional': 46, 'NY Life Investments': 42, 'REX Microsectors': 41, 'T. Rowe': 40, 'UBS': 36}
