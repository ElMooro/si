# 7115 - the ETF bank 1.1.0: State Street's and Invesco's histories, a dry run (nothing written)

**Status:** failure  
**Duration:** 211.9s  
**Finished:** 2026-11-30T20:08:22+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed | invesco_long | read_only | ssga_long |
|---|---|---|---|
| 3 | 247 | True | 187 |

## Log
- `20:04:51` on file now, ssga     188 funds; reaching back 21 sessions: 0
- `20:04:51` on file now, invesco  251 funds; reaching back 21 sessions: 0
## 1. The run (in memory)

- `20:08:09` ssga     {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 188, "rows_added": 548767, "restated": 355, "requests": 189, "bytes_read": 28606816, "errors": {"histories read": 188}, "seconds": 24.1, "ledger_bytes": 0}
- `20:08:09` ✅ ssga: 188 funds read today, 188 histories read, 189 requests, 29 MB, 24 s
- `20:08:09` invesco  {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 103042, "restated": 0, "requests": 612, "bytes_read": 97249779, "errors": {"not this fund's document": 110, "histories read": 251}, "seconds": 169.6, "ledger_bytes": 0}
- `20:08:09` ✅ invesco: 251 funds read today, 251 histories read, 612 requests, 97 MB, 170 s
- `20:08:09` samples: {"ssga_history": {"fund": "SPY", "days": 5160, "newest": ["2026-11-27", 728.140359, 1066682116.0, 776694298662.31], "oldest": ["2006-05-31", 127.350695, 407476510.0, 51892416830.83]}, "invesco_history": {"fund": "QQQ", "days": 440, "newest": ["2026-11-27", 650.449204, 701650000.0, 456387683690.16], "oldest": ["2025-02-28", 508.407393, 636850000.0, 323779248069.05]}}
- `20:08:09` whole run 199 s, peak memory 720 MB, version 1.1.0
- `20:08:09` ✅ version 1.1.0, inside the function's fifteen minutes with room (199 s for these two sources)
## 2. Funds that now reach back 21 sessions

- `20:08:10` ssga     187 of 188 funds reach back 21 sessions: $2.08tn of $2.08tn; days kept, median 419, most 419; exact days in a fund, median 420
- `20:08:10`          not yet 21 sessions (a fund younger than that, or a history not read): [('PCHX', 8, '$0.0bn')]
- `20:08:10` ✅ ssga: 187 of 188 funds, 100.0% of its dollars, are read from the issuer from the next run on
- `20:08:10` invesco  247 of 251 funds reach back 21 sessions: $955.9bn of $956.4bn; days kept, median 419, most 419; exact days in a fund, median 1
- `20:08:10`          not yet 21 sessions (a fund younger than that, or a history not read): [('IQEI', 13, '$0.3bn'), ('IQEL', 13, '$0.1bn'), ('IQES', 13, '$0.1bn'), ('IQEE', 13, '$0.1bn')]
- `20:08:10` ✅ invesco: 247 of 251 funds, 99.9% of its dollars, are read from the issuer from the next run on
## 3. Against ETF Global for the same days

- `20:08:11` ETF Global's files: ['2026-10.json.gz', '2026-11.json.gz']; 5869 funds, 42 days (['2026-09-30'] to ['2026-11-27'])
- `20:08:11` An issuer and ETF Global do not date a creation alike (one posts it that day, the other the day after): shares are held against ETF Global's same day, the day before and the day after, and flows are summed over the days both have, where a day's shift cancels except at the two ends.
- `20:08:11` ssga     fund-days of shares compared 7623: equal within 0.01% on 99.0%, within 0.5% on 99.5%
- `20:08:11`          flows over the days both have (187 funds, median 40 days): the two sums within 0.5% of the fund's assets on 132 funds (70.6%); of 138 funds that moved 1% of assets, the direction agrees on 131
- `20:08:11`          the family's net flow over those days: issuer $28.9bn, ETF Global $32.8bn
- `20:08:11`          furthest apart: [('SPY', '$-2.7bn', '$7.1bn', 'of $776.7bn'), ('SPYM', '$16.8bn', '$14.7bn', 'of $182.0bn'), ('DIA', '$0.8bn', '$-0.5bn', 'of $44.4bn'), ('BIL', '$2.1bn', '$1.1bn', 'of $52.1bn'), ('XLU', '$-1.0bn', '$-1.4bn', 'of $23.4bn'), ('XLE', '$-0.2bn', '$-0.6bn', 'of $38.8bn')]
- `20:08:11` ✗ ssga: shares agree within 0.5% on 99.5% of 7623 fund-days; the flow sums agree on 70.6% of 187 funds; direction agrees on 131 of 138 funds that moved
- `20:08:11` invesco  fund-days of shares compared 10179: equal within 0.01% on 99.2%, within 0.5% on 99.7%
- `20:08:11`          flows over the days both have (251 funds, median 40 days): the two sums within 0.5% of the fund's assets on 186 funds (74.1%); of 206 funds that moved 1% of assets, the direction agrees on 201
- `20:08:11`          the family's net flow over those days: issuer $31.6bn, ETF Global $35.0bn
- `20:08:11`          furthest apart: [('QQQ', '$16.9bn', '$18.9bn', 'of $456.4bn'), ('PBUS', '$-0.7bn', '$0.1bn', 'of $10.2bn'), ('RSP', '$4.3bn', '$4.7bn', 'of $103.9bn'), ('BKLN', '$-0.9bn', '$-0.8bn', 'of $5.5bn'), ('PPA', '$-0.3bn', '$-0.4bn', 'of $7.2bn'), ('XMHQ', '$0.2bn', '$0.3bn', 'of $5.8bn')]
- `20:08:11` ✗ invesco: shares agree within 0.5% on 99.7% of 10179 fund-days; the flow sums agree on 74.1% of 251 funds; direction agrees on 201 of 206 funds that moved
## 4. Invesco: the quotient against the count its own document gives

- `20:08:12`   QQQ   2026-11-27: the document 701,650,000 shares, the quotient 701,650,000; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:12`   RSP   2026-11-27: the document 476,172,663 shares, the quotient 476,172,663; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:13`   QQQM  2026-11-27: the document 397,050,001 shares, the quotient 397,050,001; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:14`   BKLN  2026-11-27: the document 269,100,000 shares, the quotient 269,100,001; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:15`   SPLV  2026-11-27: the document 98,190,000 shares, the quotient 98,189,999; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:16`   PGX   2026-11-27: the document 373,350,000 shares, the quotient 373,350,005; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:19`   IWY   not compared: status 200, NotHandled
- `20:08:21`   PBUS  2026-11-27: the document 140,125,001 shares, the quotient 140,125,002; days in the list since 1 Nov: 19 (['2026-11-02'])
- `20:08:21` ✗ Invesco's net assets over its NAV is the share count to the share on 6 of 7 funds compared
## 5. Side by side

- `20:08:21` SPY (ssga): 420 days kept, 420 exact, oldest 2025-03-28
- `20:08:21`     2026-11-19 shares 1,056,532,116 flow $-11.4bn | ETF Global shares 1,054,382,116 flow $-1.6bn
- `20:08:21`     2026-11-20 shares 1,054,382,116 flow $-1.5bn | ETF Global shares 1,068,532,116 flow $10.1bn
- `20:08:21`     2026-11-23 shares 1,068,532,116 flow $10.2bn | ETF Global shares 1,071,282,116 flow $1.9bn
- `20:08:21`     2026-11-24 shares 1,071,282,116 flow $2.0bn | ETF Global shares 1,064,582,116 flow $-4.8bn
- `20:08:21`     2026-11-25 shares 1,064,582,116 flow $-4.8bn | ETF Global shares 1,066,682,116 flow $1.5bn
- `20:08:21`     2026-11-27 shares 1,066,682,116 flow $1.5bn | ETF Global shares 1,069,232,116 flow $1.8bn
- `20:08:21` GLD (ssga): 420 days kept, 420 exact, oldest 2025-04-04
- `20:08:21`     2026-11-19 shares 364,200,000 flow $-0.7bn | ETF Global shares 364,200,000 flow $-0.7bn
- `20:08:21`     2026-11-20 shares 362,900,000 flow $-0.4bn | ETF Global shares 362,900,000 flow $-0.4bn
- `20:08:21`     2026-11-23 shares 361,800,000 flow $-0.4bn | ETF Global shares 361,800,000 flow $-0.4bn
- `20:08:21`     2026-11-24 shares 360,400,000 flow $-0.5bn | ETF Global shares 360,400,000 flow $-0.5bn
- `20:08:21`     2026-11-25 shares 360,600,000 flow $0.1bn | ETF Global shares 360,600,000 flow $0.1bn
- `20:08:21`     2026-11-27 shares 360,600,000 flow $0.0bn | ETF Global shares 360,600,000 flow $0.0bn
- `20:08:21` QQQ (invesco): 420 days kept, 1 exact, oldest 2025-03-28
- `20:08:21`     2026-11-19 shares 693,300,000 flow $-1.3bn | ETF Global shares 694,250,000 flow $0.6bn
- `20:08:21`     2026-11-20 shares 694,250,000 flow $0.6bn | ETF Global shares 692,250,000 flow $-1.3bn
- `20:08:21`     2026-11-23 shares 692,250,000 flow $-1.3bn | ETF Global shares 695,400,000 flow $1.9bn
- `20:08:21`     2026-11-24 shares 695,400,000 flow $2.0bn | ETF Global shares 699,950,000 flow $3.0bn
- `20:08:21`     2026-11-25 shares 699,950,000 flow $2.9bn | ETF Global shares 701,650,000 flow $1.1bn
- `20:08:21`     2026-11-27 shares 701,650,000 flow $1.1bn | ETF Global shares 702,050,000 flow $0.3bn
- `20:08:21` RSP (invesco): 420 days kept, 1 exact, oldest 2025-03-28
- `20:08:21`     2026-11-19 shares 477,522,664 flow $0.1bn | ETF Global shares 475,092,663 flow $-0.5bn
- `20:08:21`     2026-11-20 shares 475,092,663 flow $-0.5bn | ETF Global shares 472,502,663 flow $-0.5bn
- `20:08:21`     2026-11-23 shares 472,502,662 flow $-0.6bn | ETF Global shares 470,762,663 flow $-0.4bn
- `20:08:21`     2026-11-24 shares 470,762,663 flow $-0.4bn | ETF Global shares 474,562,663 flow $0.8bn
- `20:08:21`     2026-11-25 shares 474,562,664 flow $0.8bn | ETF Global shares 476,172,663 flow $0.3bn
- `20:08:21`     2026-11-27 shares 476,172,663 flow $0.4bn | ETF Global shares 476,782,663 flow $0.1bn
## 6. FMP's description of the largest funds no issuer source covers (a measure)

- `20:08:21` funds on ETF Global once State Street and Invesco are the issuer's: 5014, $8.39tn
- `20:08:22` ETF Global's newest day against FMP's net assets (FMP does not date the figure; a day or two of flows and of price lie between them):
- `20:08:22`   Vanguard                     6 funds: no figure 0, a rounded figure 6, net assets within 1% on 1 (within 0.1% on 0), shares within 0.5% on 1   VOO FMP 1,000,000,000,000 nav 669.31 | ETF Global 2026-11-27 1,050,391,829,374 nav 669.31
- `20:08:22`   Charles Schwab               6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 6), shares within 0.5% on 6   SCHD FMP 124,071,547,788 nav 35.65 | ETF Global 2026-11-27 124,137,502,224 nav 35.650183
- `20:08:22`   Van Eck                      6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 3), shares within 0.5% on 6   SMH FMP 58,782,907,153 nav 439.2 | ETF Global 2026-11-27 58,848,786,208 nav 439.19668
- `20:08:22`   Dimensional Fund Advisors    6 funds: no figure 0, a rounded figure 0, net assets within 1% on 4 (within 0.1% on 4), shares within 0.5% on 4   DFAC FMP 85,311,003,957 nav 43.58 | ETF Global 2026-10-02 49,077,018,262 nav 44.951
- `20:08:22`   JPMorgan                     6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 6), shares within 0.5% on 6   JEPI FMP 46,040,704,970 nav 56.7 | ETF Global 2026-11-27 46,041,817,500 nav 56.7
- `20:08:22`   Capital Group                6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 5), shares within 0.5% on 6   CGDV FMP 37,758,700,000 nav 46.81 | ETF Global 2026-11-27 37,758,714,184 nav 46.81196
- `20:08:22`   American Century Investments 6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 5), shares within 0.5% on 6   AVUV FMP 32,262,848,583 nav 119.87 | ETF Global 2026-11-27 32,262,861,446 nav 119.8739
- `20:08:22`   Fidelity                     6 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 0), shares within 0.5% on 1   FBND FMP 28,430,000,000 nav 43.95 | ETF Global 2026-11-27 28,790,941,797 nav 43.952147
- `20:08:22`   First Trust                  6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 6), shares within 0.5% on 6   RDVY FMP 25,146,276,439 nav 77.55 | ETF Global 2026-11-27 25,145,587,655 nav 77.55
- `20:08:22`   Global X                     6 funds: no figure 0, a rounded figure 0, net assets within 1% on 6 (within 0.1% on 6), shares within 0.5% on 6   PAVE FMP 13,075,649,763 nav 52.27 | ETF Global 2026-11-27 13,074,817,800 nav 52.27
- `20:08:22`   WisdomTree                   5 funds: no figure 0, a rounded figure 0, net assets within 1% on 5 (within 0.1% on 5), shares within 0.5% on 5   USFR FMP 22,353,033,216 nav 50.38 | ETF Global 2026-11-27 22,353,032,565 nav 50.382398
- `20:08:22`   Goldman Sachs                5 funds: no figure 0, a rounded figure 0, net assets within 1% on 5 (within 0.1% on 5), shares within 0.5% on 5   GSLC FMP 14,402,030,000 nav 139.96 | ETF Global 2026-11-27 14,402,233,900 nav 139.96
- `20:08:22`   iShares                      3 funds: no figure 0, a rounded figure 0, net assets within 1% on 3 (within 0.1% on 3), shares within 0.5% on 3   IAU FMP 53,644,863,225 nav 68.29 | ETF Global 2026-11-27 53,644,863,333 nav 68.285213
- `20:08:22`   PIMCO                        3 funds: no figure 0, a rounded figure 0, net assets within 1% on 3 (within 0.1% on 2), shares within 0.5% on 3   MINT FMP 18,581,837,453 nav 100.69 | ETF Global 2026-11-25 18,571,048,731 nav 100.62882
- `20:08:22`   Dimensional ETF Trust        3 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 2), shares within 0.5% on 2   DFAI FMP 17,807,953,126 nav 40.01 | ETF Global 2026-11-27 17,807,961,390 nav 40.0089
- `20:08:22`   Janus Henderson              2 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 2), shares within 0.5% on 2   JAAA FMP 33,189,999,999 nav 50.68 | ETF Global 2026-11-27 33,192,866,000 nav 50.68
- `20:08:22`   PGIM Investments             2 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 0), shares within 0.5% on 2   PULS FMP 20,104,138,646 nav 49.62 | ETF Global 2026-11-25 20,134,023,935 nav 49.5973
- `20:08:22`   Direxion                     2 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   SOXL FMP 15,484,066,198 nav 36.64 | ETF Global 2026-11-27 15,105,071,199 nav 36.645
- `20:08:22`   NEOS Investment Management   2 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 2), shares within 0.5% on 2   QQQI FMP 14,506,283,466 nav 48.58 | ETF Global 2026-11-27 14,507,445,400 nav 48.58
- `20:08:22`   Roundhill Investments        2 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 2), shares within 0.5% on 2   DRAM FMP 12,313,875,225 nav 37.52 | ETF Global 2026-11-27 12,314,439,200 nav 37.52
- `20:08:22`   T. Rowe Price                2 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 2), shares within 0.5% on 2   TCAF FMP 8,004,060,000 nav 41.95 | ETF Global 2026-11-27 8,005,573,308 nav 41.946939
- `20:08:22`   Franklin Templeton Investmen 2 funds: no figure 0, a rounded figure 0, net assets within 1% on 2 (within 0.1% on 2), shares within 0.5% on 2   LVHI FMP 6,635,004,390 nav 42.81 | ETF Global 2026-11-27 6,634,693,800 nav 42.81
- `20:08:22`   Pacer Financial              1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   COWZ FMP 19,175,464,789 nav 69.33 | ETF Global 2026-11-27 19,176,678,000 nav 69.33
- `20:08:22`   Putnam Investments           1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   PVAL FMP 15,802,490,154 nav 53.49 | ETF Global 2026-11-27 15,802,497,210 nav 53.49
- `20:08:22`   Alpha Architect              1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   BOXX FMP 14,747,420,000 nav 119.24 | ETF Global 2026-11-27 14,747,603,200 nav 119.24
- `20:08:22`   VictoryShares                1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   VFLO FMP 12,413,269,922 nav 50.57 | ETF Global 2026-11-27 12,413,269,835 nav 50.571457
- `20:08:22`   ALPS                         1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   AMLP FMP 11,844,788,270 nav 49.3 | ETF Global 2026-11-27 11,844,690,806 nav 49.3
- `20:08:22`   DWS                          1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   DBEF FMP 9,259,018,478 nav 54.16 | ETF Global 2026-11-27 9,258,993,954 nav 54.162
- `20:08:22`   GMO                          1 funds: no figure 0, a rounded figure 1, net assets within 1% on 1 (within 0.1% on 0), shares within 0.5% on 1   QLTY FMP 8,700,000,000 nav 42.51 | ETF Global 2026-11-27 8,737,888,392 nav 42.5069
- `20:08:22`   Amplify                      1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   DIVO FMP 7,771,372,832 nav 45.63 | ETF Global 2026-11-27 7,770,789,000 nav 45.63
- `20:08:22`   F/m Investments              1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   TBIL FMP 7,522,990,000 nav 49.84 | ETF Global 2026-11-27 7,523,348,000 nav 49.84
- `20:08:22`   Grayscale Advisors           1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 0), shares within 0.5% on 1   GBTC FMP 7,225,584,293 nav 46.06 | ETF Global 2026-11-25 7,279,838,746 nav 46.403838
- `20:08:22`   Morgan Stanley               1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   EVTR FMP 6,747,674,368 nav 49.11 | ETF Global 2026-11-27 6,747,674,368 nav 49.11
- `20:08:22`   Empowered Funds              1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   SEQ FMP 6,628,542,174 nav 52.42 | ETF Global 2026-11-27 6,629,109,209 nav 52.42
- `20:08:22`   Northern Trust               1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   GUNR FMP 6,588,683,458 nav 50.16 | ETF Global 2026-11-27 6,588,686,805 nav 50.1613
- `20:08:22`   abrdn ETFs Advisors          1 funds: no figure 0, a rounded figure 0, net assets within 1% on 0 (within 0.1% on 0), shares within 0.5% on 1   SGOL FMP 6,176,768,475 nav 34.58 | ETF Global 2026-11-19 6,325,760,000 nav 35.3
- `20:08:22`   BNY Mellon Investment Manage 1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   BKLC FMP 6,269,626,813 nav 46.47 | ETF Global 2026-11-27 6,269,267,700 nav 46.47
- `20:08:22`   John Hancock                 1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   JHMM FMP 6,112,921,547 nav 72.97 | ETF Global 2026-11-27 6,112,921,511 nav 72.968326
- `20:08:22`   Columbia                     1 funds: no figure 0, a rounded figure 0, net assets within 1% on 1 (within 0.1% on 1), shares within 0.5% on 1   RECS FMP 6,060,515,200 nav 43.51 | ETF Global 2026-11-27 6,065,502,124 nav 43.511493
- `20:08:22`   ARK                          1 funds: no figure 0, a rounded figure 0, net assets within 1% on 0 (within 0.1% on 0), shares within 0.5% on 0   ARKK FMP 6,123,000,000 nav 69.54 | ETF Global 2026-11-25 5,483,783,898 nav 67.285692
