# 1. The issuers' lists

**Status:** success  
**Duration:** 47.0s  
**Finished:** 2026-11-30T18:07:32+00:00  

## Data

| failed_checks | funds_read | listed | seconds |
|---|---|---|---|
| 0 | 249 | 1103 | 42 |

## Log
- `18:06:50` funds by family, from FMP's profile file: {'firsttrust': 331, 'globalx': 118, 'innovator': 179, 'kraneshares': 26, 'proshares': 160, 'vaneck': 91, 'vanguard': 116, 'yieldmax': 62}
- `18:06:50`   firsttrust   ['RDVY', 'SDVY', 'BUFR', 'CIBR', 'GRID', 'FDL', 'FVD', 'FTCS', 'AIRR', 'FTSM', 'LMBS', 'FPE', 'FDN', 'TDIV']
- `18:06:50`   globalx      ['PAVE', 'AIQ', 'QYLD', 'COPX', 'SHLD', 'MLPX', 'SIL', 'XYLD', 'URA', 'BOTZ', 'MLPA', 'PFFD', 'CLIP', 'DTCR']
- `18:06:50`   innovator    ['BALT', 'SFLR', 'PJAN', 'DDFD', 'POCT', 'PJUL', 'PDEC', 'PNOV', 'BUFF', 'PAUG', 'PFEB', 'PSEP', 'PAPR', 'ZALT']
- `18:06:50`   kraneshares  ['KWEB', 'KOID', 'KBA', 'KMLM', 'KCSH', 'KRBN', 'KSPY', 'KCCA', 'KEMX', 'KURE', 'AGIX', 'KLIP', 'KWIN', 'KARS']
- `18:06:50`   proshares    ['TQQQ', 'NOBL', 'QLD', 'SSO', 'UPRO', 'REGL', 'BITO', 'SQQQ', 'ISPY', 'SH', 'USD', 'UYG', 'UDOW', 'AGQ']
- `18:06:50`   vaneck       ['SMH', 'GDX', 'MOAT', 'GDXJ', 'HYD', 'EMLC', 'FLTR', 'ANGL', 'OUNZ', 'ITM', 'PFXF', 'NLR', 'BIZD', 'CLOI']
- `18:06:50`   vanguard     ['VTI', 'VOO', 'VXUS', 'BND', 'VUG', 'VEA', 'VTV', 'VO', 'VB', 'VWO', 'VGT', 'BNDX', 'VIG', 'VEU']
- `18:06:50`   yieldmax     ['ULTY', 'NVDY', 'CHPY', 'TSLY', 'MSTY', 'YMAX', 'PLTY', 'DRAY', 'MRNY', 'YMAG', 'CONY', 'GDXY', 'GOOY', 'AMZY']
# 2. The run (in memory): 8 funds an issuer

- `18:07:32` ssga         {"status": "ok", "funds_listed": 188, "asked_now": 8, "read_now": 7, "kept_now": 7, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 7, "requests": 8, "bytes_read": 225861, "errors": {"status 0": 1}, "not_read": ["GLD\u00ae: status 0"], "seconds": 0.9}
- `18:07:32` globalx      {"status": "ok", "funds_listed": 118, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 8, "requests": 8, "bytes_read": 73909, "errors": {}, "not_read": [], "seconds": 0.5}
- `18:07:32` kraneshares  {"status": "ok", "funds_listed": 26, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 8, "requests": 8, "bytes_read": 24331, "errors": {}, "not_read": [], "seconds": 0.6}
- `18:07:32` proshares    {"status": "ok", "funds_listed": 160, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 8, "requests": 8, "bytes_read": 140743, "errors": {}, "not_read": [], "seconds": 0.3}
- `18:07:32` ark          {"status": "ok", "funds_listed": 8, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 7, "requests": 11, "bytes_read": 57746, "errors": {}, "not_read": [], "seconds": 1.3}
- `18:07:32` yieldmax     {"status": "ok", "funds_listed": 62, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 8, "requests": 8, "bytes_read": 40166, "errors": {}, "not_read": [], "seconds": 0.4}
- `18:07:32` innovator    {"status": "ok", "funds_listed": 1, "asked_now": 1, "read_now": 179, "kept_now": 179, "unchanged": 0, "newest_day": "2026-11-30", "funds_on_newest_day": 179, "requests": 1, "bytes_read": 1238859, "errors": {}, "not_read": [], "seconds": 0.6}
- `18:07:32` firsttrust   {"status": "ok", "funds_listed": 331, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 8, "requests": 8, "bytes_read": 3414822, "errors": {}, "not_read": [], "seconds": 1.3}
- `18:07:32` vaneck       {"status": "ok", "funds_listed": 93, "asked_now": 8, "read_now": 8, "kept_now": 8, "unchanged": 0, "newest_day": "2026-11-27", "funds_on_newest_day": 8, "requests": 16, "bytes_read": 72529, "errors": {}, "not_read": [], "seconds": 4.1}
- `18:07:32` vanguard     {"status": "ok", "funds_listed": 116, "asked_now": 8, "read_now": 7, "kept_now": 7, "unchanged": 0, "newest_day": "2026-10-31", "funds_on_newest_day": 7, "requests": 58, "bytes_read": 7182334, "errors": {"a part of the fund only": 1}, "not_read": ["VXUS: a part of the fund only"], "seconds": 27.5}
- `18:07:32` on file after this run (in memory): {"funds": 249, "by_issuer": {"Innovator": 179, "Global X": 8, "KraneShares": 8, "ProShares": 8, "ARK": 8, "YieldMax": 8, "First Trust": 8, "VanEck": 8, "State Street": 7, "Vanguard": 7}, "worth_usd": 6682024335357, "by_what_a_line_is_usd": {"Equity": 6147028933117, "Fixed Income / Treasury": 261026020013, "Fixed Income / Other bonds": 143623670637, "Fixed Income / Agency and mortgage": 61828008043, "Funds": 30282252581, "Options": 19588781974, "Cash": 17226057168, "Other": 1331377033, "Swaps": 59373317, "Futures": 29861472}, "newest_day": "2026-11-30"}
- `18:07:32` ✅ State Street: 188 funds listed, 8 asked, 7 read, newest day 2026-11-27; not read: {'status 0': 1}
- `18:07:32` ✅ Global X: 118 funds listed, 8 asked, 8 read, newest day 2026-11-27; not read: ok
- `18:07:32` ✅ KraneShares: 26 funds listed, 8 asked, 8 read, newest day 2026-11-27; not read: ok
- `18:07:32` ✅ ProShares: 160 funds listed, 8 asked, 8 read, newest day 2026-11-27; not read: ok
- `18:07:32` ✅ ARK: 8 funds listed, 8 asked, 8 read, newest day 2026-11-30; not read: ok
- `18:07:32` ✅ YieldMax: 62 funds listed, 8 asked, 8 read, newest day 2026-11-30; not read: ok
- `18:07:32` ✅ Innovator: 1 funds listed, 1 asked, 179 read, newest day 2026-11-30; not read: ok
- `18:07:32` ✅ First Trust: 331 funds listed, 8 asked, 8 read, newest day 2026-11-27; not read: ok
- `18:07:32` ✅ VanEck: 93 funds listed, 8 asked, 8 read, newest day 2026-11-27; not read: ok
- `18:07:32` ✅ Vanguard: 116 funds listed, 8 asked, 7 read, newest day 2026-10-31; not read: {'a part of the fund only': 1}
# 3. What the files hold

- `18:07:32` ARK ARKK (ARK daily holdings file): as of 2026-11-30, 44 lines worth $5.67bn, weights add to 100.0; net assets None; lines {'Equity': 38, 'Other': 4, 'Swaps': 1, 'Cash': 1}
- `18:07:32`       {"n": "TESLA INC", "w": 13.14, "q": 1861610.0, "mv": 744644000.0, "t": "TSLA", "cls": "Equity"}
- `18:07:32`       {"n": "SPACE EXPLORATION TECHN-CL A", "w": 9.15, "q": 3883368.0, "mv": 518779131.12, "t": "SPCX", "cls": "Equity"}
- `18:07:32`       {"n": "TEMPUS AI INC-CL A", "w": 4.99, "q": 5055908.0, "mv": 282675816.28, "t": "TEM", "cls": "Equity"}
- `18:07:32` ARK ARKW (ARK daily holdings file): as of 2026-10-06, 43 lines worth $2.26bn, weights add to 100.0; net assets None; lines {'Equity': 36, 'Funds': 3, 'Other': 3, 'Cash': 1}
- `18:07:32`       {"n": "TESLA INC", "w": 7.51, "q": 448379.0, "mv": 169814578.67, "t": "TSLA", "cls": "Equity"}
- `18:07:32`       {"n": "SPACE EXPLORATION TECHN-CL A", "w": 4.94, "q": 652774.0, "mv": 111683103.66, "t": "SPCX", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA CORP", "w": 4.39, "q": 415897.0, "mv": 99357793.3, "t": "NVDA", "cls": "Equity"}
- `18:07:32` ARK ARKG (ARK daily holdings file): as of 2026-11-30, 35 lines worth $1.62bn, weights add to 100.0; net assets None; lines {'Equity': 33, 'Other': 1, 'Cash': 1}
- `18:07:32`       {"n": "TWIST BIOSCIENCE CORP", "w": 8.33, "q": 1225211.0, "mv": 134626184.68, "t": "TWST", "cls": "Equity"}
- `18:07:32`       {"n": "TEMPUS AI INC-CL A", "w": 8.12, "q": 2346442.0, "mv": 131189572.22, "t": "TEM", "cls": "Equity"}
- `18:07:32`       {"n": "10X GENOMICS INC-CLASS A", "w": 7.48, "q": 2138426.0, "mv": 120885221.78, "t": "TXG", "cls": "Equity"}
- `18:07:32` First Trust RDVY (First Trust holdings page): as of 2026-11-27, 73 lines worth $25.16bn, weights add to 100.0; net assets None; lines {'Equity': 72, 'Cash': 1}
- `18:07:32`       {"n": "Automatic Data Processing, Inc.", "w": 2.58, "q": 2032375.0, "mv": 649201546.25, "sector": "Industrials", "t": "ADP", "cls": "Equity"}
- `18:07:32`       {"n": "The Travelers Companies, Inc.", "w": 2.54, "q": 1568459.0, "mv": 638817666.11, "sector": "Financials", "t": "TRV", "cls": "Equity"}
- `18:07:32`       {"n": "Veralto Corporation", "w": 2.5, "q": 5228994.0, "mv": 627793019.64, "sector": "Industrials", "t": "VLTO", "cls": "Equity"}
- `18:07:32` First Trust CIBR (First Trust holdings page): as of 2026-11-27, 47 lines worth $17.84bn, weights add to 100.1; net assets None; lines {'Equity': 45, 'Cash': 2}
- `18:07:32`       {"n": "Palo Alto Networks, Inc.", "w": 7.85, "q": 3817560.0, "mv": 1400128305.6, "sector": "Software and Computer Services", "t": "PANW", "cls": "Equity"}
- `18:07:32`       {"n": "CrowdStrike Holdings, Inc. (Class A)", "w": 7.69, "q": 6315045.0, "mv": 1371627774.0, "sector": "Software and Computer Services", "t": "CRWD", "cls": "Equity"}
- `18:07:32`       {"n": "Cisco Systems, Inc.", "w": 7.18, "q": 13202821.0, "mv": 1281201749.84, "sector": "Telecommunications Equipment", "t": "CSCO", "cls": "Equity"}
- `18:07:32` First Trust SDVY (First Trust holdings page): as of 2026-11-27, 173 lines worth $11.18bn, weights add to 100.0; net assets None; lines {'Equity': 172, 'Cash': 1}
- `18:07:32`       {"n": "Interparfums, Inc.", "w": 1.25, "q": 979786.0, "mv": 139707685.74, "sector": "Consumer Discretionary", "t": "IPAR", "cls": "Equity"}
- `18:07:32`       {"n": "Assurant, Inc.", "w": 1.14, "q": 387622.0, "mv": 127209787.96, "sector": "Financials", "t": "AIZ", "cls": "Equity"}
- `18:07:32`       {"n": "Reinsurance Group of America, Incorporated", "w": 1.12, "q": 449897.0, "mv": 125737213.56, "sector": "Financials", "t": "RGA", "cls": "Equity"}
- `18:07:32` Global X PAVE (Global X full holdings file): as of 2026-11-27, 100 lines worth $13.07bn, weights add to 100.0; net assets None; lines {'Equity': 98, 'Cash': 2}
- `18:07:32`       {"n": "FASTENAL CO", "w": 3.85, "q": 9432501.0, "mv": 503789878.41, "px": 53.41, "t": "FAST", "cls": "Equity"}
- `18:07:32`       {"n": "EMERSON ELECTRIC CO", "w": 3.73, "q": 3004272.0, "mv": 487563302.88, "px": 162.29, "t": "EMR", "cls": "Equity"}
- `18:07:32`       {"n": "DEERE & CO", "w": 3.57, "q": 713183.0, "mv": 466592845.92, "px": 654.24, "t": "DE", "cls": "Equity"}
- `18:07:32` Global X AIQ (Global X full holdings file): as of 2026-11-27, 94 lines worth $8.98bn, weights add to 100.0; net assets None; lines {'Equity': 89, 'Cash': 5}
- `18:07:32`       {"n": "PALANTIR TECHNOLOGIES INC-A", "w": 4.32, "q": 2250005.0, "mv": 387383360.85, "px": 172.17, "t": "PLTR", "cls": "Equity"}
- `18:07:32`       {"n": "MICROSOFT CORP", "w": 3.99, "q": 727457.0, "mv": 358527182.45, "px": 492.85, "t": "MSFT", "cls": "Equity"}
- `18:07:32`       {"n": "TESLA INC", "w": 3.87, "q": 868288.0, "mv": 347315200.0, "px": 400.0, "t": "TSLA", "cls": "Equity"}
- `18:07:32` Global X QYLD (Global X full holdings file): as of 2026-11-27, 104 lines worth $7.42bn, weights add to 100.0; net assets None; lines {'Equity': 101, 'Cash': 2, 'Options': 1}
- `18:07:32`       {"n": "APPLE INC", "w": 9.53, "q": 1973729.0, "mv": 707660795.66, "px": 358.54, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "MICROSOFT CORP", "w": 6.67, "q": 1004622.0, "mv": 495127952.7, "px": 492.85, "t": "MSFT", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA CORP", "w": 6.61, "q": 3259960.0, "mv": 490591380.4, "px": 150.49, "t": "NVDA", "cls": "Equity"}
- `18:07:32` Innovator BALT (Innovator holdings file): as of 2026-11-30, 6 lines worth $3.31bn, weights add to 100.0; net assets $3.31bn; lines {'Options': 4, 'Fixed Income / Other bonds': 1, 'Cash': 1}
- `18:07:32`       {"n": "SPY 12/31/2026 1.91 C", "q": 43680.0, "px": 723.89, "mv": 3161951520.0, "w": 95.41, "cls": "Options"}
- `18:07:32`       {"n": "SPY 12/31/2026 762.63 P", "q": 43680.0, "px": 36.59, "mv": 159825120.0, "w": 4.82, "cls": "Options"}
- `18:07:32`       {"n": "US BANK MMDA - USBGFS 9 09/01/2037", "q": 4903456.1, "px": 100.0, "mv": 4903456.1, "w": 0.15, "cls": "Fixed Income", "sub": "Other bonds"}
- `18:07:32` Innovator SFLR (Innovator holdings file): as of 2026-11-30, 188 lines worth $2.08bn, weights add to 100.0; net assets $2.08bn; lines {'Equity': 179, 'Options': 7, 'Fixed Income / Other bonds': 1, 'Cash': 1}
- `18:07:32`       {"n": "Apple Inc", "q": 474788.0, "px": 358.54, "mv": 170230489.52, "w": 8.18, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "Microsoft Corp", "q": 233884.0, "px": 492.85, "mv": 115269729.4, "w": 5.54, "t": "MSFT", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA Corp", "q": 751479.0, "px": 150.49, "mv": 113090074.71, "w": 5.43, "t": "NVDA", "cls": "Equity"}
- `18:07:32` Innovator PJAN (Innovator holdings file): as of 2026-11-30, 6 lines worth $1.37bn, weights add to 100.0; net assets $1.37bn; lines {'Options': 4, 'Fixed Income / Other bonds': 1, 'Cash': 1}
- `18:07:32`       {"n": "SPY 12/31/2026 6.82 C", "q": 18892.0, "px": 719.22, "mv": 1358750424.0, "w": 99.44, "cls": "Options"}
- `18:07:32`       {"n": "SPY 12/31/2026 681.92 P", "q": 18892.0, "px": 6.06, "mv": 11448552.0, "w": 0.84, "cls": "Options"}
- `18:07:32`       {"n": "US BANK MMDA - USBGFS 9 09/01/2037", "q": 3513503.36, "px": 100.0, "mv": 3513503.36, "w": 0.26, "cls": "Fixed Income", "sub": "Other bonds"}
- `18:07:32` KraneShares KWEB (KraneShares holdings file): as of 2026-11-27, 46 lines worth $4.35bn, weights add to 100.0; net assets None; lines {'Equity': 45, 'Cash': 1}
- `18:07:32`       {"n": "PDD HOLDINGS INC", "w": 10.09, "q": 4965321.0, "mv": 439083336.0, "t": "PDD", "cls": "Equity"}
- `18:07:32`       {"n": "TENCENT HOLDINGS LTD", "w": 9.41, "q": 9113775.0, "mv": 409796229.0, "t": "700", "cls": "Equity"}
- `18:07:32`       {"n": "ALIBABA GROUP HOLDING LTD", "w": 8.11, "q": 31291664.0, "mv": 352952574.0, "t": "9988", "cls": "Equity"}
- `18:07:32` KraneShares KMLM (KraneShares holdings file): as of 2026-11-27, 32 lines worth $0.48bn, weights add to 100.0; net assets None; lines {'Futures': 17, 'Cash': 5, 'Fixed Income / Treasury': 5, 'Equity': 5}
- `18:07:32`       {"n": "Cash", "w": 32.74, "q": 157516298.0, "mv": 157516298.0, "cls": "Cash"}
- `18:07:32`       {"n": "B 12/29/26", "w": 17.61, "q": 85000000.0, "mv": 84718237.0, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "B 01/05/27", "w": 17.6, "q": 85000000.0, "mv": 84653625.0, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32` KraneShares KOID (KraneShares holdings file): as of 2026-11-27, 59 lines worth $0.31bn, weights add to 100.0; net assets None; lines {'Equity': 50, 'Cash': 9}
- `18:07:32`       {"n": "UNITREE ROBOTICS (YUSHU TECHNOLOGY CO LTD-A)", "w": 3.76, "q": 95482.0, "mv": 11458758.0, "t": "688836", "cls": "Equity"}
- `18:07:32`       {"n": "RAINBOW ROBOTICS", "w": 2.81, "q": 21608.0, "mv": 8574411.0, "t": "277810", "cls": "Equity"}
- `18:07:32`       {"n": "KELI SENSING TECHNOLOGY NI-A", "w": 2.47, "q": 926100.0, "mv": 7522571.0, "t": "603662", "cls": "Equity"}
- `18:07:32` ProShares TQQQ (ProShares daily holdings file): as of 2026-11-27, 129 lines worth $29.72bn, weights add to 0.0; net assets None; lines {'Equity': 101, 'Fixed Income / Treasury': 15, 'Swaps': 10, 'Other': 1, 'Funds': 1, 'Cash': 1}
- `18:07:32`       {"n": "NASDAQ 100 Index SWAP BNP Paribas", "q": 281319.0, "exp": 7518641308.41, "cls": "Swaps"}
- `18:07:32`       {"n": "NASDAQ 100 Index SWAP Societe Generale", "q": 277772.0, "exp": 7423842803.08, "cls": "Swaps"}
- `18:07:32`       {"n": "NASDAQ 100 Index SWAP Goldman Sachs International", "q": 273976.0, "exp": 7322389426.64, "cls": "Swaps"}
- `18:07:32` ProShares NOBL (ProShares daily holdings file): as of 2026-11-27, 69 lines worth $12.34bn, weights add to 0.0; net assets None; lines {'Equity': 68, 'Cash': 1}
- `18:07:32`       {"n": "PENTAIR PLC", "q": 3232087.0, "mv": 237267506.7, "t": "PNR", "cls": "Equity"}
- `18:07:32`       {"n": "CLOROX COMPANY", "q": 2015419.0, "mv": 224235517.9, "t": "CLX", "cls": "Equity"}
- `18:07:32`       {"n": "ROPER TECHNOLOGIES INC", "q": 429739.0, "mv": 208187058.6, "t": "ROP", "cls": "Equity"}
- `18:07:32` ProShares QLD (ProShares daily holdings file): as of 2026-11-27, 129 lines worth $11.65bn, weights add to 0.0; net assets None; lines {'Equity': 101, 'Fixed Income / Treasury': 13, 'Swaps': 12, 'Other': 1, 'Funds': 1, 'Cash': 1}
- `18:07:32`       {"n": "PowerShares QQQ (QQQ) SWAP Goldman Sachs International", "q": 171131.0, "exp": 1785563740.9, "cls": "Swaps"}
- `18:07:32`       {"n": "NASDAQ 100 E-MINI EQUITY INDEX NQZ6 INDEX", "q": 3119.0, "exp": 1669600700.0, "cls": "Other"}
- `18:07:32`       {"n": "PROSHARES GENIUS MNY MKT ETF", "q": 15800000.0, "mv": 1581896000.0, "t": "IQMM", "cls": "Funds"}
- `18:07:32` State Street SPY (State Street daily holdings workbook): as of 2026-11-27, 505 lines worth $776.06bn, weights add to 99.9; net assets None; lines {'Equity': 504, 'Cash': 1}
- `18:07:32`       {"n": "APPLE INC", "w": 8.302797, "q": 180290453.0, "ccy": "USD", "mv": 64487351039.57, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "MICROSOFT CORP", "w": 5.806938, "q": 91731468.0, "ccy": "USD", "mv": 45102156450.53, "t": "MSFT", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA CORP", "w": 5.778675, "q": 298955516.0, "ccy": "USD", "mv": 44882639340.53, "t": "NVDA", "cls": "Equity"}
- `18:07:32` State Street SPYM (State Street daily holdings workbook): as of 2026-11-27, 508 lines worth $181.78bn, weights add to 99.9; net assets None; lines {'Equity': 505, 'Cash': 2, 'Futures': 1}
- `18:07:32`       {"n": "APPLE INC", "w": 8.308734, "q": 42179635.0, "ccy": "USD", "mv": 15119881012.0, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "MICROSOFT CORP", "w": 5.811164, "q": 21461196.0, "ccy": "USD", "mv": 10574909272.73, "t": "MSFT", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA CORP", "w": 5.782863, "q": 69942446.0, "ccy": "USD", "mv": 10523408315.72, "t": "NVDA", "cls": "Equity"}
- `18:07:32` State Street XLK (State Street daily holdings workbook): as of 2026-11-27, 79 lines worth $108.63bn, weights add to 100.0; net assets None; lines {'Equity': 77, 'Cash': 2}
- `18:07:32`       {"n": "APPLE INC", "w": 17.833486, "q": 54060910.0, "ccy": "USD", "mv": 19380145007.11, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "MICROSOFT CORP", "w": 12.47275, "q": 27506299.0, "ccy": "USD", "mv": 13554484167.45, "t": "MSFT", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA CORP", "w": 12.412012, "q": 89643596.0, "ccy": "USD", "mv": 13488478494.33, "t": "NVDA", "cls": "Equity"}
- `18:07:32` VanEck ANGL (VanEck holdings workbook): as of 2026-11-27, 132 lines worth $2.72bn, weights add to 99.5; net assets None; lines {'Fixed Income / Other bonds': 131, 'Cash': 1}
- `18:07:32`       {"n": "Nissan Motor Co Ltd", "w": 3.76, "mv": 102866812.59, "cpn": 4.81, "sector": "Bond", "ccy": "USD", "mat": "2030-09-17", "cls": "Fixed Income", "sub": "Other bonds"}
- `18:07:32`       {"n": "Vodafone Group Plc", "w": 3.48, "mv": 95305476.6, "cpn": 7.0, "sector": "Bond", "ccy": "USD", "mat": "2079-04-04", "cls": "Fixed Income", "sub": "Other bonds"}
- `18:07:32`       {"n": "Entegris Inc", "w": 2.67, "mv": 73104662.57, "cpn": 4.75, "sector": "Bond", "ccy": "USD", "mat": "2029-04-15", "cls": "Fixed Income", "sub": "Other bonds"}
- `18:07:32` VanEck BIZD (VanEck holdings workbook): as of 2026-11-27, 35 lines worth $1.47bn, weights add to 98.7; net assets None; lines {'Equity': 27, 'Funds': 3, 'Fixed Income / Treasury': 2, 'Swaps': 2, 'Cash': 1}
- `18:07:32`       {"n": "United States Treasury Bill", "w": 18.35, "q": 277806000.0, "mv": 273345669.1, "sector": "Bond", "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "United States Treasury Bill", "w": 18.15, "q": 271767000.0, "mv": 270380591.52, "sector": "Bond", "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "Ares Capital Corp", "w": 14.16, "q": 11034581.0, "mv": 210870842.91, "sector": "Stock", "t": "ARCC", "cls": "Equity"}
- `18:07:32` VanEck BBH (VanEck holdings workbook): as of 2026-11-27, 26 lines worth $0.54bn, weights add to 100.0; net assets None; lines {'Equity': 25, 'Cash': 1}
- `18:07:32`       {"n": "Amgen Inc", "w": 16.71, "q": 191415.0, "mv": 90746023.2, "sector": "Stock", "t": "AMGN", "cls": "Equity"}
- `18:07:32`       {"n": "Gilead Sciences Inc", "w": 14.74, "q": 452117.0, "mv": 80024709.0, "sector": "Stock", "t": "GILD", "cls": "Equity"}
- `18:07:32`       {"n": "Regeneron Pharmaceuticals Inc", "w": 8.01, "q": 43825.0, "mv": 43480535.5, "sector": "Stock", "t": "REGN", "cls": "Equity"}
- `18:07:32` Vanguard VTI (Vanguard holdings service (month-end)): as of 2026-10-31, 3477 lines worth $1822.26bn, weights add to 98.2; net assets None; lines {'Equity': 3475, 'Cash': 2}
- `18:07:32`       {"n": "Apple Inc.", "w": 6.91, "mv": 126040566314.52, "q": 365727204.0, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA Corp.", "w": 6.43, "mv": 117410478159.04, "q": 573741586.0, "t": "NVDA", "cls": "Equity"}
- `18:07:32`       {"n": "Microsoft Corp.", "w": 5.32, "mv": 97119711074.7, "q": 186085170.0, "t": "MSFT", "cls": "Equity"}
- `18:07:32` Vanguard VOO (Vanguard holdings service (month-end)): as of 2026-10-31, 505 lines worth $1734.92bn, weights add to 100.0; net assets None; lines {'Equity': 503, 'Cash': 2}
- `18:07:32`       {"n": "Apple Inc.", "w": 7.7, "mv": 133654593389.46, "q": 387820542.0, "t": "AAPL", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA Corp.", "w": 7.58, "mv": 131600624425.12, "q": 643083583.0, "t": "NVDA", "cls": "Equity"}
- `18:07:32`       {"n": "Microsoft Corp.", "w": 5.93, "mv": 102985482094.47, "q": 197324217.0, "t": "MSFT", "cls": "Equity"}
- `18:07:32` Vanguard BND (Vanguard holdings service (month-end)): as of 2026-10-31, 10084 lines worth $400.59bn, weights add to 87.0; net assets None; lines {'Fixed Income / Other bonds': 9147, 'Fixed Income / Agency and mortgage': 499, 'Fixed Income / Treasury': 299, 'Cash': 139}
- `18:07:32`       {"n": "Federal National Mortgage Assn.", "w": 1.33, "mv": 5309376278.53, "q": 6637050857.0, "cpn": 2.0, "mat": "2056-12-01", "cls": "Fixed Income", "sub": "Agency and mortgage"}
- `18:07:32`       {"n": "Federal Home Loan Mortgage Corp.", "w": 1.25, "mv": 5016332138.4, "q": 5102386808.0, "cpn": 5.5, "mat": "2056-11-01", "cls": "Fixed Income", "sub": "Agency and mortgage"}
- `18:07:32`       {"n": "Vanguard Market Liquidity Fund", "w": 1.06, "mv": 4241296565.93, "q": 4241296566.0, "cls": "Cash"}
- `18:07:32` YieldMax CHPY (YieldMax holdings file): as of 2026-11-30, 87 lines worth $1.03bn, weights add to 100.1; net assets $1.03bn; lines {'Options': 58, 'Equity': 28, 'Cash': 1}
- `18:07:32`       {"n": "Advanced Micro Devices Inc", "q": 146550.0, "px": 424.54, "mv": 62216337.0, "w": 6.03, "t": "AMD", "cls": "Equity"}
- `18:07:32`       {"n": "Broadcom Inc", "q": 197401.0, "px": 312.34, "mv": 61656228.34, "w": 5.97, "t": "AVGO", "cls": "Equity"}
- `18:07:32`       {"n": "NVIDIA Corp", "q": 399382.0, "px": 150.49, "mv": 60102997.18, "w": 5.82, "t": "NVDA", "cls": "Equity"}
- `18:07:32` YieldMax NVDY (YieldMax holdings file): as of 2026-11-30, 15 lines worth $0.86bn, weights add to 100.0; net assets $0.86bn; lines {'Options': 8, 'Fixed Income / Treasury': 5, 'Cash': 2}
- `18:07:32`       {"n": "United States Treasury Note/Bond 3.375% 09/15/2027", "q": 260100000.0, "px": 99.091221, "mv": 257736265.82, "w": 30.03, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "United States Treasury Bill 02/18/2027", "q": 249246000.0, "px": 99.084, "mv": 246962906.64, "w": 28.77, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "United States Treasury Bill 07/08/2027", "q": 250369000.0, "px": 97.419176, "mv": 243907416.76, "w": 28.42, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32` YieldMax TSLY (YieldMax holdings file): as of 2026-11-30, 19 lines worth $0.60bn, weights add to 100.1; net assets $0.60bn; lines {'Options': 12, 'Fixed Income / Treasury': 5, 'Cash': 2}
- `18:07:32`       {"n": "United States Treasury Note/Bond 2.375% 05/15/2027", "q": 163076000.0, "px": 99.089921, "mv": 161591879.57, "w": 26.88, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "United States Treasury Note/Bond 3.375% 09/15/2027", "q": 126308000.0, "px": 99.091221, "mv": 125160139.42, "w": 20.82, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32`       {"n": "United States Treasury Bill 07/08/2027", "q": 113321000.0, "px": 97.419176, "mv": 110396384.43, "w": 18.36, "cls": "Fixed Income", "sub": "Treasury"}
- `18:07:32` what the lines are, all funds read: {'Equity': (21799, 6147.0), 'Fixed Income / Other bonds': (9736, 143.6), 'Options': (962, 19.6), 'Fixed Income / Agency and mortgage': (499, 61.8), 'Fixed Income / Treasury': (457, 261.0), 'Cash': (454, 17.2), 'Funds': (128, 30.3), 'Swaps': (66, 0.1), 'Other': (34, 1.3), 'Futures': (24, 0.0)}
- `18:07:32` ✅ the files hold every asset class: 21799 stock lines, 10692 bond lines, 454 cash lines, 66 swaps, 962 options, 24 futures
- `18:07:32` ✅ lines the readers could not name: 34 of 34159
- `18:07:32` lines called Other, ARK             15 lines, $0.68bn: ['OPENAI GROUP PBC SERIES C (ARKF)', 'KALSHI INC. (ARKF)', 'ANTHROPIC PBC-CL A (ARKF)', 'BRERA HOLDINGS PLC WTS (ARKF)', 'ANTHROPIC PBC-CL A (ARKG)', 'OPENAI GROUP PBC SERIES C (ARKK)', 'ANTHROPIC PBC-CL A (ARKK)', 'KALSHI INC. (ARKK)', 'BRERA HOLDINGS PLC WTS (ARKK)']
- `18:07:32` lines called Other, First Trust      1 lines, $0.48bn: ['National Grid Plc (GRID)']
- `18:07:32` lines called Other, Global X         1 lines, $0.15bn: ['INDUSTRIAS PENOLES SAB DE CV (SIL)']
- `18:07:32` lines called Other, KraneShares      4 lines, $0.03bn: ['KANGMEI PHARMA - RIGHTS O (KBA)', 'CANADIAN IMPERIAL BANK OF COMMERCE Float 06/28/27 (KCSH)', 'JOHN DEERE CAPITAL CORP MTN Float 01/05/27 (KCSH)', 'S&P CARBON CREDIT EUA TOTAL RETURN INDEX (KRBN)']
- `18:07:32` lines called Other, ProShares        3 lines, $0.00bn: ['NASDAQ 100 E-MINI EQUITY INDEX NQZ6 INDEX (TQQQ)', 'NASDAQ 100 E-MINI EQUITY INDEX NQZ6 INDEX (QLD)', 'NASDAQ 100 E-MINI EQUITY INDEX NQZ6 INDEX (SQQQ)']
- `18:07:32` lines called Other, Innovator       10 lines, $-0.00bn: ['AMZN (ACEI)', 'Worst of SPY QQQ IWM 2030 (ACII)', 'Worst of SPY QQQ IWM 2028 (ACII)', 'Worst of SPY QQQ IWM 2029 (ACII)', 'TPG Inc (BFRZ)', 'Agree Realty Corp (EPRF)', 'Esperion Therapeutics Inc (KBFR)', 'INVESTINDUSTRIAL ADVISOR-CVR (RFLR)', 'TPG Inc (SPUT)']
- `18:07:32` funds whose file is older than their issuer's newest: [('2026-10-06', 'ARKW', 'ARK')]
- `18:07:32` ✅ no identifier column and no identifier-shaped word in any row (0 found)
- `18:07:32` ✅ 240 of 249 funds' weights add to about 100
# 4. A whole run

- `18:07:32` this run: 73 funds asked of 1103 listed, 134 requests, 12.5 MB, 42 s; by issuer seconds {'ssga': 0.9, 'globalx': 0.5, 'kraneshares': 0.6, 'proshares': 0.3, 'ark': 1.3, 'yieldmax': 0.4, 'innovator': 0.6, 'firsttrust': 1.3, 'vaneck': 4.1, 'vanguard': 27.5}
- `18:07:32` a whole run without Vanguard, at this pace: about 143 s for 987 funds, about 188 MB
- `18:07:32` ✅ a whole day's run fits in the function's time (about 143 s of 900)
