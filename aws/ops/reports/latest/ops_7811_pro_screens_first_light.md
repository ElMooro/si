# ops 7811 - cross-asset returns, currency matrix, index movers, corporate events: first light

**Status:** failure  
**Duration:** 52.9s  
**Finished:** 2026-12-13T23:17:29+00:00  

## Data

| status |
|---|
| RED |

## Log
## justhodl-asset-returns: deployed

- `23:16:37` code of 2026-12-13T22:56:53; 1024 MB, 600 s
- `23:16:37` ✅ deployed code is the repository's
- `23:16:37` ✅ schedule justhodl-asset-returns-daily: cron(23 22 * * ? *) ENABLED
## justhodl-asset-returns: run by hand

- `23:16:53` ✅ run finished in 15 s
- `23:16:53` state: {"engine": "justhodl-asset-returns", "version": "1.0.0", "at": "2026-12-13T23:16:38Z", "seconds": 14.3, "symbols": 89, "served": 89, "missing": [], "as_of": "2026-12-13", "fx_as_of": "2026-12-13"}
- `23:16:53` bank notes: {"SPY": "fmp (first fill)", "^GSPC": "fmp (first fill)", "QQQ": "fmp (first fill)", "^IXIC": "fmp (first fill)", "DIA": "fmp (first fill)", "^DJI": "fmp (first fill)", "IWM": "fmp (first fill)", "^RUT": "fmp (first fill)", "IJH": "fmp (first fill)", "RSP": "fmp (first fill)", "IWF": "fmp (first fill)", "IWD": "fmp (first fill)", "MTUM": "fmp (first fill)", "QUAL": "fmp (first fill)", "USMV": "fmp (first fill)", "VLUE": "fmp (first fill)", "XLK": "fmp (first fill)", "XLC": "fmp (first fill)", "XLY": "fmp (first fill)", "XLF": "fmp (first fill)", "XLV": "fmp (first fill)", "XLI": "fmp (first fill)", "XLP": "fmp (first fill)", "XLE": "fmp (first fill)", "XLB": "fmp (first fill)", "XLU": "fmp (first fill)", "XLRE": "fmp (first fill)", "ACWI": "fmp (first fill)", "EFA": "fmp (first fill)", "VGK": "fmp (first fill)", "EWJ": "fmp (first fill)", "EEM": "fmp (first fill)", "FXI": "fmp (first fill)", "BIL": "fmp (first fill)", "SHY": "fmp (first fill)", "IEF": "fmp (first fill)", "TLT": "fmp (first fill)", "TIP": "fmp (first fill)", "AGG": "fmp (first fill)", "LQD": "fmp (first fill)", "HYG": "fmp (first fill)", "EMB": "fmp (first fill)", "GLD": "fmp (first fill)", "GCUSD": "fmp (first fill)", "SLV": "fmp (first fill)", "SIUSD": "fmp (first fill)", "CPER": "fmp (first fill)", "HGUSD": "fmp (first fill)", "USO": "fmp (first fill)", "CLUSD": "fmp (first fill)", "UNG": "fmp (first fill)", "DBC": "fmp (first fill)", "VNQ": "fmp (first fill)", "UUP": "fmp (first fill)", "DX-Y.NYB": "fmp (first fill)", "BTCUSD": "fmp (first fill)", "ETHUSD": "fmp (first fill)", "^VIX": "fmp (first fill)", "EURUSD": "fmp (first fill)", "USDJPY": "fmp (first fill)", "GBPUSD": "fmp (first fill)", "USDCHF": "fmp (first fill)", "USDCAD": "fmp (first fill)", "AUDUSD": "fmp (first fill)", "NZDUSD": "fmp (first fill)", "USDSEK": "fmp (first fill)", "USDNOK": "fmp (first fill)", "USDDKK": "fmp (first fill)", "USDCNY": "fmp (first fill)", "USDHKD": "fmp (first fill)", "USDSGD": "fmp (first fill)", "USDKRW": "fmp (first fill)", "USDTWD": "fmp (first fill)", "USDINR": "fmp (first fill)", "USDIDR": "fmp (first fill)", "USDTHB": "fmp (first fill)", "USDMYR": "fmp (first fill)", "USDPHP": "fmp (first fill)", "USDMXN": "fmp (first fill)", "USDBRL": "fmp (first fill)", "USDCLP": "fmp (first fill)", "USDCOP": "fmp (first fill)", "USDZAR": "fmp (first fill)", "USDTRY": "fmp (first fill)", "USDPLN": "fmp (first fill)", "USDHUF": "fmp (first fill)", "USDCZK": "fmp (first fill)", "USDILS": "fmp (first fill)", 
- `23:16:53` bases: {"SPY": "total return", "^GSPC": "price", "QQQ": "total return", "^IXIC": "price", "DIA": "total return", "^DJI": "price", "IWM": "total return", "^RUT": "price", "IJH": "total return", "RSP": "total return", "IWF": "total return", "IWD": "total return", "MTUM": "total return", "QUAL": "total return", "USMV": "total return", "VLUE": "total return", "XLK": "total return", "XLC": "total return", "XLY": "total return", "XLF": "total return", "XLV": "total return", "XLI": "total return", "XLP": "total return", "XLE": "total return", "XLB": "total return", "XLU": "total return", "XLRE": "total return", "ACWI": "total return", "EFA": "total return", "VGK": "total return", "EWJ": "total return", "EEM": "total return", "FXI": "total return", "BIL": "total return", "SHY": "total return", "IEF": "total return", "TLT": "total return", "TIP": "total return", "AGG": "total return", "LQD": "total return", "HYG": "total return", "EMB": "total return", "GLD": "total return", "GCUSD": "price", "SLV": "total return", "SIUSD": "price", "CPER": "total return", "HGUSD": "price", "USO": "total return", "CLUSD": "price", "UNG": "total return", "DBC": "total return", "VNQ": "total return", "UUP": "total return", "DX-Y.NYB": "price", "BTCUSD": "price", "ETHUSD": "price", "^VIX": "price", "EURUSD": "price", "USDJPY": "price", "GBPUSD": "price", "USDCHF": "price", "USDCAD": "price", "AUDUSD": "price", "NZDUSD": "price", "USDSEK": "price", "USDNOK": "price", "USDDKK": "price", "USDCNY": "price", "USDHKD": "price", "USDSGD": "price", "USDKRW": "price", "USDTWD": "price", "USDINR": "price", "USDIDR": "price", "USDTHB": "price", "USDMYR": "price", "USDPHP": "price", "USDMXN": "price", "USDBRL": "price", "USDCLP": "price", "USDCOP": "price", "USDZAR": "price", "USDTRY": "price", "USDPLN": "price", "USDHUF": "price", "USDCZK": "price", "USDILS": "price", "XAUUSD": "price"}
- `23:16:53` ✅ every symbol served (missing: [])
- `23:16:53` ✅ the bank has files
- `23:16:53` ✅ the bank is private
- `23:16:54` ✅ data/asset-returns.json public (76097 bytes)
- `23:16:54` ✅ asset history public
- `23:16:54` ✅ S&P 500 first; 51 assets, closes to 2026-12-13
- `23:16:54`   SPY       S&P 500                            total return from 1993-01-29 last 2026-12-11 705.29 | 1d 0.25 1m -7.18 ytd 4.24 1y 3.45 10y 13.81 | high -9.47 vs200 -3.81 vol 15.4 carried to 1993-01-28 with ^GSPC
- `23:16:54`   USO       Crude oil (fund)                   total return from 2006-04-10 last 2026-12-11 128.87 | 1d -5.47 1m -8.91 ytd 86.34 1y 86.09 10y 3.48 | high -23.98 vs200 -3.33 vol 51.7
- `23:16:54`   ^VIX      VIX (volatility index level)       price        from 1990-01-02 last 2026-12-11 23.25 | 1d -11.36 1m 32.93 ytd 55.52 1y 56.57 10y 7.06 | high -35.22 vs200 22.79 vol 143.2
- `23:16:54`   CLUSD     Crude oil (front future)           price        from 2000-08-23 last 2026-12-11 77.2 | 1d -5.75 1m -10.78 ytd 34.45 1y 34.03 10y 4.13 | high -33.21 vs200 -13.99 vol 65.8
- `23:16:54`   VLUE      Value factor                       total return from 2013-04-18 last 2026-12-11 180.08 | 1d 0.85 1m -6.4 ytd 33.37 1y 32.38 10y 12.49 | high -11.96 vs200 -1.61 vol 23.0
- `23:16:54`   XLE       Energy                             total return from 1998-12-22 last 2026-12-11 58.82 | 1d -4.81 1m -7.18 ytd 34.17 1y 31.62 10y 8.71 | high -16.0 vs200 -1.67 vol 24.0
- `23:16:54`   DBC       Commodity basket                   total return from 2006-02-03 last 2026-12-11 28.73 | 1d -1.98 1m -6.84 ytd 28.49 1y 28.49 10y 8.1 | high -15.75 vs200 -4.57 vol 21.6
- `23:16:54`   XLV       Health care                        total return from 1998-12-22 last 2026-12-11 179.46 | 1d -0.1 1m -5.02 ytd 17.37 1y 18.81 10y 11.91 | high -5.38 vs200 10.81 vol 17.3
- `23:16:54`   IWD       Russell 1000 value                 total return from 2000-05-26 last 2026-12-11 248.58 | 1d -0.5 1m -5.77 ytd 19.43 1y 18.6 10y 10.45 | high -6.3 vs200 2.52 vol 12.1
- `23:16:54`   XLP       Consumer staples                   total return from 1998-12-22 last 2026-12-11 89.28 | 1d -0.7 1m -2.37 ytd 17.13 1y 16.4 10y 8.41 | high -3.67 vs200 5.55 vol 15.9
- `23:16:54`   XLB       Materials                          total return from 1998-12-22 last 2026-12-11 49.86 | 1d 0.22 1m -5.96 ytd 11.37 1y 12.53 10y 8.98 | high -7.5 vs200 -1.97 vol 19.1
- `23:16:54`   UUP       US dollar (fund)                   total return from 2007-02-20 last 2026-12-11 30.17 | 1d -0.33 1m 2.79 ytd 11.62 1y 11.78 10y 3.25 | high -0.33 vs200 6.59 vol 5.7 carried to 2007-02-16 with DX-Y.NYB
- `23:16:54`   RSP       S&P 500 equal weight               total return from 2003-05-01 last 2026-12-11 211.91 | 1d -0.16 1m -4.82 ytd 11.95 1y 10.57 10y 11.0 | high -5.11 vs200 1.26 vol 12.7
- `23:16:54`   XLRE      Real estate                        total return from 2015-10-08 last 2026-12-11 43.57 | 1d 0.46 1m -2.29 ytd 10.56 1y 10.56 10y 7.1 | high -4.51 vs200 0.95 vol 14.9
- `23:16:54`   VNQ       US real estate (REITs)             total return from 2004-09-29 last 2026-12-11 94.86 | 1d 0.46 1m -2.23 ytd 10.24 1y 9.93 10y 5.44 | high -5.23 vs200 0.83 vol 14.5
- `23:16:54`   QUAL      Quality factor                     total return from 2013-07-18 last 2026-12-11 52.56 | 1d 0.32 1m -6.79 ytd 8.44 1y 8.51 10y 14.06 | high -7.68 vs200 -1.27 vol 14.1
- `23:16:54`   EWJ       Japan                              total return from 1996-03-18 last 2026-12-11 87.23 | 1d 0.14 1m -5.31 ytd 8.63 1y 8.02 10y 7.59 | high -12.17 vs200 -4.92 vol 23.0
- `23:16:54`   USMV      Minimum volatility                 total return from 2011-10-20 last 2026-12-11 100.19 | 1d -0.41 1m -3.92 ytd 7.52 1y 7.42 10y 10.2 | high -4.12 vs200 2.62 vol 10.0
- `23:16:54`   DX-Y.NYB  US dollar index                    price        from 1990-01-01 last 2026-12-13 105.478 | 1d -0.03 1m 2.0 ytd 7.32 1y 7.19 10y 0.43 | high -0.18 vs200 4.63 vol 5.1
- `23:16:54`   EEM       Emerging markets                   total return from 2003-04-14 last 2026-12-11 57.3 | 1d 0.53 1m -7.64 ytd 5.27 1y 6.47 10y 7.03 | high -19.53 vs200 -9.89 vol 29.0
- `23:16:54`   XLK       Technology                         total return from 1998-12-22 last 2026-12-11 156.07 | 1d 1.21 1m -10.49 ytd 8.8 1y 6.01 10y 21.66 | high -22.74 vs200 -9.48 vol 31.9
- `23:16:54`   IJH       S&P 400 mid caps                   total return from 2000-05-26 last 2026-12-11 70.76 | 1d 0.08 1m -5.31 ytd 8.08 1y 5.33 10y 9.25 | high -9.77 vs200 -3.16 vol 16.4
- `23:16:54`   EFA       Developed markets outside the US   total return from 2001-08-17 last 2026-12-11 98.44 | 1d -0.06 1m -5.94 ytd 4.14 1y 4.96 10y 8.45 | high -9.53 vs200 -4.0 vol 17.2
- `23:16:54`   XLI       Industrials                        total return from 1998-12-22 last 2026-12-11 163.53 | 1d 0.66 1m -4.35 ytd 6.26 1y 4.85 10y 11.72 | high -12.09 vs200 -5.04 vol 19.5
- `23:16:54`   VGK       Europe                             total return from 2005-03-10 last 2026-12-11 84.14 | 1d -0.04 1m -5.95 ytd 2.74 1y 4.19 10y 9.19 | high -9.49 vs200 -3.31 vol 17.1
- `23:16:54`   ACWI      World stocks (all countries)       total return from 2008-03-28 last 2026-12-11 146.69 | 1d 0.16 1m -6.82 ytd 4.35 1y 4.02 10y 11.34 | high -9.72 vs200 -4.47 vol 16.3
- `23:16:54`   BIL       Treasury bills (cash)              total return from 2007-05-30 last 2026-12-11 91.51 | 1d 0.03 1m 0.34 ytd 3.49 1y 3.69 10y 2.38 | high 0.0 vs200 1.47 vol 0.2
- `23:16:54`   IWM       Russell 2000 (small caps)          total return from 2000-05-26 last 2026-12-11 263.25 | 1d -0.33 1m -7.01 ytd 7.66 1y 3.15 10y 7.99 | high -13.49 vs200 -5.75 vol 19.1 carried to 2000-05-25 with ^RUT
- `23:16:54`   QQQ       Nasdaq 100                         total return from 1999-03-10 last 2026-12-11 640.57 | 1d 1.26 1m -7.21 ytd 4.63 1y 2.88 10y 19.1 | high -15.68 vs200 -6.52 vol 24.0 carried to 1999-03-09 with ^IXIC
- `23:16:54`   MTUM      Momentum factor                    total return from 2013-04-18 last 2026-12-11 63.92 | 1d -0.25 1m -7.71 ytd 3.16 1y 1.95 10y 14.75 | high -25.8 vs200 -11.92 vol 31.8
- `23:16:54`   DIA       Dow Jones Industrials              total return from 1998-01-20 last 2026-12-11 490.21 | 1d -0.28 1m -6.42 ytd 3.26 1y 1.94 10y 11.61 | high -9.29 vs200 -3.07 vol 14.4 carried to 1998-01-16 with ^DJI
- `23:16:54`   SHY       Treasuries 1-3 years               total return from 2002-07-30 last 2026-12-11 81.43 | 1d 0.14 1m 0.46 ytd 1.6 1y 1.86 10y 1.79 | high 0.0 vs200 0.9 vol 1.5
- `23:16:54`   XLF       Financials                         total return from 1998-12-22 last 2026-12-11 54.31 | 1d -0.66 1m -7.37 ytd 0.39 1y 0.56 10y 10.63 | high -8.26 vs200 0.46 vol 15.7
- `23:16:54`   HYG       High-yield corporates              total return from 2007-04-11 last 2026-12-11 76.12 | 1d 0.22 1m -1.08 ytd -0.29 1y 0.08 10y 4.12 | high -2.81 vs200 -1.17 vol 4.0
- `23:16:54`   AGG       US bond market                     total return from 2003-09-29 last 2026-12-11 96.19 | 1d 0.1 1m 0.72 ytd -0.02 1y 0.07 10y 1.75 | high -1.85 vs200 0.25 vol 4.3
- `23:16:54`   XLU       Utilities                          total return from 1998-12-22 last 2026-12-11 41.81 | 1d -2.5 1m -4.59 ytd -0.02 1y -0.1 10y 9.1 | high -10.59 vs200 -4.59 vol 15.9
- `23:16:54`   TIP       Inflation-protected Treasuries     total return from 2003-12-05 last 2026-12-11 104.9 | 1d -0.05 1m 0.37 ytd -0.44 1y -0.58 10y 2.43 | high -2.26 vs200 -0.85 vol 3.7
- `23:16:54`   IEF       Treasuries 7-10 years              total return from 2002-07-30 last 2026-12-11 91.73 | 1d 0.23 1m 1.2 ytd -1.05 1y -1.03 10y 1.1 | high -3.22 vs200 0.17 vol 5.3
- `23:16:54`   EMB       Emerging-market dollar bonds       total return from 2007-12-19 last 2026-12-11 90.09 | 1d -0.07 1m -1.67 ytd -1.75 1y -1.38 10y 2.9 | high -4.39 vs200 -2.12 vol 6.3
- `23:16:54`   LQD       Investment-grade corporates        total return from 2002-07-30 last 2026-12-11 103.79 | 1d 0.04 1m 0.26 ytd -1.64 1y -1.83 10y 2.5 | high -3.34 vs200 -0.72 vol 5.7
- `23:16:54`   TLT       Treasuries 20+ years               total return from 2002-07-30 last 2026-12-11 81.78 | 1d 0.28 1m 1.46 ytd -2.11 1y -2.86 10y -0.71 | high -6.41 vs200 -0.2 vol 10.0
- `23:16:54`   XLY       Consumer discretionary             total return from 1998-12-22 last 2026-12-11 115.27 | 1d 0.8 1m -4.73 ytd -2.87 1y -3.29 10y 11.72 | high -6.85 vs200 0.1 vol 20.5
- `23:16:54`   CPER      Copper                             total return from 2011-11-15 last 2026-12-11 32.49 | 1d -0.76 1m -13.89 ytd -7.07 1y -3.33 10y 6.51 | high -21.58 vs200 -13.88 vol 29.4 carried to 2011-11-14 with HGUSD
- `23:16:54`   XLC       Communication services             total return from 2018-06-19 last 2026-12-11 110.98 | 1d 1.32 1m 2.19 ytd -4.87 1y -3.82 10y None | high -6.74 vs200 -0.12 vol 18.1
- `23:16:54`   IWF       Russell 1000 growth                total return from 2000-05-26 last 2026-12-11 106.77 | 1d 1.17 1m -8.45 ytd -9.52 1y -10.5 10y 15.85 | high -17.35 vs200 -10.13 vol 22.7
- `23:16:54`   GLD       Gold                               total return from 2004-11-18 last 2026-12-11 340.79 | 1d 0.78 1m -6.68 ytd -14.01 1y -13.34 10y 11.93 | high -31.28 vs200 -14.15 vol 30.3 carried to 2004-11-17 with GCUSD
- `23:16:54`   UNG       Natural gas (fund)                 total return from 2007-04-18 last 2026-12-11 11.26 | 1d -0.44 1m 10.18 ytd -8.16 1y -13.91 10y -22.85 | high -33.37 vs200 4.28 vol 59.8
- `23:16:54`   FXI       China large caps                   total return from 2004-10-08 last 2026-12-11 31.46 | 1d 1.81 1m -7.25 ytd -17.23 1y -18.24 10y 0.72 | high -22.28 vs200 -9.11 vol 19.5
- `23:16:54`   SLV       Silver                             total return from 2006-04-28 last 2026-12-11 39.32 | 1d 0.13 1m -15.71 ytd -38.96 1y -31.76 10y 9.43 | high -62.77 vs200 -32.98 vol 67.2 carried to 2006-04-27 with SIUSD
- `23:16:54`   BTCUSD    Bitcoin                            price        from 2009-10-05 last 2026-12-13 47856.27 | 1d 0.55 1m -29.85 ytd -45.31 1y -46.98 10y 51.01 | high -50.64 vs200 -31.34 vol 38.7
- `23:16:54`   ETHUSD    Ether                              price        from 2015-08-07 last 2026-12-13 1476.46 | 1d 1.31 1m -23.4 ytd -50.23 1y -52.61 10y 67.67 | high -55.99 vs200 -28.19 vol 46.5
- `23:16:54`   quilt SPY    carried 1993: 1996 22.49 2008 -36.8 2022 -18.18 2025 17.72 ann {'since': '1995', 'pct': 10.07}
- `23:16:54`   quilt QQQ    carried 1999: 1996 22.71 2008 -41.74 2022 -32.58 2025 20.77 ann {'since': '1995', 'pct': 12.07}
- `23:16:54`   quilt IWM    carried 2000: 1996 14.76 2008 -34.15 2022 -20.48 2025 12.66 ann {'since': '1995', 'pct': 8.27}
- `23:16:54`   quilt EFA    carried None: 1996 None 2008 -41.02 2022 -14.4 2025 31.55 ann None
- `23:16:54`   quilt EEM    carried None: 1996 None 2008 -48.88 2022 -20.54 2025 34.0 ann None
- `23:16:54`   quilt EWJ    carried None: 1996 None 2008 -26.96 2022 -17.72 2025 25.82 ann None
- `23:16:54`   quilt TLT    carried None: 1996 None 2008 33.94 2022 -31.24 2025 4.26 ann None
- `23:16:54`   quilt IEF    carried None: 1996 None 2008 17.91 2022 -15.16 2025 8.03 ann None
- `23:16:54`   quilt LQD    carried None: 1996 None 2008 2.42 2022 -17.92 2025 7.89 ann None
- `23:16:54`   quilt HYG    carried None: 1996 None 2008 -17.56 2022 -10.99 2025 8.59 ann None
- `23:16:54`   quilt TIP    carried None: 1996 None 2008 -0.54 2022 -12.26 2025 6.76 ann None
- `23:16:54`   quilt GLD    carried 2004: 1996 -4.87 2008 4.92 2022 -0.77 2025 63.68 ann {'since': '1995', 'pct': 7.26}
- `23:16:54`   quilt SLV    carried 2006: 1996 -8.01 2008 -23.81 2022 2.37 2025 144.66 ann {'since': '1995', 'pct': 6.7}
- `23:16:54`   quilt CPER   carried 2011: 1996 -16.84 2008 -53.63 2022 -15.14 2025 38.95 ann {'since': '1995', 'pct': 4.36}
- `23:16:54`   quilt CLUSD  carried None: 1996 None 2008 -53.53 2022 6.71 2025 -19.94 ann None
- `23:16:54`   quilt DBC    carried None: 1996 None 2008 -31.82 2022 19.35 2025 8.07 ann None
- `23:16:54`   quilt VNQ    carried None: 1996 None 2008 -36.96 2022 -26.24 2025 3.24 ann None
- `23:16:54`   quilt UUP    carried 2007: 1996 4.03 2008 4.88 2022 9.46 2025 -4.99 ann {'since': '1995', 'pct': 1.21}
- `23:16:54`   quilt BTCUSD carried None: 1996 None 2008 None 2022 -64.23 2025 -6.27 ann None
- `23:16:54`   quilt BIL    carried None: 1996 None 2008 1.59 2022 1.41 2025 4.15 ann None
- `23:16:54` ✗ 1996 ranks 7 asset classes
- `23:16:54` ✅ data/fx-matrix.json public (66585 bytes)
- `23:16:55` ✅ fx history public
- `23:16:55` ✅ the dollar first; 32 currencies, rates to 2026-12-13
- `23:16:55`   USD per usd 1.0 from None last 2026-12-13 1m 0.0 1y 0.0
- `23:16:55`   EUR per usd 0.9269 from 1990-01-02 last 2026-12-13 1m -2.12 1y -8.11
- `23:16:55`   JPY per usd 161.427 from 1990-01-01 last 2026-12-13 1m -1.09 1y -3.49
- `23:16:55`   GBP per usd 0.774 from 1990-01-02 last 2026-12-13 1m -2.14 1y -3.33
- `23:16:55`   CHF per usd 0.8626 from 1990-01-02 last 2026-12-13 1m -2.8 1y -7.77
- `23:16:55`   CAD per usd 1.4376 from 1990-01-02 last 2026-12-13 1m -0.77 1y -4.22
- `23:16:55`   AUD per usd 1.5333 from 1990-01-02 last 2026-12-13 1m -3.66 1y -1.91
- `23:16:55`   NZD per usd 1.857 from 1990-01-02 last 2026-12-13 1m -2.43 1y -7.19
- `23:16:55`   SEK per usd 10.4427 from 1990-01-02 last 2026-12-13 1m -3.57 1y -11.37
- `23:16:55`   NOK per usd 9.9653 from 2001-07-16 last 2026-12-13 1m -4.12 1y 1.56
- `23:16:55`   DKK per usd 6.9275 from 2003-12-01 last 2026-12-13 1m -2.09 1y -8.16
- `23:16:55`   CNY per usd 6.6803 from 1990-01-02 last 2026-12-13 1m -0.15 1y 5.6
- `23:16:55`   HKD per usd 7.83 from 2001-07-16 last 2026-12-13 1m 0.19 1y -0.6
- `23:16:55`   SGD per usd 1.2973 from 1990-01-02 last 2026-12-13 1m -0.69 1y -0.43
- `23:16:55`   KRW per usd 1324.9699 from 1990-01-03 last 2026-12-13 1m 0.71 1y 11.29
- `23:16:55`   TWD per usd 33.044 from 1990-01-04 last 2026-12-13 1m -0.51 1y -5.17
- `23:16:55`   INR per usd 92.318 from 1990-01-02 last 2026-12-13 1m 2.07 1y -1.92
- `23:16:55`   IDR per usd 18295.0 from 1990-11-19 last 2026-12-13 1m -0.8 1y -9.01
- `23:16:55`   THB per usd 33.935 from 1990-01-02 last 2026-12-13 1m -0.12 1y -6.89
- `23:16:55`   MYR per usd 4.171 from 1990-01-02 last 2026-12-13 1m -2.06 1y -1.87
- `23:16:55`   PHP per usd 63.996 from 1992-05-18 last 2026-12-13 1m -0.38 1y -7.71
- `23:16:55`   MXN per usd 19.813 from 1990-01-02 last 2026-12-13 1m -6.46 1y -9.1
- `23:16:55`   BRL per usd 5.7448 from 1991-01-02 last 2026-12-13 1m -1.36 1y -5.68
- `23:16:55`   CLP per usd 1027.75 from 1990-11-19 last 2026-12-11 1m -4.04 1y -10.73
- `23:16:55`   COP per usd 3483.28 from 1990-01-02 last 2026-12-13 1m -5.19 1y 9.19
- `23:16:55`   ZAR per usd 17.4719 from 1990-01-02 last 2026-12-13 1m -3.34 1y -3.39
- `23:16:55`   TRY per usd 51.2175 from 1990-01-02 last 2026-12-13 1m -1.71 1y -16.67
- `23:16:55`   PLN per usd 4.136 from 2003-12-01 last 2026-12-13 1m -3.34 1y -13.02
- `23:16:55`   HUF per usd 340.839 from 2003-12-01 last 2026-12-13 1m -3.02 1y -3.98
- `23:16:55`   CZK per usd 22.6978 from 2003-12-01 last 2026-12-13 1m -2.44 1y -8.91
- `23:16:55`   ILS per usd 3.316 from 1997-08-20 last 2026-12-13 1m -3.16 1y -3.4
- `23:16:55`   XAU per usd 0.0003 from 1990-01-02 last 2026-12-13 1m -4.0 1y -13.26
- `23:16:55` strength 1m: [['INR', 4.28], ['KRW', 2.84], ['HKD', 2.3], ['USD', 2.1], ['THB', 1.97], ['CNY', 1.94], ['PHP', 1.7], ['TWD', 1.56], ['SGD', 1.37], ['CAD', 1.28], ['IDR', 1.25], ['JPY', 0.95], ['BRL', 0.66], ['TRY', 0.29], ['MYR', -0.08], ['DKK', -0.11], ['EUR', -0.14], ['GBP', -0.16], ['NZD', -0.47], ['CZK', -0.48], ['CHF', -0.86], ['HUF', -1.09], ['ILS', -1.24], ['ZAR', -1.43], ['PLN', -1.43], ['SEK', -1.67], ['AUD', -1.76], ['CLP', -2.16], ['NOK', -2.25], ['COP', -3.38], ['MXN', -4.71]]
- `23:16:55` matrix ['USD', 'EUR', 'JPY', 'GBP', 'CNY', 'AUD', 'CAD', 'CHF', 'HKD', 'SGD', 'SEK', 'KRW', 'NOK', 'NZD', 'INR', 'MXN', 'ZAR', 'BRL']; EUR row rates [1.07882, None, 174.15, 0.835006, 7.206841, 1.654201]
- `23:16:55` ✅ EUR/JPY cross 174.15
- `23:16:55` dollar equal weight now ['2026-12', 252.96]
## justhodl-index-movers: deployed

- `23:16:56` code of 2026-12-13T22:57:25; 512 MB, 240 s
- `23:16:56` ✅ deployed code is the repository's
- `23:16:56` ✅ schedule justhodl-index-movers-daily: cron(22 4 * * ? *) ENABLED
## justhodl-index-movers: run by hand

- `23:17:11` ✅ run finished in 15 s
- `23:17:11` state: {"engine": "justhodl-index-movers", "version": "1.0.0", "at": "2026-12-13T23:16:56Z", "as_of": "2026-12-11", "seconds": 2.9, "dow_source": "fmp", "errors": {}}
- `23:17:12` ✅ data/index-movers.json public (452886 bytes)
- `23:17:12` ✅ history public
- `23:17:12` ✅ no index failed: {}
- `23:17:12` S&P 500 level 7066.17 date 2026-12-11 coverage 99.9 divisor None notes ["Weights from IVV's holdings published for 2026-12-10; members found in the price desk carry 99.9% of the weight."] err None
- `23:17:12`   1d from 2026-12-10 7046.57: change 19.6 pts (0.28%), members 20.41, explained 104.14%, up 242 down 254; top [('AVGO', 15.78), ('META', 9.88), ('MU', 6.27), ('NVDA', 5.59), ('AMZN', 2.9)]; bottom [('AAPL', -4.79), ('XOM', -4.12), ('CVX', -2.7), ('GOOGL', -2.17), ('GOOG', -1.99)]; sectors [('Information Technology', 29.72), ('Energy', -12.83), ('Communication', 6.91), ('Financials', -6.06)]
- `23:17:12`   1w from 2026-12-04 7297.07: change -230.9 pts (-3.16%), members -230.12, explained 99.66%, up 78 down 420; top [('AVGO', 18.86), ('META', 16.02), ('MU', 3.96), ('CSCO', 3.77), ('APP', 2.0)]; bottom [('NVDA', -32.21), ('TSLA', -20.43), ('AAPL', -12.45), ('GOOGL', -11.45), ('GOOG', -9.53)]; sectors [('Information Technology', -67.93), ('Financials', -31.48), ('Consumer Discretionary', -27.84), ('Industrials', -26.65)]
- `23:17:12`   1m from 2026-11-11 7619.38: change -553.21 pts (-7.26%), members -555.95, explained 100.5%, up 95 down 403; top [('META', 15.21), ('PANW', 10.16), ('CSCO', 7.8), ('FTNT', 3.2), ('AVGO', 3.12)]; bottom [('NVDA', -131.83), ('MSFT', -71.18), ('AAPL', -29.27), ('AMD', -25.47), ('GOOGL', -17.03)]; sectors [('Information Technology', -314.77), ('Financials', -66.96), ('Health Care', -41.78), ('Consumer Discretionary', -38.66)]
- `23:17:12`   3m from 2026-09-14 7619.98: change -553.81 pts (-7.27%), members -568.12, explained 102.58%, up 248 down 248; top [('LLY', 22.27), ('V', 10.9), ('AAPL', 9.56), ('MA', 8.26), ('WMT', 7.89)]; bottom [('NVDA', -237.61), ('MSFT', -57.29), ('GOOGL', -55.63), ('GOOG', -45.39), ('INTC', -25.18)]; sectors [('Information Technology', -447.13), ('Communication', -101.02), ('Financials', -55.42), ('Health Care', 51.0)]
- `23:17:12`   6m from 2026-06-12 7431.45: change -365.28 pts (-4.92%), members -376.44, explained 103.05%, up 243 down 250; top [('AAPL', 81.71), ('MSFT', 43.02), ('META', 31.22), ('LLY', 22.78), ('V', 21.56)]; bottom [('NVDA', -221.28), ('GOOGL', -62.75), ('GOOG', -52.39), ('INTC', -41.4), ('MU', -29.99)]; sectors [('Information Technology', -353.23), ('Health Care', 110.56), ('Communication', -89.03), ('Industrials', -45.32)]
- `23:17:12` ✅ S&P 500: members explain 104.14% of the day's move
- `23:17:12` Dow Jones Industrial Average level 48993.88 date 2026-12-11 coverage 100.0 divisor 0.168248 notes ["30 of the Dow's 30 members found in the price desk."] err None
- `23:17:12`   1d from 2026-12-10 49148.59: change -154.71 pts (-0.31%), members -154.71, explained 100.0%, up 13 down 17; top [('SHW', 43.15), ('AMZN', 14.86), ('MMM', 12.42), ('NVDA', 11.65), ('GS', 11.23)]; bottom [('CVX', -69.01), ('TRV', -66.09), ('CRM', -28.95), ('UNH', -25.74), ('GOOGL', -18.6)]; sectors [('Financial Services', -72.99), ('Energy', -69.01), ('Technology', -53.25), ('Basic Materials', 43.15)]
- `23:17:12`   1w from 2026-12-04 50760.79: change -1766.91 pts (-3.48%), members -1766.83, explained 100.0%, up 3 down 27; top [('CSCO', 48.27), ('IBM', 27.83), ('DIS', 9.89)]; bottom [('CAT', -335.3), ('TRV', -166.73), ('GS', -160.25), ('UNH', -121.62), ('GOOGL', -98.39)]; sectors [('Financial Services', -475.68), ('Industrials', -454.77), ('Healthcare', -289.34), ('Technology', -187.05)]
- `23:17:12`   1m from 2026-11-11 52486.49: change -3492.61 pts (-6.65%), members -3495.85, explained 100.09%, up 8 down 22; top [('IBM', 160.96), ('CSCO', 99.96), ('DIS', 71.61), ('MCD', 53.25), ('PG', 31.99)]; bottom [('GS', -798.21), ('MSFT', -482.91), ('CAT', -425.9), ('UNH', -364.31), ('CRM', -317.89)]; sectors [('Financial Services', -1268.52), ('Technology', -915.62), ('Industrials', -526.4), ('Healthcare', -517.73)]
- `23:17:12`   3m from 2026-09-14 52421.2: change -3427.32 pts (-6.54%), members -3428.96, explained 100.05%, up 15 down 15; top [('AMGN', 539.69), ('V', 321.64), ('HD', 208.8), ('SHW', 163.17), ('PG', 160.0)]; bottom [('CAT', -1509.82), ('GS', -1164.4), ('CRM', -564.11), ('NVDA', -495.92), ('GOOGL', -478.92)]; sectors [('Industrials', -1506.79), ('Financial Services', -1275.93), ('Technology', -1215.85), ('Communication Services', -341.58)]
- `23:17:12`   6m from 2026-06-12 51202.27: change -2208.39 pts (-4.31%), members -2290.61, explained 103.72%, up 18 down 12; top [('AMGN', 696.07), ('V', 635.99), ('TRV', 446.99), ('MSFT', 292.17), ('AAPL', 282.4)]; bottom [('CAT', -2262.45), ('GS', -1606.38), ('GOOGL', -540.06), ('NVDA', -461.62), ('UNH', -397.24)]; sectors [('Industrials', -2402.21), ('Financial Services', -777.56), ('Healthcare', 523.06), ('Communication Services', -351.92)]
- `23:17:12` ✅ Dow Jones Industrial Average: members explain 100.0% of the day's move
- `23:17:12` Russell 2000 level 2646.16 date 2026-12-11 coverage 98.6 divisor None notes ["Weights from IWM's holdings published for 2026-12-10; members found in the price desk carry 98.6% of the weight."] err None
- `23:17:12`   1d from 2026-12-10 2653.03: change -6.87 pts (-0.26%), members -7.28, explained 105.97%, up 876 down 1018; top [('ALKS', 0.46), ('PRAX', 0.41), ('VSEC', 0.4), ('EAT', 0.35), ('FCFS', 0.3)]; bottom [('SM', -0.62), ('RIG', -0.59), ('RIOT', -0.46), ('VSAT', -0.43), ('TGTX', -0.39)]; sectors [('Energy', -8.85), ('Financials', -4.64), ('Industrials', 3.26), ('Information Technology', -2.0)]
- `23:17:12`   1w from 2026-12-04 2772.9: change -126.74 pts (-4.57%), members -125.44, explained 98.97%, up 311 down 1595; top [('DNTH', 0.65), ('MBX', 0.54), ('VAC', 0.46), ('IRTC', 0.38), ('LUMN', 0.37)]; bottom [('COGT', -2.4), ('FROG', -1.71), ('CYTK', -1.69), ('KYMR', -1.15), ('JXN', -0.95)]; sectors [('Health Care', -31.56), ('Financials', -26.12), ('Information Technology', -20.64), ('Industrials', -14.12)]
- `23:17:12`   1m from 2026-11-11 2846.26: change -200.1 pts (-7.03%), members -198.21, explained 99.06%, up 392 down 1519; top [('QLYS', 1.71), ('SLS', 1.57), ('ANF', 1.14), ('KRYS', 1.1), ('KYMR', 1.09)]; bottom [('PCVX', -2.8), ('VSXY', -2.26), ('SNEX', -2.25), ('JXN', -1.88), ('OSCR', -1.88)]; sectors [('Financials', -64.56), ('Information Technology', -33.77), ('Industrials', -27.02), ('Energy', -20.37)]
- `23:17:12`   3m from 2026-09-14 2892.24: change -246.08 pts (-8.51%), members -250.14, explained 101.65%, up 539 down 1372; top [('GKOS', 4.66), ('KOD', 3.21), ('KYMR', 2.29), ('QLYS', 2.04), ('BRZE', 1.91)]; bottom [('HUT', -3.48), ('SNEX', -3.33), ('HIMS', -3.27), ('CYTK', -2.93), ('CIFR', -2.92)]; sectors [('Financials', -81.7), ('Energy', -48.95), ('Information Technology', -42.93), ('Industrials', -30.03)]
- `23:17:12`   6m from 2026-06-12 2943.99: change -297.83 pts (-10.12%), members -267.87, explained 89.94%, up 630 down 1265; top [('GKOS', 7.19), ('QLYS', 4.2), ('KYMR', 4.04), ('ANF', 3.8), ('TXG', 3.52)]; bottom [('HUT', -6.3), ('CIFR', -5.87), ('SNEX', -5.34), ('QBTS', -5.25), ('CORZ', -5.21)]; sectors [('Information Technology', -84.56), ('Industrials', -75.64), ('Health Care', 60.1), ('Financials', -58.55)]
- `23:17:12` ✅ Russell 2000: members explain 105.97% of the day's move
## justhodl-corp-calendar: deployed

- `23:17:13` code of 2026-12-13T22:57:09; 512 MB, 240 s
- `23:17:13` ✅ deployed code is the repository's
- `23:17:13` ✅ schedule justhodl-corp-calendar-daily: cron(17 12 * * ? *) ENABLED
## justhodl-corp-calendar: run by hand

- `23:17:29` ✅ run finished in 15 s
- `23:17:29` state: {"engine": "justhodl-corp-calendar", "version": "1.0.0", "at": "2026-12-13T23:17:14Z", "seconds": 2.8, "raw": {"dividends": 4922, "splits": 119, "ipos": 20, "earnings": 1133}, "counts": {"dividends": 813, "splits": 50, "ipos": 19, "earnings": 90, "sp_dividends_this_week": 42, "sp_earnings": 15}, "errors": {}}
- `23:17:29` ✅ data/corp-calendar.json public (238854 bytes)
- `23:17:29` ✅ every calendar answered: {}
- `23:17:29` counts {'dividends': 813, 'splits': 50, 'ipos': 19, 'earnings': 90, 'sp_dividends_this_week': 42, 'sp_earnings': 15} window {'from': '2026-12-10', 'to': '2027-01-17', 'earnings_to': '2027-01-03'} prices 2026-12-11
- `23:17:29` ✅ dividends kept: 813
- `23:17:29`   dividends 2026-12-10: 120, first [('TRV', True, 1.25), ('SPG', True, 2.3), ('BDX', True, 1.06), ('SRE', True, 0.6575)]
- `23:17:29`   dividends 2026-12-11: 182, first [('WMT', True, 0.2475), ('CB', True, 1.02), ('ADP', True, 1.9), ('BKNG', True, 0.42)]
- `23:17:29`   dividends 2026-12-14: 42, first [('META', True, 0.525), ('WRB', True, 0.1), ('ES', True, 0.7875), ('REG', True, 0.8)]
- `23:17:29`   dividends 2026-12-15: 102, first [('MRK', True, 0.88), ('TMO', True, 0.47), ('GILD', True, 0.82), ('HCA', True, 0.78)]
- `23:17:29`   dividends 2026-12-16: 23, first [('DIS', True, 1), ('PLD', True, 1.07), ('ICE', True, 0.52), ('AIG', True, 0.5)]
- `23:17:29`   dividends 2026-12-17: 23, first [('CRM', True, 0.44), ('ARES', True, 1.35), ('LUV', True, 0.18), ('NDSN', True, 0.94)]
- `23:17:29`   earnings 2026-12-10: 24, first [('COST', True, 4.95), ('CIEN', True, 2.08), ('BIRK', False, 0.51), ('PL', False, -0.025)]
- `23:17:29`   earnings 2026-12-11: 7, first [('VZLA', False, -0.03111), ('JOUT', False, -0.79), ('GENC', False, 0.17), ('IMMR', False, 0.039)]
- `23:17:29`   earnings 2026-12-14: 8, first [('ORCL', True, 1.89), ('ABVX', False, -0.91707), ('KMTS', False, -0.60556), ('LXEO', False, -0.32222)]
- `23:17:29`   earnings 2026-12-15: 6, first [('NDSN', True, 3.46), ('HEI', False, 1.65), ('WOR', False, 0.709), ('VNCE', False, 0.355)]
- `23:17:29`   earnings 2026-12-16: 8, first [('JBL', True, 4.05), ('LEN', True, 1.42), ('TTC', False, 0.977), ('ABM', False, 1.25)]
- `23:17:29`   earnings 2026-12-17: 15, first [('MU', True, 38.29), ('ACN', True, 3.94), ('CTAS', True, 1.37), ('NKE', True, 0.3854)]
- `23:17:29`   splits 2026-12-10: 1, first [('AIFC', False, '1-for-40')]
- `23:17:29`   splits 2026-12-11: 7, first [('CYPH', False, '1-for-10'), ('BLNK', False, '1-for-30'), ('JDZG', False, '1-for-20'), ('CETX', False, '1-for-6')]
- `23:17:29`   splits 2026-12-13: 4, first [('CENN', False, '1-for-25'), ('DGNX', False, '1-for-10'), ('GMHS', False, '1-for-10'), ('PCSA', False, '1-for-9')]
- `23:17:29`   splits 2026-12-14: 13, first [('FULC', False, '1-for-30'), ('BGL', False, '1-for-20'), ('CENN', False, '1-for-25'), ('ZCMD', False, '1-for-83')]
- `23:17:29`   splits 2026-12-15: 15, first [('BGL', False, '1-for-20'), ('ARCX', False, '1-for-4'), ('COHX', False, '1-for-4'), ('IGC', False, '1-for-10')]
- `23:17:29`   splits 2026-12-21: 2, first [('GLTR', False, '10-for-1'), ('BOLD', False, '1-for-30')]
- `23:17:29`   ipos 2026-12-10: 10, first [('UWTU', None, None), ('DRTW', None, None), ('DWTS', None, None), ('HWHY', None, None)]
- `23:17:29`   ipos 2026-12-11: 3, first [('DIRT', None, None), ('GWTT', None, None), ('JBAI', None, None)]
- `23:17:29`   ipos 2026-12-14: 5, first [('FBLL', None, None), ('AASE', None, None), ('TACK', None, None), ('FBLLW', None, None)]
- `23:17:29`   ipos 2026-12-21: 1, first [('DIVZ', None, None)]
- `23:17:29` highlights {"sp_ex_this_week": [["META", "2026-12-14", 0.525, 0.31], ["MRK", "2026-12-15", 0.88, 2.53], ["TMO", "2026-12-15", 0.47, 0.28], ["DIS", "2026-12-16", 1, 1.52], ["GILD", "2026-12-15", 0.82, 1.97], ["CRM", "2026-12-17", 0.44, 1.07], ["PLD", "2026-12-16", 1.07, 3.42], ["ICE", "2026-12-16", 0.52, 1.16], ["HCA", "2026-12-15", 0.78, 0.65], ["MSI", "2026-12-15", 1.34, 0.98], ["ECL", "2026-12-15", 0.83, 1.1], ["PSA", "2026-12-15", 3, 3.63], ["DLR", "2026-12-15", 1.22, 3.0], ["PCAR", "2026-12-18", 1.8, 20.18], ["DVN", "2026-12-15", 0.32, 3.13], ["ARES", "2026-12-17", 1.35, 4.16], ["AIG", "2026-12-16", 0.5, 2.68], ["CCI", "2026-12-15", 1.0625, 4.96], ["EXR", "2026-12-15", 1.62, 4.11], ["IRM", "2026-12-15", 0.993, 3.88], ["WRB", "2026-12-14", 0.1, 0.55], ["VRSK", "2026-12-15", 0.5, 0.95], ["VICI", "2026-12-16", 0.46, 7.72], ["ES", "2026-12-14", 0.7875, 4.56], ["HBAN", "2026-12-18", 0.155, 4.91], ["OMC", "2026-12-18", 0.8, 3.56], ["PHM", "2026-12-15", 0.27, 0.87], ["LUV", "2026-12-17", 0.18, 1.65], ["TROW", "2026-12-16", 1.3, 5.41], ["IFF", "2026-12-18", 0.4, 1.96], ["BBY", "2026-12-15", 0.96, 3.94], ["NDSN", "2026-12-17", 0.94, 1.15], ["LDOS", "2026-12-15", 0.45, 1.27], ["ALLE", "2026-12-15", 0.55, 1.18], ["TKO", "2026-12-15", 0.8, 1.49], ["DOC", "2026-12-18", 0.10167, 6.09], ["REG", "2026-12-14", 0.8, 4.32], ["DPZ", "2026-12-15", 1.99, 2.16], ["FIS", "2026-12-14", 0.44, 7.68], ["UDR", "2026-12-15", 0.145, 4.76]], "top_yield": [["ORI", "2027-01-04", 1.5, 47.54], ["DX", "2027-01-04", 0.1
