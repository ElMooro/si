# Bar dates probe

**Status:** success  
**Duration:** 0.3s  
**Finished:** 2026-12-14T03:12:06+00:00  

## Log
- `03:12:06` AAPL top keys ['symbol', 'tv_symbol', 'source', 'as_of', 'n', 'first_date', 'last_date', 'pulled_now', 'bars', 'bar_sources', 'market_history_quality']
- `03:12:06` ✅ AAPL bars 11762 first 1980-12-12T14:30:00+00:00 last 2026-12-11T14:30:00+00:00
- `03:12:06` ✅ AAPL last-300 stamp times {'13:30': 181, '14:30': 114, '05:00': 2, '04:00': 2, '14:48': 1} weekdays {'Fri': 59, 'Mon': 59, 'Tue': 62, 'Wed': 62, 'Thu': 57, 'Sun': 1} duplicate days ['2025-12-01', '2026-06-01', '2026-09-01', '2026-09-02'] big jumps [('2026-03-01 05:00', 0.1812), ('2026-03-02 14:30', -0.1517)]
- `03:12:06` ✅ AAPL last 8 [('2026-12-02 14:30', 350.95), ('2026-12-03 14:30', 346.85), ('2026-12-04 14:30', 345.87), ('2026-12-07 14:30', 349.46), ('2026-12-08 14:30', 354.05), ('2026-12-09 14:30', 352.27), ('2026-12-10 14:30', 341.43), ('2026-12-11 14:30', 338.65)]
- `03:12:06` MSFT top keys ['symbol', 'tv_symbol', 'source', 'as_of', 'n', 'first_date', 'last_date', 'pulled_now', 'bars', 'bar_sources', 'market_history_quality']
- `03:12:06` ✅ MSFT bars 10267 first 1986-03-13T14:30:00+00:00 last 2026-12-11T14:30:00+00:00
- `03:12:06` ✅ MSFT last-300 stamp times {'13:30': 186, '14:30': 114} weekdays {'Fri': 60, 'Mon': 58, 'Tue': 62, 'Wed': 62, 'Thu': 58} duplicate days [] big jumps [('2026-07-30 13:30', 0.1551)]
- `03:12:06` ✅ MSFT last 8 [('2026-12-02 14:30', 476.54), ('2026-12-03 14:30', 467.11), ('2026-12-04 14:30', 450.0), ('2026-12-07 14:30', 458.57), ('2026-12-08 14:30', 476.88), ('2026-12-09 14:30', 457.89), ('2026-12-10 14:30', 441.6), ('2026-12-11 14:30', 439.91)]
- `03:12:06` SPY top keys ['symbol', 'tv_symbol', 'source', 'as_of', 'n', 'first_date', 'last_date', 'pulled_now', 'bars', 'bar_sources', 'market_history_quality']
- `03:12:06` ✅ SPY bars 8526 first 1993-01-29T14:30:00+00:00 last 2026-12-11T14:30:00+00:00
- `03:12:06` ✅ SPY last-300 stamp times {'13:30': 186, '14:30': 114} weekdays {'Fri': 60, 'Mon': 58, 'Tue': 62, 'Wed': 62, 'Thu': 58} duplicate days [] big jumps []
- `03:12:06` ✅ SPY last 8 [('2026-12-02 14:30', 738.86), ('2026-12-03 14:30', 739.18), ('2026-12-04 14:30', 728.08), ('2026-12-07 14:30', 721.14), ('2026-12-08 14:30', 724.36), ('2026-12-09 14:30', 724.75), ('2026-12-10 14:30', 703.5), ('2026-12-11 14:30', 705.29)]
- `03:12:06` XLK top keys ['symbol', 'tv_symbol', 'source', 'as_of', 'n', 'first_date', 'last_date', 'pulled_now', 'bars', 'bar_sources', 'market_history_quality']
- `03:12:06` ✅ XLK bars 7036 first 1998-12-22T14:30:00+00:00 last 2026-12-11T14:30:00+00:00
- `03:12:06` ✅ XLK last-300 stamp times {'13:30': 186, '14:30': 114} weekdays {'Fri': 60, 'Mon': 58, 'Tue': 62, 'Wed': 62, 'Thu': 58} duplicate days [] big jumps []
- `03:12:06` ✅ XLK last 8 [('2026-12-02 14:30', 164.07), ('2026-12-03 14:30', 167.09), ('2026-12-04 14:30', 160.81), ('2026-12-07 14:30', 157.23), ('2026-12-08 14:30', 159.55), ('2026-12-09 14:30', 160.87), ('2026-12-10 14:30', 154.2), ('2026-12-11 14:30', 156.07)]
- `03:12:06` ✅ AAPL vs SPY: shared days 255, corr by UTC date 0.30316354864410466, A shifted -1 day -0.10759256316435929, +1 day 0.04923547181176973
- `03:12:06` ✅ AAPL vs XLK: shared days 255, corr by UTC date 0.16332697643525407, A shifted -1 day -0.1015887924479066, +1 day 0.022386310045897268
- `03:12:06` ✅ MSFT vs SPY: shared days 259, corr by UTC date 0.41044426328780576, A shifted -1 day 0.011653223184287114, +1 day 0.04484528248226621
- `03:12:06` ✅ XLK vs SPY: shared days 259, corr by UTC date 0.8767296497814664, A shifted -1 day -0.03124099638061408, +1 day -0.12455853826565437
