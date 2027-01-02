# ops 14831 - what the chart gets while the lookup is held

**Status:** success  
**Duration:** 24.1s  
**Finished:** 2026-12-22T09:48:50+00:00  

## Log
- `09:48:28` /series I:SPX: 200 (24914, "['1927-12-30', 17.65999984741211", "['2026-12-15', 6893.46]") | warehouse:data/warm/tv-bars/universe/I__SPX.json.gz
- `09:48:29` /series I:NDX: 200 (10382, "['1985-10-01', 112.1399993896484", "['2026-12-15', 25728.48]") | warehouse:data/warm/tv-bars/universe/I__NDX.json.gz
- `09:48:30` /series TVC:US10Y: 200 (16227, "['1962-01-02', 4.059999942779541", "['2026-12-15', 4.84]") | warehouse:data/warm/tv-bars/universe/TVC__US10Y.json.gz
- `09:48:31` /series SSE:000001: 200 (7260, "['1997-07-02', 1199.06103515625]", "['2026-12-22', 3603.06]") | warehouse:data/warm/tv-bars/universe/SSE__000001.json.gz, topped up from FMP daily history (000001.SS) after 2026-12-15
- `09:48:32` /series XETR:DAX: 200 (9905, "['1987-11-30', 1083.339965820312", "['2026-12-22', 26049.25]") | warehouse:data/warm/tv-bars/universe/XETR__DAX.json.gz, topped up from FMP daily history (^GDAXI) after 2026-12-15
- `09:48:33` /series US:^IRX: 200 (16724, "['1960-01-04', 4.519999980926514", "['2026-12-15', 4.27]") | warehouse:data/warm/tv-bars/universe/US____IRX.json.gz
- `09:48:34` /series US:^MOVE: 200 (5957, "['2002-11-12', 120.2099990844726", "['2026-12-15', 92.59]") | warehouse:data/warm/tv-bars/universe/US____MOVE.json.gz
- `09:48:34` /series US:^TNX: 200 (16227, "['1962-01-02', 4.059999942779541", "['2026-12-15', 4.84]") | warehouse:data/warm/tv-bars/universe/US____TNX.json.gz
- `09:48:35` /series US:^TYX: 200 (12485, "['1977-02-15', 7.699999809265137", "['2026-12-15', 5.24]") | warehouse:data/warm/tv-bars/universe/US____TYX.json.gz
- `09:48:36` /series FX:EURUSD: 200 (6085, "['2003-12-01', 1.19650137424469]", "['2026-12-22', 1.07077]") | warehouse:data/warm/tv-bars/universe/FX__EURUSD.json.gz, topped up from FMP daily history (EURUSD) after 2026-10-02
- `09:48:37` /series HKEX:700: 200 (5644, "['2004-06-16', 0.765139997005462", "['2026-12-22', 344.6]") | warehouse:data/warm/tv-bars/universe/HKEX__700.json.gz, topped up from FMP daily history (0700.HK) after 2026-10-02
- `09:48:38` /series US:BNT: 200 (1365, "['2021-06-28', 41.40000152587890", "['2026-12-02', 43.05]") | warehouse:data/warm/tv-bars/universe/US__BNT.json.gz
- `09:48:38` /series US:PSKY: 200 (5240, "['2005-12-05', 26.70000076293945", "['2026-10-05', 9.775]") | warehouse:data/warm/tv-bars/universe/US__PSKY.json.gz
- `09:48:39` /series US:MU: 500 (0, None, '{}') | None
- `09:48:39` /series US:CPA: 500 (0, None, '{}') | None
- `09:48:40` /series US:LAWR: 500 (0, None, '{}') | None
- `09:48:40` /series US:DAVI: 500 (0, None, '{}') | None
- `09:48:41` /series US:TDIC: 500 (0, None, '{}') | None
- `09:48:42` /series ECONOMICS:LBUR: 500 (0, None, '{}') | None
- `09:48:42` /series CQ:BTC_DIFFICULTY: 500 (0, None, '{}') | None
- `09:48:43` /yf-ohlc ^GSPC: 200 (25030, "{'time': -1325583000, 'open': 17", "{'time': 1797811200, 'open': 7345.25, 'high': 7366.669921875")
- `09:48:44` /yf-ohlc ^NDX: 200 (10386, "{'time': 497021400, 'open': 110.", "{'time': 1797811200, 'open': 27916.169921875, 'high': 28038.")
- `09:48:44` /yf-ohlc ^TNX: 200 (16231, "{'time': -252326400, 'open': 4.0", "{'time': 1797811200, 'open': 5.006999969482422, 'high': 5.03")
- `09:48:45` /yf-ohlc ^IRX: 200 (16728, "{'time': -315312000, 'open': 4.5", "{'time': 1797811200, 'open': 4.293000221252441, 'high': 4.30")
- `09:48:45` /yf-ohlc ^TYX: 200 (12489, "{'time': 224860800, 'open': 7.69", "{'time': 1797811200, 'open': 5.400000095367432, 'high': 5.42")
- `09:48:46` /yf-ohlc ^MOVE: 200 (5961, "{'time': 1037111400, 'open': 120", "{'time': 1797811200, 'open': 88.12999725341797, 'high': 88.1")
- `09:48:46` /yf-ohlc ^GDAXI: 200 (9859, "{'time': 567820800, 'open': 1005", "{'time': 1797897600, 'open': 25971.279296875, 'high': 26069,")
- `09:48:47` /yf-ohlc 000001.SS: 200 (7257, "{'time': 867801600, 'open': 1255", "{'time': 1797465600, 'open': 3627.66, 'high': 3633.41, 'low'")
- `09:48:48` /yf-ohlc MU: 200 (10722, "{'time': 454944600, 'open': 1.41", "{'time': 1797863400, 'open': 803.489990234375, 'high': 807.7")
- `09:48:48` /yf-ohlc CPA: 200 (5286, "{'time': 1134657000, 'open': 22.", "{'time': 1797863400, 'open': 157.85000610351562, 'high': 159")
- `09:48:49` /yf-ohlc PSKY: 200 (5240, "{'time': 1133793000, 'open': 30,", "{'time': 1791207000, 'open': 9.26, 'high': 9.87, 'low': 9.16")
- `09:48:49` /yf-ohlc BNT: 200 (1365, "{'time': 1624887000, 'open': 35.", "{'time': 1796221800, 'open': 42.01, 'high': 43.095, 'low': 4")
- `09:48:49` /yf-ohlc LAWR: 200 (361, "{'time': 1752759000, 'open': 4, ", "{'time': 1797863400, 'open': 3.75, 'high': 3.75, 'low': 3.75")
- `09:48:50` /yf-ohlc DAVI: 200 (42, "{'time': 1792675800, 'open': 12.", "{'time': 1797863400, 'open': 0.30000001192092896, 'high': 0.")
- `09:48:50` /yf-ohlc TDIC: 200 (357, "{'time': 1753277400, 'open': 437", "{'time': 1797863400, 'open': 1.409999966621399, 'high': 1.42")
