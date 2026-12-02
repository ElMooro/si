# 7161 - the shelf's top-ups: dry runs on the runner (nothing written), 2026-12-02T15:10+00:00

**Status:** failure  
**Duration:** 177.2s  
**Finished:** 2026-12-02T15:13:40+00:00  

## Log
## A1. justhodl-reference-shelf: its own dry run

- `15:12:56` in 134 s on the runner; peak memory 255 MB
- `15:12:56` the list: {"massive_list": 13271, "directory": 13266, "beside_the_directory": {"on_both": 13266, "only_massive": 5, "only_directory": 0, "type_rule_agrees": 12634, "exchange_agrees": 13266}, "from": "massive", "rows": 13271, "gone": 0, "massive_list_written": "2026-12-01T19:52+00:00", "directory_written": "2026-12-01T02:44+00:00", "frozen": false, "written": false}
- `15:12:56` details: {"tickers": 13271, "massive_documents_read": 13269, "changed": 13271, "written": 0, "filings": {"files_changed_since_last_looked": 5749, "read": 5749, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 3501}, "split_months_read": ["2026-10", "2026-11", "2026-12"], "tickers_with_a_split_in_them": 772, "funds_in_the_ledger": 6357, "counts": {"count_from_ledger": 2562, "count_from_massive": 6807, "held": 251, "held_now": 251, "moved": 2562, "split": 27, "tickers_massive_never_described": 2}, "beside_massive_when_it_next_read_the_ticker": {}}
- `15:12:56` ✅ nothing refused; Massive feeds the bank, so the list is Massive's own (13271 rows)
- `15:12:56` ✅ Massive's documents read for 13269 of 13271 tickers
- `15:12:56` ✗ 13271 documents built; identifier fields in them: ['"cik"', 'cusip', 'isin']
- `15:12:56` ✅ the list's 13271 rows carry no identifier; fields ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']
- `15:12:56`    e.g. (ticker, Massive's, ours, as of, Massive read it) []
- `15:12:56` counts taken from the funds' ledger: 2562 tickers; against Massive's own (as last read): median 0.52% apart, nine in ten within 4.00%, the furthest 10.0%
- `15:12:56`    e.g. (ticker, Massive's, ours, as of, Massive read it) [('AAAU', 61580722.0, 63557099, '2026-12-01', '2026-11-25'), ('AADR', 425000.0, 425010, '2026-12-01', '2026-11-25'), ('AAPB', 350001.0, 349991, '2026-12-01', '2026-11-25'), ('AAPR', 2200000.0, 2199929, '2026-12-01', '2026-11-25'), ('AAPU', 2375001.0, 2300001, '2026-12-01', '2026-11-25'), ('AAXJ', 34000000.0, 34399031, '2026-12-01', '2026-11-25')]
- `15:12:56` held (a newer count too far from the kept one; Massive's stays): 251, by source {'ledger': 251}; e.g. [('AAA', 4799680, 2900000.0, 'ledger 2026-12-01'), ('AAPD', 5075001, 3100001.0, 'ledger 2026-12-01'), ('AAPX', 168303, 190000.0, 'ledger 2026-12-01'), ('ABLG', 375025, 450000.0, 'ledger 2026-12-01'), ('AFDM', 18718, 1617387.0, 'ledger 2026-12-01'), ('AFEM', 10091, 900002.0, 'ledger 2026-12-01'), ('AFGR', 2100217, 2400002.0, 'ledger 2026-12-01'), ('AGGM', 1799986, 1300000.0, 'ledger 2026-12-01')]
- `15:12:56`    AAPL CS: weighted 14532182000, one class 14532182000, market cap 5210368534280.0 | kept {'base': 'massive', 'shares': {'source': 'massive', 'as_of': '2026-11-29'}} | filed [14532259000.0, '2026-09-26', '2026-11-03', '10-K'] | ledger None
- `15:12:56`    MSFT CS: weighted 7426194552, one class 7426194552, market cap 3638315496861.36 | kept {'base': 'massive', 'shares': {'source': 'massive', 'as_of': '2026-11-27'}} | filed [7427000000.0, '2026-09-30', '2026-10-28', '10-Q'] | ledger None
- `15:12:56`    BRK.B CS: weighted 2124519233, one class 1403805594, market cap 1233899525334.0698 | kept {'base': 'massive', 'shares': {'source': 'massive', 'as_of': '2026-11-30'}} | filed None | ledger None
- `15:12:56`    GOOGL CS: weighted 12294000000, one class 5888000000, market cap 3628697040000.0005 | kept {'base': 'massive', 'shares': {'source': 'massive', 'as_of': '2026-12-01'}} | filed [12230000000.0, '2026-06-30', '2026-07-23', '10-Q'] | ledger None
- `15:12:56`    JPM CS: weighted 2655609509, one class 2655609509, market cap 855929500845.79 | kept {'base': 'massive', 'shares': {'source': 'massive', 'as_of': '2026-12-02'}} | filed [2696200000.0, '2025-12-31', '2026-02-13', '10-K'] | ledger None
- `15:12:56`    SPY ETF: weighted None, one class 1061182755, market cap None | kept {'base': 'massive', 'shares': {'source': 'ledger', 'as_of': '2026-12-01'}} | filed None | ledger [1061182754.51, '2026-12-01']
- `15:12:56`    QQQ ETF: weighted None, one class 696399854, market cap None | kept {'base': 'massive', 'shares': {'source': 'ledger', 'as_of': '2026-12-01'}} | filed None | ledger [696399854.21, '2026-12-01']
- `15:12:56`    TLT ETF: weighted None, one class 594017645, market cap None | kept {'base': 'massive', 'shares': {'source': 'ledger', 'as_of': '2026-12-01'}} | filed None | ledger [594017645.14, '2026-12-01']
## A2. the stand-in answers from the documents built, beside Massive's live answer

- `15:12:58` ✅ AAPL: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares 0.00% apart, one class 0.00%, market cap 0.01% (shares outstanding as banked x the close of 2026-12-02)
- `15:12:59` ✅ MSFT: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares 0.00% apart, one class 0.00%, market cap 0.38% (shares outstanding as banked x the close of 2026-12-02)
- `15:12:59` ✅ BRK.B: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares 0.00% apart, one class 0.00%, market cap 0.86% (shares outstanding as banked x the close of 2026-12-02)
- `15:13:00` ✅ GOOGL: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares 0.00% apart, one class 0.00%, market cap 1.47% (shares outstanding as banked x the close of 2026-12-02)
- `15:13:01` ✅ JPM: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares 0.00% apart, one class 0.00%, market cap 1.70% (shares outstanding as banked x the close of 2026-12-02)
- `15:13:02` ✅ SPY: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares both none apart, one class 0.44%, market cap both none (None)
- `15:13:03` ✅ QQQ: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares both none apart, one class 0.17%, market cap both none (None)
- `15:13:03` ✅ TLT: answered from the shelf; six plain fields equal Massive's live answer: 6; weighted shares both none apart, one class 0.32%, market cap both none (None)
- `15:13:04` ✅ the list of depositary receipts from the shelf: 379 tickers, Massive live 379, the same in the same order: True
## A3. the list as it would be the day Massive stops (rehearsed: as if the bank's list were frozen)

- `15:13:05` {"massive_list": 13271, "directory": 13266, "beside_the_directory": {"on_both": 13266, "only_massive": 5, "only_directory": 0, "type_rule_agrees": 12634, "exchange_agrees": 13266}, "from": "directory", "rows": 13266, "rows_massive_gave": 13266, "rows_the_directory_gave_earlier": 0, "new_from_the_directory": 0, "new_e_g": [], "gone": 5, "gone_e_g": ["BOW", "DV", "HZO", "VAL", "VAL.WS"], "massive_list_written": "2026-12-01T19:52+00:00", "directory_written": "2026-12-01T02:44+00:00", "frozen": true, "written": false}
- `15:13:05` ✅ the directory gives a list of 13266 tickers; 13266 rows are Massive's own, 0 new from the directory, 5 gone
- `15:13:05` the name rule for a NEW listing, scored on the 13266 tickers both lists hold: Massive's type on 12634 (95.2%); the exchange on 13266
## B. justhodl-exchange-bars 1.1.0: its own dry run on the 40 most traded coins of Massive's day files

- `15:13:39` in 34 s; FMP requests 37; symbols 43; the market read from Massive's files ['2026-11-22', '2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27', '2026-11-28', '2026-11-29', '2026-11-30', '2026-12-01']
- `15:13:39` what happened to each: {'kept': 34, 'left to the price bank': 6, 'no history at FMP': 3}
- `15:13:39`    no history at FMP: ['DRVUSD', 'UDCUSD', 'USDGUSD'] | not read: {} | refused: {} | a first fill that starts after a unit slip: {}
- `15:13:39`    e.g. {'USDTUSD': {'days': 1799, 'first': '2021-12-29', 'newest': '2026-12-01', 'added': 1799}, 'USTUSD': {'days': 1715, 'first': '2021-12-29', 'newest': '2026-12-01', 'added': 1715}, 'ZECUSD': {'days': 1799, 'first': '2021-12-29', 'newest': '2026-12-01', 'added': 1799}, 'USDCUSD': {'days': 1799, 'first': '2021-12-29', 'newest': '2026-12-01', 'added': 1799}, 'HYPEUSD': {'days': 728, 'first': '2024-12-04', 'newest': '2026-12-01', 'added': 728}, 'NEARUSD': {'days': 1799, 'first': '2021-12-29', 'newest': '2026-12-01', 'added': 1799}}
- `15:13:39` the day file: {"coins_with_a_history": 37, "massive_file_missing_days_running": 0, "built_beside_massive": ["2026-12-01", "2026-11-30"], "written_in_massives_place": [], "not_the_market": {}, "beside_massive": {"coins_built": 37, "coins_massive": 381, "on_both": 37, "close_within_1_percent": 36, "dollars_traded_over_massives_median": 12.93, "day": "2026-12-01"}}
- `15:13:39` ✅ every symbol was read inside the run's time
- `15:13:39` ✅ Massive files the day: a copy is built beside it (['2026-12-01', '2026-11-30']), nothing in its place; of 37 coins on both, the close is within 1% on 36; FMP's dollars traded are 12.93 times Massive's (median)
- `15:13:40`    X:BTCUSD 2026-12-01: ours {'T': 'X:BTCUSD', 'v': 513721.308444, 'o': 59546.79, 'c': 59623.97, 'h': 61411.73, 'l': 59205.61, 't': 1796169599999} | Massive o 59538 h 61549 l 59188.94 c 59626.54 v 19911.37675254 t 1796169599999
- `15:13:40`    X:ETHUSD 2026-12-01: ours {'T': 'X:ETHUSD', 'v': 2937273.942378, 'o': 1663.72, 'c': 1661.51, 'h': 1723.2, 'l': 1648.61, 't': 1796169599999} | Massive o 1663.5 h 1726.1 l 1646.62 c 1661.6 v 182832.33596004 t 1796169599999
- `15:13:40`    X:ZECUSD 2026-12-01: ours {'T': 'X:ZECUSD', 'v': 735223.602334, 'o': 843.48, 'c': 826.02, 'h': 881.44, 'l': 820.1, 't': 1796169599999} | Massive o 843.02 h 882.51 l 813 c 826 v 226463.5630786706 t 1796169599999
- `15:13:40`    X:HYPEUSD 2026-12-01: ours {'T': 'X:HYPEUSD', 'v': 17418001.373566, 'o': 67.959, 'c': 67.707, 'h': 72.029, 'l': 66.774, 't': 1796169599999} | Massive o 67.97 h 72.15 l 66.713 c 67.69 v 941007.6903110961 t 1796169599999
- `15:13:40` ✅ a row's stamp is Massive's own for that day (its last millisecond) on every coin both hold
- `15:13:40` the radar's own rule on each file: Massive's keeps 33 coins, the built one (40 coins asked) 32; of Massive's 33, 29 are in ours; Massive's not in ours: ['USDG', 'AERO', 'DRV', 'RLUSD']
- `15:13:40` ✗ 1 check(s) failed
