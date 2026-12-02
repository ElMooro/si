# 7159 - sources to keep the list, the details and the coin file fresh without Massive (read-only), 2026-12-02T14:37+00:00

**Status:** success  
**Duration:** 15.8s  
**Finished:** 2026-12-02T14:37:47+00:00  

## Log
## 1. the list: Nasdaq Trader's directory beside Massive's list

- `14:37:32` the directory as kept: written 2026-12-01T02:44+00:00, 13306 lines, columns ['Nasdaq Traded', 'Symbol', 'Security Name', 'Listing Exchange', 'Market Category', 'ETF', 'Round Lot Size', 'Test Issue', 'Financial Status', 'CQS Symbol', 'NASDAQ Symbol', 'NextShares']
- `14:37:32` tickers: the directory 13266, Massive's list 13271 (written 2026-12-01T19:52+00:00); on both 13266; only the directory 0 []; only Massive 5 ['BOW', 'DV', 'HZO', 'VAL', 'VAL.WS']
- `14:37:32`    only Massive, by its type: {'CS': 4, 'WARRANT': 1}
- `14:37:32`    only the directory, as the name rule would type them: {}
- `14:37:32` the type told from the directory (ETF flag + words in the name) is Massive's type on 12591 of 13266 (94.9%)
- `14:37:32`    Massive ETF       5604 -> told as {'ETF': 5594, 'ETN': 7, 'CS': 3}
- `14:37:32`    Massive CS        5295 -> told as {'CS': 5065, 'FUND': 103, 'SP': 56, 'UNIT': 36, 'PFD': 33}
- `14:37:32`    Massive PFD        425 -> told as {'PFD': 394, 'UNIT': 15, 'CS': 11, 'SP': 4, 'FUND': 1}
- `14:37:32`    Massive WARRANT    416 -> told as {'WARRANT': 416}
- `14:37:32`    Massive ADRC       379 -> told as {'ADRC': 322, 'CS': 51, 'RIGHT': 3, 'UNIT': 2, 'PFD': 1}
- `14:37:32`    Massive FUND       329 -> told as {'FUND': 287, 'CS': 18, 'PFD': 14, 'SP': 10}
- `14:37:32`    Massive UNIT       300 -> told as {'UNIT': 265, 'WARRANT': 35}
- `14:37:32`    Massive SP         155 -> told as {'SP': 110, 'PFD': 17, 'FUND': 10, 'CS': 9, 'UNIT': 8}
- `14:37:32`    Massive RIGHT      122 -> told as {'RIGHT': 122}
- `14:37:32`    Massive ETS        106 -> told as {'ETF': 106}
- `14:37:32`    Massive ETV         90 -> told as {'ETF': 89, 'FUND': 1}
- `14:37:32`    Massive ETN         45 -> told as {'ETF': 16, 'ETN': 16, 'CS': 11, 'SP': 1, 'PFD': 1}
- `14:37:32` the ETF flag: the directory flags 5830, Massive types 5845 as exchange-traded products; flagged and typed so 5828; flagged only ['IPB', 'OBTC']; typed only ['AMUB', 'ATMP', 'BAR', 'BDCZ', 'DGP', 'DGZ', 'DJP', 'DZZ']
- `14:37:32` listing exchange letter -> Massive's primary_exchange: {('Q', 'XNAS'): 5598, ('N', 'XNYS'): 2873, ('P', 'ARCX'): 2779, ('Z', 'BATS'): 1681, ('A', 'XASE'): 309, ('F', 'None'): 26}
- `14:37:32`    told as common stock where Massive says otherwise, e.g. [('AGMB', 'ADRC', 'AgomAb Therapeutics NV - ADRs representing o'), ('AHLpD', 'PFD', 'Aspen Insurance Holdings Limited 5.625% Perp'), ('AKO.A', 'ADRC', 'Embotelladora Andina S.A. Common Stock'), ('AKO.B', 'ADRC', 'Embotelladora Andina S.A. Common Stock'), ('AMUB', 'ETN', 'ETRACS Alerian MLP Index ETN Series B due Ju'), ('ASA', 'FUND', 'ASA  Gold and Precious Metals Limited'), ('ASML', 'ADRC', 'ASML Holding N.V. - New York Registry Shares'), ('ASR', 'ADRC', 'Grupo Aeroportuario del Sureste, S.A. de C.V'), ('ATMP', 'ETF', 'iPath Select MLP ETN'), ('BBVA', 'ADRC', 'Banco Bilbao Vizcaya Argentaria S.A. Common '), ('BCS', 'ADRC', 'Barclays PLC Common Stock'), ('BCX', 'FUND', 'BlackRock Resources Common Shares of Benefic'), ('BDCZ', 'ETN', 'ETRACS MarketVector Business Development Com'), ('BP', 'ADRC', 'BP p.l.c. Common Stock')]
## 2. details: shares outstanding beside Massive's

- `14:37:32` FMP bank shares-float-all: [('2026-10-25.json.gz', 2047665, '10-25 16:28'), ('2026-10-25/p000.json.gz', 126151, '10-25 23:28'), ('2026-10-25/p001.json.gz', 120742, '10-25 23:28'), ('2026-10-25/p002.json.gz', 121692, '10-25 23:28')]
- `14:37:33`    shares-float-all/2026-10-25.json.gz: 88205 rows; fields ['date', 'floatShares', 'freeFloat', 'outstandingShares', 'symbol']
- `14:37:33` FMP's file gives a share count for 88203 symbols; 5254 of Massive's 5299 common stocks are in it
- `14:37:35` a SEC observation's fields: ['accession', 'concept_used', 'end', 'filed', 'form', 'fp', 'fy', 'val']
- `14:37:35` of 72 sampled common stocks: SEC share count for 50 (file missing for 1), FMP for 72
- `14:37:35` SEC's newest cover-page share count against Massive's weighted shares outstanding: n 50, median 0.13% apart, nine in ten within 78.0%, worst 1709%
- `14:37:35` FMP's outstanding shares against Massive's weighted shares outstanding: n 72, median 0.34% apart, nine in ten within 16.0%, worst 98%
- `14:37:35`    AAPL: Massive 14532182000 (class 14532182000) | SEC 14532259000 as of 2026-09-26 filed 2026-11-03 | FMP (14594180000.0, '2026-10-25 08:27:50')
- `14:37:35`    MSFT: Massive 7426194552 (class 7426194552) | SEC 7427000000 as of 2026-09-30 filed 2026-10-28 | FMP (7425545790.0, '2026-10-25 10:31:05')
- `14:37:35`    NVDA: Massive 24147000000 (class 24100000000) | SEC 24304000000 as of 2026-01-25 filed 2026-02-25 | FMP (24100000000.0, '2026-10-24 23:59:20')
- `14:37:35`    GOOGL: Massive 12294000000 (class 5888000000) | SEC 12230000000 as of 2026-06-30 filed 2026-07-23 | FMP (12179426294.0, '2026-10-25 08:35:05')
- `14:37:35`    BRK.B: Massive 2124519233 (class 1403805594) | SEC None as of None filed None | FMP (2140709706.0, '2026-10-25 05:51:25')
- `14:37:35`    JPM: Massive 2655609509 (class 2655609509) | SEC 2696200000 as of 2025-12-31 filed 2026-02-13 | FMP (2658190000.0, '2026-10-25 03:20:00')
- `14:37:35`    XOM: Massive 4079222444 (class None) | SEC 4079000000 as of 2026-09-30 filed 2026-11-02 | FMP (4111911960.0, '2026-10-24 20:33:25')
- `14:37:35`    KO: Massive 4301902335 (class 4301902335) | SEC None as of None filed None | FMP (4302549243.0, '2026-10-25 10:01:00')
- `14:37:35`    TSLA: Massive 3952757946 (class 3952757946) | SEC 3953000000 as of 2026-09-30 filed 2026-10-22 | FMP (3952730014.0, '2026-10-24 19:36:00')
- `14:37:35`    PLTR: Massive 2409497474 (class 2300713329) | SEC 2409153000 as of 2026-09-30 filed 2026-11-03 | FMP (2300710000.0, '2026-10-25 11:06:40')
- `14:37:35`    META: Massive 2556241253 (class 2214472367) | SEC None as of None filed None | FMP (2547506148.0, '2026-10-25 10:06:31')
- `14:37:35`    V: Massive 1865800052 (class 1724473215) | SEC None as of None filed None | FMP (1867047341.0, '2026-10-24 19:57:35')
- `14:37:35` the SEC fundamentals files of the sample: 71 there, age in days median 38, oldest 61
## 3. the coin file: built from the FMP price bank, beside Massive's file of that day

- `14:37:39` the FMP price bank keeps 476 histories named <coin>USD, 352 written in the last two days
- `14:37:45` 2026-12-01: Massive's file 358 coins against the dollar, FMP's histories 287 with that day; on both 50; close within 1% on 41
- `14:37:45`    FMP 'volume' / Massive 'v' (coins): median 0.659, quartiles 0.051 .. 5.17 | FMP 'volume' / (Massive v x close) (dollars): median 16.5, quartiles 1.09 .. 58.2
- `14:37:45`    Massive's 40 largest by money traded: 6 are in FMP's histories; missing ['BTCUSD', 'USDTUSD', 'ETHUSD', 'ZECUSD', 'USDCUSD', 'SOLUSD', 'XRPUSD', 'HYPEUSD', 'USTUSD', 'NEARUSD', 'TRUMPUSD', 'LTCUSD']
- `14:37:45` 2026-11-30: Massive's file 361 coins against the dollar, FMP's histories 343 with that day; on both 49; close within 1% on 46
- `14:37:45`    FMP 'volume' / Massive 'v' (coins): median 0.955, quartiles 0.111 .. 3.31 | FMP 'volume' / (Massive v x close) (dollars): median 17.6, quartiles 4.15 .. 48.9
- `14:37:45`    Massive's 40 largest by money traded: 5 are in FMP's histories; missing ['BTCUSD', 'USDTUSD', 'ETHUSD', 'ZECUSD', 'USDCUSD', 'XRPUSD', 'SOLUSD', 'HYPEUSD', 'USTUSD', 'NEARUSD', 'USDGUSD', 'XMRUSD']
## 4. ratios: what is already here to work them out for free

- `14:37:45` the SEC fundamentals index (written 2026-11-29T06:14+00:00): keys ['generated_at', 'n_tickers', 'schema_version', 'tickers']
- `14:37:45`    {"generated_at": "2026-11-29T06:14:09+00:00", "schema_version": "1.0", "n_tickers": 6039}
- `14:37:45`    tickers: 6039 entries
- `14:37:47` SEC fundamentals files: 6040; AAPL written 2026-11-22T06:00+00:00, 5404 observations in 26 concepts; its last three diluted-EPS observations: [{"val": 6.88, "end": "2026-06-27", "filed": "2026-07-31", "form": "10-Q", "fy": 2026, "fp": "Q3", "accession": "0000320193-26-000020", "concept_used": "EarningsPerShareDiluted"}, {"val": 2.02, "end": "2026-06-27", "filed": "2026-07-31", "form": "10-Q", "fy": 2026, "fp": "Q3", "accession": "0000320193-26-000020", "concept_used": "EarningsPerShareDiluted"}, {"val": 8.98, "end": "2026-09-26", "filed": "2026-11-03", "form": "10-K", "fy": 2026, "fp": "FY", "accession": "0000320193-26-000026", "concept_used": "EarningsPerShareDiluted"}]
- `14:37:47` FMP bank actively-trading-list: [('daily/2026-10-25.json.gz', 1135917, '10-25 23:14'), ('daily/2026-10-27.json.gz', 1132595, '10-27 23:27'), ('daily/2026-10-28.json.gz', 1134146, '10-28 02:55')]
- `14:37:47` FMP bank etf-list: [('daily/2026-10-25.json.gz', 254128, '10-25 23:27'), ('daily/2026-10-27.json.gz', 254360, '10-27 23:27'), ('daily/2026-10-28.json.gz', 254447, '10-28 02:55')]
- `14:37:47` FMP bank senate-profile: [('2026-10-25.json.gz', 15228, '10-25 19:03'), ('2026-10-30.json.gz', 15228, '10-30 02:59'), ('2026-10-31.json.gz', 15228, '10-31 02:59')]
- `14:37:47` FMP bank stock-list: [('daily/2026-10-25.json.gz', 1547913, '10-25 23:27'), ('daily/2026-10-27.json.gz', 1550590, '10-27 23:27'), ('daily/2026-10-28.json.gz', 1551966, '10-28 02:55')]
- `14:37:47` ✅ read
