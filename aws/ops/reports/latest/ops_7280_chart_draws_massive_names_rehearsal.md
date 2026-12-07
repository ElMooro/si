# 7280 - which of Massive's names the chart draws - REHEARSAL: the chart's proxy answers these requests as if Massive were switched off, 2026-12-07 01:57 UTC (read only)

**Status:** success  
**Duration:** 353.2s  
**Finished:** 2026-12-07T02:03:40+00:00  

## Data

| drawn_crypto | drawn_fx | drawn_indices | drawn_otc | drawn_stocks | otc_route_asked | otc_route_fresh |
|---|---|---|---|---|---|---|
| 9 | 0 | 6 | 17 | 3 | 110 | 63 |

## Log
## 1. the directory's instruments

- `01:57:48` data/symdir/instruments.json.gz written 12-06 05:44 UTC: 56305 instruments; by market {'crypto': 625, 'fx': 1207, 'indices': 13492, 'otc': 18030, 'stocks': 13331, 'tv': 9620}; a row: ["AAPL", "Apple Inc", "XNAS", "cs", "stocks", 1.0]
- `01:57:48` coins: 625 in the list, 596 quoted in dollars, 88 of those on the chart's own coin tape (90 coins the chart keeps a bank of)
## 2. a real browser on the chart: each name opened as the search opens it

- `01:57:48` installing playwright
- `01:58:18` stocks: 3 of 3 sampled names drawn with a candle of the last 12 days
- `01:58:18`     ok  AAPL           11582 candles, newest 3.1 days old, source 'data/warm/tv-bars/universe/US__AAPL.json.gz', shown as AAPL | asked: /edgar-insiders/AAPL.json; /edgar-insiders/AMZN.json; /edgar-insiders/AVGO.json; /edgar-insiders/GOOGL.json
- `01:58:18`     ok  SPY            8518 candles, newest 3.1 days old, source 'data/warm/tv-bars/universe/US__SPY.json.gz', shown as SPY | asked: /aggTrades; /fmp; /ohlc [warehouse 5546 bars]; /ohlc [warehouse 6128 bars]
- `01:58:18`     ok  BRK.B          7693 candles, newest 3.1 days old, source 'data/warm/tv-bars/universe/US__BRK.B.json.gz', shown as BRK.B | asked: /aggTrades; /fmp; /ohlc [warehouse 4211 bars]; /ohlc [warehouse 6128 bars]
- `01:59:24` crypto: 9 of 22 sampled names drawn with a candle of the last 12 days
- `01:59:24`     ok  X:BTCUSD       4457 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/BTC.json.gz', shown as BTC-USD | asked: /aggTrades; /edgar-insiders/BRK.B.json; /fmp; /fundamentals
- `01:59:24`     ok  X:ETHUSD       3306 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/ETH.json.gz', shown as ETH-USD | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 4528 bars]; /ohlc [warehouse 261 bars]
- `01:59:24`     ok  X:SOLUSD       2392 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/SOL.json.gz', shown as SOL-USD | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 1086 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4993 bars]
- `01:59:24`     ok  X:DOGEUSD      3224 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/DOGE.json.gz', shown as DOGE-USD | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 4993 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 626 bars]
- `01:59:24`     ok  X:XRPUSD       3186 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/XRP.json.gz', shown as XRP-USD | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 408 bars]; /ohlc [warehouse 4547 bars]
- `01:59:24`     ok  X:TRXUSD       3250 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/TRX.json.gz', shown as TRX-USD | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3699 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4277 bars]
- `01:59:24`     --  X:00USD        NOT DRAWN: no change in 12 s | asked: /aggTrades; /edgar-insiders/AAOI.json; /edgar-insiders/ALAB.json; /edgar-insiders/AMAT.json
- `01:59:24`     ok  X:ARBUSD       1344 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/ARB.json.gz', shown as ARB-USD | asked: /edgar-insiders/ASR.json; /edgar-insiders/OMAB.json; /edgar-insiders/SEB.json; /fmp
- `01:59:24`     --  X:BNTUSD       NOT DRAWN: no change in 12 s | asked: /aggTrades; /edgar-insiders/FDX.json; /edgar-insiders/MXS.json; /edgar-insiders/NQDK.json
- `01:59:24`     ok  X:COMPUSD      2265 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/COMP.json.gz', shown as COMP-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3213 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4764 bars]; /ohlc [warehouse 3987 bars]
- `01:59:24`     --  X:DUSKUSD      NOT DRAWN: No bars for X:DUSKUSD — keeping COMP-USD | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3036 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4969 bars]
- `01:59:24`     --  X:FTMUSD       NOT DRAWN: No bars for X:FTMUSD — keeping COMP-USD | asked: /fmp; /ohlc [warehouse 4640 bars]; /ohlc [warehouse 4703 bars]; /ohlc [warehouse 5470 bars]
- `01:59:24`     --  X:HTXUSD       NOT DRAWN: No bars for X:HTXUSD — keeping COMP-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3416 bars]; /series; /yf-ohlc
- `01:59:24`     --  X:LCXUSD       NOT DRAWN: No bars for X:LCXUSD — keeping COMP-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 4445 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 5000 bars]; /quotes
- `01:59:24`     ok  X:MKRUSD       2013 candles, newest 3.1 days old, source 'data/warm/katlin/crypto-bars/MKR.json.gz', shown as MKR-USD | asked: /edgar-insiders/NDX.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3038 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 3717 bars]
- `01:59:24`     --  X:NXRAUSD      NOT DRAWN: No bars for X:NXRAUSD — keeping MKR-USD | asked: /aggTrades; /edgar-insiders/DRBG.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `01:59:24`     --  X:PRCLUSD      NOT DRAWN: No bars for X:PRCLUSD — keeping MKR-USD | asked: /edgar-insiders/NQGIT.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series
- `01:59:24`     --  X:RPLUSD       NOT DRAWN: No bars for X:RPLUSD — keeping MKR-USD | asked: /edgar-insiders/NQGXJP.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 2073 bars]
- `01:59:24`     --  X:SUNUSD       NOT DRAWN: No bars for X:SUNUSD — keeping MKR-USD | asked: /edgar-insiders/NQGXJP.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 3294 bars]
- `01:59:24`     --  X:UMAUSD       NOT DRAWN: No bars for X:UMAUSD — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series; /yf-ohlc
- `01:59:24`     --  X:WIFEUR       NOT DRAWN: No bars for X:WIFEUR — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 4082 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4791 bars]; /series
- `01:59:24`     --  X:ZUSDUSD      NOT DRAWN: No bars for X:ZUSDUSD — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 5000 bars]; /ohlc [warehouse 3803 bars]; /series
- `01:59:46` fx: 0 of 22 sampled names drawn with a candle of the last 12 days
- `01:59:46`     --  C:EURUSD       NOT DRAWN: No bars for C:EURUSD — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 4764 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 5000 bars]; /series
- `01:59:46`     --  C:USDJPY       NOT DRAWN: No bars for C:USDJPY — keeping MKR-USD | asked: /edgar-insiders/ADR.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 3398 bars]
- `01:59:46`     --  C:GBPUSD       NOT DRAWN: No bars for C:GBPUSD — keeping MKR-USD | asked: /fmp; /series; /yf-ohlc
- `01:59:46`     --  C:AUDJPY       NOT DRAWN: No bars for C:AUDJPY — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 3014 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4958 bars]
- `01:59:46`     --  C:USDMXN       NOT DRAWN: No bars for C:USDMXN — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 2247 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4792 bars]; /ohlc [warehouse 1557 bars]
- `01:59:46`     --  C:EURCHF       NOT DRAWN: No bars for C:EURCHF — keeping MKR-USD | asked: /edgar-insiders/NQCLSC.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 2916 bars]; /ohlc [warehouse 5296 bars]
- `01:59:46`     --  C:AEDAUD       NOT DRAWN: No bars for C:AEDAUD — keeping MKR-USD | asked: /edgar-insiders/NQCLSC.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 1713 bars]
- `01:59:46`     --  C:BDTUSD       NOT DRAWN: No bars for C:BDTUSD — keeping MKR-USD | asked: /edgar-insiders/NQCLSCT.json; /edgar-insiders/NQEM10.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `01:59:46`     --  C:CDFUSD       NOT DRAWN: No bars for C:CDFUSD — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series; /yf-ohlc
- `01:59:46`     --  C:CZKEUR       NOT DRAWN: No bars for C:CZKEUR — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series
- `01:59:46`     --  C:EURDZD       NOT DRAWN: No bars for C:EURDZD — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3526 bars]; /series; /yf-ohlc
- `01:59:46`     --  C:EURUYU       NOT DRAWN: No bars for C:EURUYU — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 3674 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4544 bars]; /series
- `01:59:46`     --  C:GBPMUR       NOT DRAWN: No bars for C:GBPMUR — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 4543 bars]; /ohlc [warehouse 3014 bars]; /series
- `01:59:46`     --  C:HTGGBP       NOT DRAWN: No bars for C:HTGGBP — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 1548 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 2494 bars]; /series
- `01:59:46`     --  C:JPYKRW       NOT DRAWN: No bars for C:JPYKRW — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 1141 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 1548 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 4544 bars]
- `01:59:46`     --  C:MWKZAR       NOT DRAWN: No bars for C:MWKZAR — keeping MKR-USD | asked: /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 1548 bars]; /series; /yf-ohlc
- `01:59:46`     --  C:NZDPKR       NOT DRAWN: No bars for C:NZDPKR — keeping MKR-USD | asked: /edgar-insiders/NQG4010.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 1262 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 1961 bars]
- `01:59:46`     --  C:SARUSD       NOT DRAWN: No bars for C:SARUSD — keeping MKR-USD | asked: /edgar-insiders/KRX.json; /edgar-insiders/NQEM30.json; /edgar-insiders/NQG4010.json; /fmp
- `01:59:46`     --  C:TRYJPY       NOT DRAWN: No bars for C:TRYJPY — keeping MKR-USD | asked: /edgar-insiders/KRX.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series
- `01:59:46`     --  C:USDINR       NOT DRAWN: No bars for C:USDINR — keeping MKR-USD | asked: /edgar-insiders/BKXTR.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [warehouse 2026 bars]
- `01:59:46`     --  C:XAGAUD       NOT DRAWN: No bars for C:XAGAUD — keeping MKR-USD | asked: /aggTrades; /edgar-insiders/BANK.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `01:59:46`     --  C:ZMWZAR       NOT DRAWN: No bars for C:ZMWZAR — keeping MKR-USD | asked: /edgar-insiders/BKX.json; /edgar-insiders/GBKX.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35` indices: 6 of 22 sampled names drawn with a candle of the last 12 days
- `02:00:35`     ok  I:SPX          14354 candles, newest 3.1 days old, source 'yahoo', shown as I:SPX | asked: /yf-ohlc
- `02:00:35`     ok  I:NDX          10375 candles, newest 3.1 days old, source 'yahoo', shown as I:NDX | asked: /aggTrades; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /yf-ohlc
- `02:00:35`     ok  I:DJI          8793 candles, newest 3.1 days old, source 'yahoo', shown as I:DJI | asked: /aggTrades; /edgar-insiders/KRZ.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     ok  I:VIX          9181 candles, newest 3.1 days old, source 'yahoo', shown as I:VIX | asked: /aggTrades; /edgar-insiders/BKO.json; /edgar-insiders/KRXTR.json; /fmp
- `02:00:35`     ok  I:RUT          9884 candles, newest 3.1 days old, source 'yahoo', shown as I:RUT | asked: /aggTrades; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /quote; /yf-ohlc
- `02:00:35`     ok  I:COMP         14076 candles, newest 3.1 days old, source 'yahoo', shown as I:COMP | asked: /aggTrades; /edgar-insiders/NQG3010.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:A1BSC        NOT DRAWN: No bars for I:A1BSC — keeping I:COMP | asked: /aggTrades; /edgar-insiders/B3010GI.json; /edgar-insiders/B3010PI.json; /edgar-insiders/NQG3010.json
- `02:00:35`     --  I:DJICA        NOT DRAWN: No bars for I:DJICA — keeping I:COMP | asked: /edgar-insiders/NQXAUB.json; /edgar-insiders/NQXAUBT.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:GLDPRO09     NOT DRAWN: No bars for I:GLDPRO09 — keeping I:COMP | asked: /edgar-insiders/GBKXN.json; /edgar-insiders/NQXAUBT.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:MSDETCGE     NOT DRAWN: No bars for I:MSDETCGE — keeping I:COMP | asked: /edgar-insiders/GBKXT.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series
- `02:00:35`     --  I:NDXT10NR     NOT DRAWN: No bars for I:NDXT10NR — keeping I:COMP | asked: /edgar-insiders/BKXNTR.json; /edgar-insiders/NQEM55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:NQCLSC       NOT DRAWN: No bars for I:NQCLSC — keeping I:COMP | asked: /edgar-insiders/CRSPMT1.json; /edgar-insiders/NQDM55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:NQDMEU5520LMT NOT DRAWN: No bars for I:NQDMEU5520LMT — keeping I:COMP | asked: /edgar-insiders/NQEU55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series
- `02:00:35`     --  I:NQEMEA45LMN  NOT DRAWN: No bars for I:NQEMEA45LMN — keeping I:COMP | asked: /edgar-insiders/NQEU55.json; /edgar-insiders/NQUSB55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:NQFRLCN      NOT DRAWN: No bars for I:NQFRLCN — keeping I:COMP | asked: /edgar-insiders/NQUSB55.json; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series; /yf-ohlc
- `02:00:35`     --  I:NQJP3030     NOT DRAWN: No bars for I:NQJP3030 — keeping I:COMP | asked: /aggTrades; /edgar-insiders/B55PI.json; /edgar-insiders/DWBM.json; /edgar-insiders/NQCN55.json
- `02:00:35`     --  I:NQNO45LMN    NOT DRAWN: No bars for I:NQNO45LMN — keeping I:COMP | asked: /edgar-insiders/NQCN55.json; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /yf-ohlc
- `02:00:35`     --  I:NQUSB303010  NOT DRAWN: No bars for I:NQUSB303010 — keeping I:COMP | asked: /edgar-insiders/NQCN55T.json; /edgar-insiders/NQDE55.json; /edgar-insiders/SX55PI.json; /fmp
- `02:00:35`     --  I:NQUSL20      NOT DRAWN: No bars for I:NQUSL20 — keeping I:COMP | asked: /edgar-insiders/NQDE55.json; /edgar-insiders/NQFI55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:NQUSS30302025T NOT DRAWN: No bars for I:NQUSS30302025T — keeping I:COMP | asked: /edgar-insiders/NQES55T.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /series
- `02:00:35`     --  I:OMXSSESGGI   NOT DRAWN: No bars for I:OMXSSESGGI — keeping I:COMP | asked: /edgar-insiders/NQES55.json; /edgar-insiders/NQG55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:00:35`     --  I:ZTWOIV       NOT DRAWN: No bars for I:ZTWOIV — keeping I:COMP | asked: /edgar-insiders/NQFR55.json; /edgar-insiders/NQG55.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:02:00` otc: 17 of 22 sampled names drawn with a candle of the last 12 days
- `02:02:00`     ok  NSRGY          7550 candles, newest 3.1 days old, source 'polygon+yahoo', shown as NSRGY | asked: /edgar-insiders/NQJP55.json; /edgar-insiders/NQJP55T.json; /edgar-insiders/NQKR55.json; /fmp
- `02:02:00`     ok  RHHBY          5839 candles, newest 3.1 days old, source 'polygon+yahoo', shown as RHHBY | asked: /aggTrades; /edgar-insiders/COST.json; /edgar-insiders/KO.json; /edgar-insiders/MO.json
- `02:02:00`     ok  TCEHY          4530 candles, newest 3.1 days old, source 'polygon+yahoo', shown as TCEHY | asked: /aggTrades; /edgar-insiders/ABBV.json; /edgar-insiders/AMGN.json; /edgar-insiders/JNJ.json
- `02:02:00`     ok  BYDDY          4251 candles, newest 3.1 days old, source 'polygon+yahoo', shown as BYDDY | asked: /aggTrades; /edgar-insiders/APP.json; /edgar-insiders/DIS.json; /edgar-insiders/GOOG.json
- `02:02:00`     ok  NTDOY          7518 candles, newest 3.1 days old, source 'polygon+yahoo', shown as NTDOY | asked: /aggTrades; /edgar-insiders/BYDDY.json; /edgar-insiders/HD.json; /edgar-insiders/LOW.json
- `02:02:00`     ok  SFTBY          3944 candles, newest 3.1 days old, source 'polygon+yahoo', shown as SFTBY | asked: /aggTrades; /edgar-insiders/AMD.json; /edgar-insiders/MU.json; /edgar-insiders/NQKR55N.json
- `02:02:00`     --  AAAIF          NOT DRAWN: No bars for AAAIF — keeping SFTBY | asked: /aggTrades; /edgar-insiders/NQHK55N.json; /edgar-insiders/NQHK55T.json; /edgar-insiders/NQMX55N.json
- `02:02:00`     ok  APULF          179 candles, newest 3.1 days old, source 'yahoo', shown as APULF | asked: /edgar-insiders/NQNL55.json; /edgar-insiders/NQTW55N.json; /edgar-insiders/NQUSS55.json; /fmp
- `02:02:00`     ok  BMVLF          50 candles, newest 3.1 days old, source 'yahoo', shown as BMVLF | asked: /aggTrades; /edgar-insiders/APULF.json; /fmp; /fundamentals
- `02:02:00`     ok  CNGKY          1393 candles, newest 3.1 days old, source 'polygon+yahoo', shown as CNGKY | asked: /aggTrades; /edgar-insiders/BMVLF.json; /edgar-insiders/NQCH55T.json; /edgar-insiders/NQLA55.json
- `02:02:00`     ok  EBLMY          1088 candles, newest 3.1 days old, source 'yahoo', shown as EBLMY | asked: /aggTrades; /edgar-insiders/AMT.json; /edgar-insiders/CNGKY.json; /edgar-insiders/EQIX.json
- `02:02:00`     ok  FUBAF          4539 candles, newest 3.1 days old, source 'polygon+yahoo', shown as FUBAF | asked: /aggTrades; /edgar-insiders/AMT.json; /edgar-insiders/EBLMY.json; /edgar-insiders/EQIX.json
- `02:02:00`     --  HMTOS          NOT DRAWN: No bars for HMTOS — keeping FUBAF | asked: /aggTrades; /edgar-insiders/CAT.json; /edgar-insiders/DE.json; /edgar-insiders/FUBAF.json
- `02:02:00`     ok  JANL           5730 candles, newest 3.1 days old, source 'polygon+yahoo', shown as JANL | asked: /aggTrades; /edgar-insiders/NQDM55N.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]
- `02:02:00`     ok  MAPGF          3685 candles, newest 3.1 days old, source 'polygon+yahoo', shown as MAPGF | asked: /aggTrades; /edgar-insiders/CSX.json; /edgar-insiders/DAL.json; /edgar-insiders/JANL.json
- `02:02:00`     --  MWSXS          NOT DRAWN: No bars for MWSXS — keeping MAPGF | asked: /aggTrades; /edgar-insiders/MAPGF.json; /edgar-insiders/VXEEM.json; /fmp
- `02:02:00`     ok  OZSC           2047 candles, newest 3.1 days old, source 'polygon+yahoo', shown as OZSC | asked: /edgar-insiders/VIX3M.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 2391 bars]
- `02:02:00`     ok  RDVWF          6107 candles, newest 3.1 days old, source 'polygon+yahoo', shown as RDVWF | asked: /aggTrades; /edgar-insiders/OZSC.json; /fmp; /fundamentals
- `02:02:00`     --  SHKBF          1107 candles, newest 245.1 days old, source 'polygon stand-in: fmp (warehouse empty)', shown as SHKBF | asked: /aggTrades; /edgar-insiders/CRWD.json; /edgar-insiders/PANW.json; /edgar-insiders/PLTR.json
- `02:02:00`     --  TAPHF          NOT DRAWN: No bars for TAPHF — keeping SHKBF | asked: /aggTrades; /edgar-insiders/NQG50.json; /edgar-insiders/SHKBF.json; /fmp
- `02:02:00`     ok  VEMLY          3927 candles, newest 3.1 days old, source 'polygon+yahoo', shown as VEMLY | asked: /edgar-insiders/DRBXUS.json; /fmp; /ohlc [polygon stand-in: fmp (warehouse empty) 0 bars]; /ohlc [polygon stand-in: fmp (warehouse empty) 3952 bars]
- `02:02:00`     ok  ZZZOF          2944 candles, newest 3.1 days old, source 'polygon+yahoo', shown as ZZZOF | asked: /aggTrades; /edgar-insiders/NQEM50.json; /edgar-insiders/NQJP10T.json; /edgar-insiders/VEMLY.json
## 3. the chart proxy's daily bars, asked directly

- `02:03:28` OTC names asked: 110 (a spread of the 18030 listed): 63 answered with at least 20 daily bars, the newest within 12 days = 57%
- `02:03:28`      63 fresh       polygon stand-in: fmp (warehouse empty)  e.g. ['ACRFF', 'APHBF', 'ARPC', 'AVCRF', 'BCKIF', 'BHILQ']
- `02:03:28`      45 none        no bars  e.g. ['AAAIF', 'AERGP', 'AHDCS', 'AHVCS', 'ALCTY', 'AMLDF']
- `02:03:28`       2 old or thin polygon stand-in: fmp (warehouse empty)  e.g. ['CADLF', 'NMMCF']
- `02:03:29`     AAPL   11757 bars, newest 2.5 days old, source 'warehouse'
- `02:03:30`     SPY    8521 bars, newest 2.5 days old, source 'warehouse'
- `02:03:31`     BRK.B  8058 bars, newest 2.5 days old, source 'warehouse'
- `02:03:31`     NSRGY  274 bars, newest 2.9 days old, source 'polygon stand-in: fmp (warehouse empty)'
- `02:03:32`     RHHBY  274 bars, newest 2.9 days old, source 'polygon stand-in: fmp (warehouse empty)'
- `02:03:33`     TCEHY  274 bars, newest 2.9 days old, source 'polygon stand-in: fmp (warehouse empty)'
- `02:03:34`     BYDDY  274 bars, newest 2.9 days old, source 'polygon stand-in: fmp (warehouse empty)'
- `02:03:35`     NTDOY  274 bars, newest 2.9 days old, source 'polygon stand-in: fmp (warehouse empty)'
- `02:03:36`     SFTBY  274 bars, newest 2.9 days old, source 'polygon stand-in: fmp (warehouse empty)'
## 4. what the warehouse and FMP's own lists keep

- `02:03:36` the FMP bank's folders that look like lists: ['actively-trading-list', 'available-countries', 'available-exchanges', 'available-industries', 'available-sectors', 'cik-list', 'commitment-of-traders-list', 'commodities-list', 'cryptocurrency-list', 'delisted-companies', 'earnings-transcript-list', 'etf-list', 'financial-statement-symbol-list', 'forex-list', 'index-list', 'insider-trading-search', 'sec-filings-search-form-type', 'standard-industrial-classification-list', 'stock-list', 'symbol-change'] (of 87 folders)
- `02:03:37` otc - price bank: AAAIF -; APHBF -; BLIDF -; CLWLS -; DRRSF -; FNRC -; HCIL -; ISGCF -; LIFZF -; MSKZS -; NWLTF -; PSYBF -; RWRDP -; SPXSY -
- `02:03:38` crypto - price bank / coin bank: X:BTCUSD -/kept (12-07); X:ETHUSD -/kept (12-07); X:SOLUSD -/kept (12-07); X:DOGEUSD -/kept (12-07); X:XRPUSD -/kept (12-07); X:TRXUSD -/kept (12-07); X:00USD kept (12-06)/-; X:ARBUSD kept (12-06)/-; X:BNTUSD -/kept (12-07); X:COMPUSD -/kept (12-07); X:DUSKUSD -/-; X:FTMUSD -/-; X:HTXUSD -/-; X:LCXUSD -/kept (12-07)
- `02:03:40` fx - price bank / coin bank: C:EURUSD kept (12-06)/-; C:USDJPY kept (12-06)/-; C:GBPUSD kept (12-06)/-; C:AUDJPY -/kept (12-07); C:USDMXN kept (12-06)/-; C:EURCHF -/-; C:AEDAUD -/-; C:BDTUSD kept (12-06)/-; C:CDFUSD kept (12-06)/-; C:CZKEUR -/-; C:EURDZD -/-; C:EURUYU -/-; C:GBPMUR -/-; C:HTGGBP -/-
- `02:03:40` indices - price bank: I:SPX kept (12-06); I:NDX kept (12-06); I:DJI kept (12-06); I:VIX kept (12-06); I:RUT kept (12-06); I:COMP -; I:A1BSC -; I:DJICA -
