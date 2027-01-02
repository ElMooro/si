# 7279 - which of Massive's names the chart draws - as the site is today, 2026-12-07 01:51 UTC (read only)

**Status:** success  
**Duration:** 324.5s  
**Finished:** 2026-12-07T01:56:59+00:00  

## Data

| drawn_crypto | drawn_fx | drawn_indices | drawn_otc | drawn_stocks | otc_route_asked | otc_route_fresh |
|---|---|---|---|---|---|---|
| 9 | 0 | 6 | 17 | 3 | 110 | 32 |

## Log
## 1. the directory's instruments

- `01:51:35` data/symdir/instruments.json.gz written 12-06 05:44 UTC: 56305 instruments; by market {'crypto': 625, 'fx': 1207, 'indices': 13492, 'otc': 18030, 'stocks': 13331, 'tv': 9620}; a row: ["AAPL", "Apple Inc", "XNAS", "cs", "stocks", 1.0]
- `01:51:35` coins: 625 in the list, 596 quoted in dollars, 88 of those on the chart's own coin tape (90 coins the chart keeps a bank of)
## 2. a real browser on the chart: each name opened as the search opens it

- `01:51:35` installing playwright
- `01:52:14` stocks: 3 of 3 sampled names drawn with a candle of the last 12 days
- `01:52:14`     ok  AAPL           11582 candles, newest 3.1 days old, source 'data/warm/tv-bars/universe/US__AAPL.json.gz', shown as AAPL | asked: /aggTrades; /edgar-insiders/AAPL.json; /fmp; /fundamentals
- `01:52:14`     ok  SPY            8518 candles, newest 3.1 days old, source 'data/warm/tv-bars/universe/US__SPY.json.gz', shown as SPY | asked: /aggTrades; /edgar-insiders/AMD.json; /edgar-insiders/AMZN.json; /edgar-insiders/AVGO.json
- `01:52:14`     ok  BRK.B          7693 candles, newest 3.1 days old, source 'data/warm/tv-bars/universe/US__BRK.B.json.gz', shown as BRK.B | asked: /fmp; /ohlc [warehouse 300 bars]; /ohlc [warehouse 4519 bars]; /ohlc [warehouse 5610 bars]
- `01:53:13` crypto: 9 of 22 sampled names drawn with a candle of the last 12 days
- `01:53:13`     ok  X:BTCUSD       4457 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/BTC.json.gz', shown as BTC-USD | asked: /aggTrades; /edgar-insiders/BRK.B.json; /fmp; /fundamentals
- `01:53:13`     ok  X:ETHUSD       3306 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/ETH.json.gz', shown as ETH-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 1086 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:53:13`     ok  X:SOLUSD       2392 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/SOL.json.gz', shown as SOL-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [polygon (warehouse empty) 683 bars]
- `01:53:13`     ok  X:DOGEUSD      3224 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/DOGE.json.gz', shown as DOGE-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 408 bars]; /ohlc [polygon (warehouse empty) 626 bars]
- `01:53:13`     ok  X:XRPUSD       3186 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/XRP.json.gz', shown as XRP-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [warehouse 4547 bars]
- `01:53:13`     ok  X:TRXUSD       3250 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/TRX.json.gz', shown as TRX-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [warehouse 2128 bars]
- `01:53:13`     --  X:00USD        NOT DRAWN: no change in 12 s | asked: /aggTrades; /edgar-insiders/AAOI.json; /edgar-insiders/ALAB.json; /edgar-insiders/AMAT.json
- `01:53:13`     ok  X:ARBUSD       1344 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/ARB.json.gz', shown as ARB-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [polygon (warehouse empty) 980 bars]
- `01:53:13`     --  X:BNTUSD       NOT DRAWN: No bars for X:BNTUSD — keeping ARB-USD | asked: /aggTrades; /edgar-insiders/DRBG.json; /edgar-insiders/NDX.json; /edgar-insiders/NQGIT.json
- `01:53:13`     ok  X:COMPUSD      2265 candles, newest 0.1 days old, source 'data/warm/katlin/crypto-bars/COMP.json.gz', shown as COMP-USD | asked: /edgar-insiders/NQGIT.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:53:13`     --  X:DUSKUSD      NOT DRAWN: No bars for X:DUSKUSD — keeping COMP-USD | asked: /aggTrades; /edgar-insiders/NQGXJP.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:53:13`     --  X:FTMUSD       NOT DRAWN: No bars for X:FTMUSD — keeping COMP-USD | asked: /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [warehouse 3803 bars]
- `01:53:13`     --  X:HTXUSD       NOT DRAWN: No bars for X:HTXUSD — keeping COMP-USD | asked: /edgar-insiders/ADR.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:53:13`     --  X:LCXUSD       NOT DRAWN: No bars for X:LCXUSD — keeping COMP-USD | asked: /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [warehouse 1557 bars]
- `01:53:13`     ok  X:MKRUSD       2013 candles, newest 3.1 days old, source 'data/warm/katlin/crypto-bars/MKR.json.gz', shown as MKR-USD | asked: /aggTrades; /edgar-insiders/NQCLSC.json; /edgar-insiders/NQCLSCT.json; /edgar-insiders/NQEM10.json
- `01:53:13`     --  X:NXRAUSD      NOT DRAWN: No bars for X:NXRAUSD — keeping MKR-USD | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 1174 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:53:13`     --  X:PRCLUSD      NOT DRAWN: No bars for X:PRCLUSD — keeping MKR-USD | asked: /fmp; /ohlc [polygon (warehouse empty) 1141 bars]; /ohlc [polygon (warehouse empty) 1174 bars]; /ohlc [polygon (warehouse empty) 968 bars]
- `01:53:13`     --  X:RPLUSD       NOT DRAWN: No bars for X:RPLUSD — keeping MKR-USD | asked: /fmp; /ohlc [polygon (warehouse empty) 1254 bars]; /series; /yf-ohlc
- `01:53:13`     --  X:SUNUSD       NOT DRAWN: No bars for X:SUNUSD — keeping MKR-USD | asked: /edgar-insiders/KRX.json; /edgar-insiders/NQEM30.json; /edgar-insiders/NQG4010.json; /fmp
- `01:53:13`     --  X:UMAUSD       NOT DRAWN: No bars for X:UMAUSD — keeping MKR-USD | asked: /edgar-insiders/BKXTR.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /series
- `01:53:13`     --  X:WIFEUR       NOT DRAWN: No bars for X:WIFEUR — keeping MKR-USD | asked: /edgar-insiders/BANK.json; /edgar-insiders/BKX.json; /edgar-insiders/GBKX.json; /fmp
- `01:53:13`     --  X:ZUSDUSD      NOT DRAWN: No bars for X:ZUSDUSD — keeping MKR-USD | asked: /edgar-insiders/BKO.json; /edgar-insiders/KRXTR.json; /edgar-insiders/KRZ.json; /fmp
- `01:53:36` fx: 0 of 22 sampled names drawn with a candle of the last 12 days
- `01:53:36`     --  C:EURUSD       NOT DRAWN: No bars for C:EURUSD — keeping MKR-USD | asked: /edgar-insiders/B3010GI.json; /edgar-insiders/B3010PI.json; /edgar-insiders/BKO.json; /edgar-insiders/NQG3010.json
- `01:53:36`     --  C:USDJPY       NOT DRAWN: No bars for C:USDJPY — keeping MKR-USD | asked: /edgar-insiders/B3010GI.json; /edgar-insiders/NQXAUB.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:53:36`     --  C:GBPUSD       NOT DRAWN: No bars for C:GBPUSD — keeping MKR-USD | asked: /edgar-insiders/GBKXN.json; /edgar-insiders/GBKXT.json; /edgar-insiders/NQXAUBT.json; /fmp
- `01:53:36`     --  C:AUDJPY       NOT DRAWN: No bars for C:AUDJPY — keeping MKR-USD | asked: /edgar-insiders/BKXNTR.json; /edgar-insiders/CRSPMT1.json; /edgar-insiders/GBKXT.json; /edgar-insiders/NQDM55.json
- `01:53:36`     --  C:USDMXN       NOT DRAWN: No bars for C:USDMXN — keeping MKR-USD | asked: /edgar-insiders/NQEU55.json; /edgar-insiders/NQUSB55.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:53:36`     --  C:EURCHF       NOT DRAWN: No bars for C:EURCHF — keeping MKR-USD | asked: /edgar-insiders/B55PI.json; /edgar-insiders/DWBM.json; /edgar-insiders/NQCN55.json; /edgar-insiders/NQCN55T.json
- `01:53:36`     --  C:AEDAUD       NOT DRAWN: No bars for C:AEDAUD — keeping MKR-USD | asked: /edgar-insiders/NQDE55.json; /edgar-insiders/SX55PI.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:53:36`     --  C:BDTUSD       NOT DRAWN: No bars for C:BDTUSD — keeping MKR-USD | asked: /edgar-insiders/NQES55.json; /edgar-insiders/NQES55T.json; /edgar-insiders/NQFI55.json; /fmp
- `01:53:36`     --  C:CDFUSD       NOT DRAWN: No bars for C:CDFUSD — keeping MKR-USD | asked: /edgar-insiders/NQFR55.json; /edgar-insiders/NQG55.json; /edgar-insiders/NQJP55.json; /fmp
- `01:53:36`     --  C:CZKEUR       NOT DRAWN: No bars for C:CZKEUR — keeping MKR-USD | asked: /edgar-insiders/NQJP55T.json; /edgar-insiders/NQKR55.json; /edgar-insiders/NQKR55T.json; /fmp
- `01:53:36`     --  C:EURDZD       NOT DRAWN: No bars for C:EURDZD — keeping MKR-USD | asked: /edgar-insiders/NQFI55N.json; /edgar-insiders/NQIN55.json; /edgar-insiders/NQIN55T.json; /fmp
- `01:53:36`     --  C:EURUYU       NOT DRAWN: No bars for C:EURUYU — keeping MKR-USD | asked: /edgar-insiders/NQFI55T.json; /edgar-insiders/NQG55T.json; /edgar-insiders/NQHK55.json; /fmp
- `01:53:36`     --  C:GBPMUR       NOT DRAWN: No bars for C:GBPMUR — keeping MKR-USD | asked: /edgar-insiders/NQFR55T.json; /edgar-insiders/NQG55N.json; /edgar-insiders/NQJP55N.json; /fmp
- `01:53:36`     --  C:HTGGBP       NOT DRAWN: No bars for C:HTGGBP — keeping MKR-USD | asked: /edgar-insiders/NQKR55N.json; /edgar-insiders/NQMX55N.json; /edgar-insiders/NQMX55T.json; /fmp
- `01:53:36`     --  C:JPYKRW       NOT DRAWN: No bars for C:JPYKRW — keeping MKR-USD | asked: /edgar-insiders/NQHK55N.json; /edgar-insiders/NQHK55T.json; /edgar-insiders/NQNL55.json; /fmp
- `01:53:36`     --  C:MWKZAR       NOT DRAWN: No bars for C:MWKZAR — keeping MKR-USD | asked: /edgar-insiders/NQTW55N.json; /edgar-insiders/NQUSL55.json; /edgar-insiders/NQUSS55.json; /fmp
- `01:53:36`     --  C:NZDPKR       NOT DRAWN: No bars for C:NZDPKR — keeping MKR-USD | asked: /edgar-insiders/NQCH55T.json; /edgar-insiders/NQLA55.json; /edgar-insiders/NQNA55.json; /fmp
- `01:53:36`     --  C:SARUSD       NOT DRAWN: No bars for C:SARUSD — keeping MKR-USD | asked: /edgar-insiders/NQNA55.json; /edgar-insiders/NQNL55T.json; /edgar-insiders/NQSG55N.json; /fmp
- `01:53:36`     --  C:TRYJPY       NOT DRAWN: No bars for C:TRYJPY — keeping MKR-USD | asked: /edgar-insiders/NQEM55N.json; /edgar-insiders/NQEM55T.json; /edgar-insiders/NQNA55T.json; /fmp
- `01:53:36`     --  C:USDINR       NOT DRAWN: No bars for C:USDINR — keeping MKR-USD | asked: /edgar-insiders/NQDM55N.json; /edgar-insiders/NQNL55N.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:53:36`     --  C:XAGAUD       NOT DRAWN: No bars for C:XAGAUD — keeping MKR-USD | asked: /aggTrades; /edgar-insiders/VXEEM.json; /fmp; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:53:36`     --  C:ZMWZAR       NOT DRAWN: No bars for C:ZMWZAR — keeping MKR-USD | asked: /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]; /ohlc [warehouse 4284 bars]
- `01:54:32` indices: 6 of 22 sampled names drawn with a candle of the last 12 days
- `01:54:32`     ok  I:SPX          14354 candles, newest 3.1 days old, source 'yahoo', shown as I:SPX | asked: /edgar-insiders/VIX3M.json; /fmp; /yf-ohlc
- `01:54:32`     ok  I:NDX          10375 candles, newest 3.1 days old, source 'yahoo', shown as I:NDX | asked: /aggTrades; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]; /quote
- `01:54:32`     ok  I:DJI          8793 candles, newest 3.1 days old, source 'yahoo', shown as I:DJI | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:54:32`     ok  I:VIX          9181 candles, newest 3.1 days old, source 'yahoo', shown as I:VIX | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /quote
- `01:54:32`     ok  I:RUT          9884 candles, newest 3.1 days old, source 'yahoo', shown as I:RUT | asked: /aggTrades; /edgar-insiders/QAUTOX.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:54:32`     ok  I:COMP         14076 candles, newest 3.1 days old, source 'yahoo', shown as I:COMP | asked: /aggTrades; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:54:32`     --  I:A1BSC        NOT DRAWN: No bars for I:A1BSC — keeping I:COMP | asked: /aggTrades; /edgar-insiders/NQG50.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:54:32`     --  I:DJICA        NOT DRAWN: No bars for I:DJICA — keeping I:COMP | asked: /edgar-insiders/DRBXUS.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]
- `01:54:32`     --  I:GLDPRO09     NOT DRAWN: No bars for I:GLDPRO09 — keeping I:COMP | asked: /edgar-insiders/NQEM50.json; /edgar-insiders/NQJP10T.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:54:32`     --  I:MSDETCGE     NOT DRAWN: No bars for I:MSDETCGE — keeping I:COMP | asked: /edgar-insiders/APO.json; /edgar-insiders/BLK.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:54:32`     --  I:NDXT10NR     NOT DRAWN: No bars for I:NDXT10NR — keeping I:COMP | asked: /aggTrades; /edgar-insiders/NQHKHKD.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:54:32`     --  I:NQCLSC       NOT DRAWN: No bars for I:NQCLSC — keeping I:COMP | asked: /edgar-insiders/CRSPMC1.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1238 bars]
- `01:54:32`     --  I:NQDMEU5520LMT NOT DRAWN: No bars for I:NQDMEU5520LMT — keeping I:COMP | asked: /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [polygon (warehouse empty) 1254 bars]; /series; /yf-ohlc
- `01:54:32`     --  I:NQEMEA45LMN  NOT DRAWN: No bars for I:NQEMEA45LMN — keeping I:COMP | asked: /series
- `01:54:32`     --  I:NQFRLCN      NOT DRAWN: No bars for I:NQFRLCN — keeping I:COMP | asked: /series
- `01:54:32`     --  I:NQJP3030     NOT DRAWN: No bars for I:NQJP3030 — keeping I:COMP | asked: /series
- `01:54:32`     --  I:NQNO45LMN    NOT DRAWN: No bars for I:NQNO45LMN — keeping I:COMP | asked: /series
- `01:54:32`     --  I:NQUSB303010  NOT DRAWN: No bars for I:NQUSB303010 — keeping I:COMP | asked: /series
- `01:54:32`     --  I:NQUSL20      NOT DRAWN: No bars for I:NQUSL20 — keeping I:COMP | asked: 
- `01:54:32`     --  I:NQUSS30302025T NOT DRAWN: No bars for I:NQUSS30302025T — keeping I:COMP | asked: /series
- `01:54:32`     --  I:OMXSSESGGI   NOT DRAWN: No bars for I:OMXSSESGGI — keeping I:COMP | asked: /series
- `01:54:32`     --  I:ZTWOIV       NOT DRAWN: No bars for I:ZTWOIV — keeping I:COMP | asked: /series
- `01:55:50` otc: 17 of 22 sampled names drawn with a candle of the last 12 days
- `01:55:50`     ok  NSRGY          7550 candles, newest 3.1 days old, source 'polygon+yahoo', shown as NSRGY | asked: /ohlc [polygon (warehouse empty) 1234 bars]; /yf-ohlc
- `01:55:50`     ok  RHHBY          5839 candles, newest 3.1 days old, source 'polygon+yahoo', shown as RHHBY | asked: /aggTrades; /edgar-insiders/COST.json; /edgar-insiders/KO.json; /edgar-insiders/MO.json
- `01:55:50`     ok  TCEHY          4247 candles, newest 3.1 days old, source 'polygon+yahoo', shown as TCEHY | asked: /aggTrades; /edgar-insiders/ABBV.json; /edgar-insiders/AMGN.json; /edgar-insiders/JNJ.json
- `01:55:50`     ok  BYDDY          4247 candles, newest 3.1 days old, source 'polygon+yahoo', shown as BYDDY | asked: /aggTrades; /edgar-insiders/APP.json; /edgar-insiders/DIS.json; /edgar-insiders/GOOG.json
- `01:55:50`     ok  NTDOY          7518 candles, newest 3.1 days old, source 'polygon+yahoo', shown as NTDOY | asked: /aggTrades; /edgar-insiders/BYDDY.json; /edgar-insiders/HD.json; /edgar-insiders/LOW.json
- `01:55:50`     ok  SFTBY          3944 candles, newest 3.1 days old, source 'polygon+yahoo', shown as SFTBY | asked: /aggTrades; /edgar-insiders/NTDOY.json; /fmp; /ohlc [polygon (warehouse empty) 1234 bars]
- `01:55:50`     --  AAAIF          NOT DRAWN: No bars for AAAIF — keeping SFTBY | asked: /aggTrades; /edgar-insiders/SFTBY.json; /fmp; /fundamentals
- `01:55:50`     ok  APULF          179 candles, newest 3.1 days old, source 'yahoo', shown as APULF | asked: /fmp; /fundamentals; /ohlc [polygon (warehouse empty) 1 bars]; /yf-ohlc
- `01:55:50`     ok  BMVLF          55 candles, newest 3.1 days old, source 'polygon+yahoo', shown as BMVLF | asked: /aggTrades; /edgar-insiders/APULF.json; /fmp; /ohlc [polygon (warehouse empty) 0 bars]
- `01:55:50`     ok  CNGKY          855 candles, newest 3.1 days old, source 'polygon+yahoo', shown as CNGKY | asked: /aggTrades; /edgar-insiders/BMVLF.json; /fmp; /fundamentals
- `01:55:50`     ok  EBLMY          1088 candles, newest 3.1 days old, source 'polygon+yahoo', shown as EBLMY | asked: /aggTrades; /edgar-insiders/AMT.json; /edgar-insiders/CNGKY.json; /edgar-insiders/EQIX.json
- `01:55:50`     ok  FUBAF          3488 candles, newest 3.1 days old, source 'polygon+yahoo', shown as FUBAF | asked: /aggTrades; /edgar-insiders/EBLMY.json; /fmp; /fundamentals
- `01:55:50`     --  HMTOS          NOT DRAWN: No bars for HMTOS — keeping FUBAF | asked: /aggTrades; /edgar-insiders/CAT.json; /edgar-insiders/DE.json; /edgar-insiders/FUBAF.json
- `01:55:50`     ok  JANL           5730 candles, newest 3.1 days old, source 'polygon+yahoo', shown as JANL | asked: /ohlc [polygon (warehouse empty) 288 bars]; /yf-ohlc
- `01:55:50`     ok  MAPGF          3555 candles, newest 3.1 days old, source 'polygon+yahoo', shown as MAPGF | asked: /aggTrades; /edgar-insiders/CSX.json; /edgar-insiders/DAL.json; /edgar-insiders/JANL.json
- `01:55:50`     --  MWSXS          NOT DRAWN: No bars for MWSXS — keeping MAPGF | asked: /aggTrades; /edgar-insiders/CSX.json; /edgar-insiders/MAPGF.json; /fmp
- `01:55:50`     ok  OZSC           2047 candles, newest 3.1 days old, source 'polygon+yahoo', shown as OZSC | asked: /ohlc [polygon (warehouse empty) 1214 bars]; /yf-ohlc
- `01:55:50`     ok  RDVWF          6106 candles, newest 3.1 days old, source 'polygon+yahoo', shown as RDVWF | asked: /aggTrades; /edgar-insiders/OZSC.json; /fmp; /fundamentals
- `01:55:50`     --  SHKBF          NOT DRAWN: No bars for SHKBF — keeping RDVWF | asked: /aggTrades; /edgar-insiders/CRWD.json; /edgar-insiders/PANW.json; /edgar-insiders/PLTR.json
- `01:55:50`     --  TAPHF          NOT DRAWN: No bars for TAPHF — keeping RDVWF | asked: /ohlc [polygon (warehouse empty) 0 bars]; /ohlc [warehouse 2026 bars]; /yf-ohlc
- `01:55:50`     ok  VEMLY          3694 candles, newest 3.1 days old, source 'polygon+yahoo', shown as VEMLY | asked: /ohlc [polygon (warehouse empty) 434 bars]; /yf-ohlc
- `01:55:50`     ok  ZZZOF          2944 candles, newest 3.1 days old, source 'polygon+yahoo', shown as ZZZOF | asked: /aggTrades; /edgar-insiders/VEMLY.json; /fmp; /fundamentals
## 3. the chart proxy's daily bars, asked directly

- `01:56:53` OTC names asked: 110 (a spread of the 18030 listed): 32 answered with at least 20 daily bars, the newest within 12 days = 29%
- `01:56:53`      48 old or thin polygon (warehouse empty)  e.g. ['ACRFF', 'AHDCS', 'APHBF', 'ARPC', 'AVCRF', 'CADLF']
- `01:56:53`      32 fresh       polygon (warehouse empty)  e.g. ['BCKIF', 'BHILQ', 'BLIDF', 'BTBIF', 'CCGPY', 'CNPRF']
- `01:56:53`      30 none        no bars  e.g. ['AAAIF', 'AERGP', 'AHVCS', 'ALCTY', 'AMLDF', 'ASUTZ']
- `01:56:53`     AAPL   11757 bars, newest 2.5 days old, source 'warehouse'
- `01:56:54`     SPY    8521 bars, newest 2.5 days old, source 'warehouse'
- `01:56:54`     BRK.B  8058 bars, newest 2.5 days old, source 'warehouse'
- `01:56:54`     NSRGY  274 bars, newest 2.9 days old, source 'polygon (warehouse empty)'
- `01:56:55`     RHHBY  274 bars, newest 2.9 days old, source 'polygon (warehouse empty)'
- `01:56:55`     TCEHY  274 bars, newest 2.9 days old, source 'polygon (warehouse empty)'
- `01:56:56`     BYDDY  274 bars, newest 2.9 days old, source 'polygon (warehouse empty)'
- `01:56:56`     NTDOY  274 bars, newest 2.9 days old, source 'polygon (warehouse empty)'
- `01:56:57`     SFTBY  274 bars, newest 2.9 days old, source 'polygon (warehouse empty)'
## 4. what the warehouse and FMP's own lists keep

- `01:56:57` the FMP bank's folders that look like lists: ['actively-trading-list', 'available-countries', 'available-exchanges', 'available-industries', 'available-sectors', 'cik-list', 'commitment-of-traders-list', 'commodities-list', 'cryptocurrency-list', 'delisted-companies', 'earnings-transcript-list', 'etf-list', 'financial-statement-symbol-list', 'forex-list', 'index-list', 'insider-trading-search', 'sec-filings-search-form-type', 'standard-industrial-classification-list', 'stock-list', 'symbol-change'] (of 87 folders)
- `01:56:57` otc - price bank: AAAIF -; APHBF -; BLIDF -; CLWLS -; DRRSF -; FNRC -; HCIL -; ISGCF -; LIFZF -; MSKZS -; NWLTF -; PSYBF -; RWRDP -; SPXSY -
- `01:56:58` crypto - price bank / coin bank: X:BTCUSD -/kept (12-07); X:ETHUSD -/kept (12-07); X:SOLUSD -/kept (12-07); X:DOGEUSD -/kept (12-07); X:XRPUSD -/kept (12-07); X:TRXUSD -/kept (12-07); X:00USD kept (12-06)/-; X:ARBUSD kept (12-06)/-; X:BNTUSD -/kept (12-07); X:COMPUSD -/kept (12-07); X:DUSKUSD -/-; X:FTMUSD -/-; X:HTXUSD -/-; X:LCXUSD -/kept (12-07)
- `01:56:59` fx - price bank / coin bank: C:EURUSD kept (12-06)/-; C:USDJPY kept (12-06)/-; C:GBPUSD kept (12-06)/-; C:AUDJPY -/kept (12-07); C:USDMXN kept (12-06)/-; C:EURCHF -/-; C:AEDAUD -/-; C:BDTUSD kept (12-06)/-; C:CDFUSD kept (12-06)/-; C:CZKEUR -/-; C:EURDZD -/-; C:EURUYU -/-; C:GBPMUR -/-; C:HTGGBP -/-
- `01:56:59` indices - price bank: I:SPX kept (12-06); I:NDX kept (12-06); I:DJI kept (12-06); I:VIX kept (12-06); I:RUT kept (12-06); I:COMP -; I:A1BSC -; I:DJICA -
