- `16:48:49` banks read: 649
- `16:48:49` CME_MINI:ES1!: 6664 bars -> 6576, taken out {'period': 66, 'midsession': 18, 'closed_market': 4}, days lost ['2001-01-01', '2002-01-01', '2003-01-01', '2004-01-01', '2007-01-01', '2008-01-01']
**Status:** success  
**Duration:** 274.0s  
**Finished:** 2026-12-24T16:52:59+00:00  

## Log
- `16:48:49` COINBASE:BTCUSD: 4402 bars -> 4401, taken out {'midsession': 1}, days lost []
- `16:48:49` C:BRLUSD: 5509 Yahoo bars 2003-12-01 to 2026-10-03 give way to 6184 of FMP, 2003-04-01 to 2026-12-17
- `16:48:50` FX:EURUSD: 6045 Yahoo bars 2003-12-01 to 2026-10-02 give way to 12131 of FMP, 1980-01-02 to 2026-12-22
- `16:48:50` HKEX:700: 5774 bars -> 5506, taken out {'period': 267, 'midsession': 1}, days lost ['2005-07-01', '2006-05-01', '2007-01-01', '2007-05-01', '2007-10-01', '2008-01-01']
- `16:48:50` I:SPX: 25026 bars -> 24857, taken out {'period': 168, 'midsession': 1}, days lost ['1986-09-01', '1997-09-01', '2003-09-01', '2008-09-01', '2014-09-01', '2025-09-01']
- `16:48:50` SSE:000001: 7487 bars -> 7136, taken out {'period': 350, 'midsession': 1}, days lost ['1997-10-01', '1998-01-01', '1998-05-01', '1998-10-01', '1999-01-01', '1999-10-01']
- `16:48:51` XETR:DAX: 10011 bars -> 9854, taken out {'period': 156, 'midsession': 1}, days lost ['1987-12-01', '1998-06-01', '2020-06-01']
- `16:48:51` X:BTCUSD: 4402 bars -> 4401, taken out {'midsession': 1}, days lost []
- `16:48:51` banks put right: 7; files already healed by a merge: {'AMEX:SPY': 405, 'NASDAQ:AAPL': 169, 'US:AAPL': 169, 'US:BRK.B': 365, 'US:NVDA': 333}
- `16:48:51` AMEX:SPY: healed by the refresh, 405 rows taken out
- `16:48:51` NASDAQ:AAPL: healed by the refresh, 169 rows taken out
- `16:48:51` US:AAPL: healed by the refresh, 169 rows taken out
- `16:48:52` US:BRK.B: healed by the refresh, 365 rows taken out
- `16:48:52` US:NVDA: healed by the refresh, 333 rows taken out
- `16:52:59` saved answers: 68317 read in 235 s, put right 60 {'currency bank': 6, 'copy of a bank': 17, 'yahoo currency': 37}, not readable {}
- `16:52:59` copy of a bank: ['US0378331005 -170', 'AAPL US EQUITY -170', 'NVDA -334', 'XETR:DAX -157', 'SPY -1', 'COINBASE:BTCUSD -1', '^GSPC -170', 'NASDAQ:AAPL -170', 'NASDAQ:NVDA -334', 'AAPL -170', 'CBOE:SPY -1', 'NYSE:BRK.B -366', 'BRK.B -366', 'NASDAQ:SPY -1', 'AMEX:SPY -406', 'I:SPX -170', '037833100 -170']
- `16:52:59` currency bank: ['EUR/USD --6021', 'EURUSD=X --6086', 'FX:EURUSD --6017', 'EURUSD --6020', 'EURO --6021', 'C:BRLUSD --675']
- `16:52:59` yahoo currency: ['C:AUDUSD', 'JPYGBP', 'JPYEUR', 'C:KRWUSD', 'JPYNZD', 'C:JPYNZD', 'JPYAUD', 'C:JPYCHF', 'DKKUSD', 'KRWUSD', 'CHFUSD', 'C:SEKUSD', 'SEKUSD', 'INRUSD', 'C:SEKEUR', 'C:SGDUSD', 'C:MXNUSD', 'TWDUSD', 'MXNUSD', 'C:DKKUSD', 'C:INRUSD', 'SGDUSD', 'SEKCHF', 'C:CNYUSD', 'JPYUSD', 'C:TWDUSD', 'C:CHFUSD', 'C:JPYEUR', 'JPYCHF', 'CNYUSD', 'C:JPYAUD', 'C:SGDEUR', 'SGDEUR', 'C:JPYGBP', 'C:JPYUSD', 'SEKEUR', 'C:SEKCHF']
- `16:52:59` copies before: backups/one-bar-a-day-20261224T164825Z/
- `16:52:59` LEFT: HKEX:700 left alone: the repair would lose real days
- `16:52:59` LEFT: SSE:000001 left alone: the repair would lose real days
- `16:52:59` LEFT: saved answer SHCOMP left: 232 rows, warehouse:data/warm/tv-bars/universe/SSE__000001.json.gz, topped up from FMP dai
- `16:52:59` LEFT: saved answer 000001.SS left: 232 rows, warehouse:data/warm/tv-bars/universe/SSE__000001.json.gz, topped up from FMP dai
- `16:52:59` LEFT: saved answer HKEX:700 left: 186 rows, warehouse:data/warm/tv-bars/universe/HKEX__700.json.gz, topped up from FMP daily
- `16:52:59` LEFT: saved answer CME_MINI:ES1! left: 88 rows, warehouse:data/warm/tv-bars/universe/CME_MINI__ES1!.json.gz, topped up from Yaho
- `16:52:59` LEFT: saved answer SSE:000001 left: 232 rows, warehouse:data/warm/tv-bars/universe/SSE__000001.json.gz, topped up from FMP dai
