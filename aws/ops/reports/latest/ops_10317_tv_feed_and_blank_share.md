## 1. tv-bars universe bank

**Status:** success  
**Duration:** 357.7s  
**Finished:** 2026-12-18T14:47:49+00:00  

## Data

| bank_from_tradingview | bank_from_yahoo | banked | controls_ok | est_fill_of_sampled_namespaces | ids_in_sampled_namespaces | lib_blank | lib_blank_pct | lib_docs | lib_opened | lib_sample | lib_tv_ids | lib_with_bars | newest_tv_bank | probe_symbols | probe_with_bars | tvbars_today |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 10 | 309 |  |  |  |  |  |  |  |  |  |  | none |  |  |  |
|  |  |  | False | 0 | 3107 |  |  |  |  |  |  |  |  | 66 | 0 |  |
|  |  |  |  |  |  | 212 | 31.0 | 2467743 | 683 | 700 | 17 | 471 |  |  |  | 13885 |

## Log
- `14:41:51` banked symbols 309, failures listed 8748, index updated 2026-12-17T02:12:50+00:00
- `14:41:51` failure kinds: [('TradingView upgrade refused (HTTP 400); ', 8718), ('no bars, tv:yes', 20), ("'int' object has no attribute 'get'", 7), ('fmp-append', 2), ('all endpoints refused', 1)]
- `14:41:51` failures by day (last 15): [('2026-11-19', 49), ('2026-11-20', 1), ('2026-11-21', 10), ('2026-11-27', 1), ('2026-12-06', 2), ('2026-12-07', 151), ('2026-12-08', 381), ('2026-12-09', 19), ('2026-12-10', 315), ('2026-12-11', 89), ('2026-12-12', 1743), ('2026-12-13', 1356), ('2026-12-14', 7), ('2026-12-15', 656), ('2026-12-16', 2869)]
- `14:41:51` sample TradingView errors: ['no bars for ECONOMICS:DEUR (tv:all endpoints refused: data.tradingview.com/socket.io/websocket?from=', 'no bars for OTC:AAAIF (tv:all endpoints refused: data.tradingview.com/socket.io/websocket?from= ; ya', 'no bars for US:AAPL (tv:all endpoints refused: data.tradingview.com/socket.io/websocket?from= )', 'no bars for X:BTCUSD (tv:all endpoints refused: data.tradingview.com/socket.io/websocket?from= )', 'no bars for I:SPX (tv:all endpoints refused: data.tradingview.com/socket.io/websocket?from= )', 'no bars for US:BRK.B (tv:all endpoints refused: data.tradingview.com/socket.io/websocket?from= )']
- `14:41:54` bank sources: [('mixed-bank:unqualified', 299), ('yahoo', 10)]
- `14:41:54` written by source and month: [(('mixed-bank:unqualified', '2026-10'), 3), (('mixed-bank:unqualified', '2026-11'), 1), (('mixed-bank:unqualified', '2026-12'), 295), (('yahoo', '2026-09'), 3), (('yahoo', '2026-10'), 7)]
- `14:41:54` newest bank written from the TradingView socket: none
- `14:41:54` /justhodl/tradingview/sessionid: last changed 2026-07-07T04:01:20
- `14:41:54` /justhodl/tradingview/sessionid_sign: last changed 2026-07-07T04:18:12
- `14:41:54` /justhodl/tradingview/auth_token: missing
## 2. live TradingView socket probe (sample of the blank watchlist ids)

- `14:41:54` blank ids 3862, plain EXCHANGE:SYMBOL 3736, spreads/other 126
- `14:41:55` stored session present: True
- `14:41:55` TVC:DXY                      ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:41:56` NASDAQ:AAPL                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:41:57` ECONOMICS:UACIR              ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:41:58` ECONOMICS:ITMPMI             ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:41:59` ECONOMICS:INSPMI             ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:00` ECONOMICS:NLPSP              ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:01` FTSE:FCNBCA30                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:02` FTSE:ITPIRPA                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:03` FTSE:IPOSXU                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:04` FTSE:XIN435                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:05` ICE:ICSEMIC                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:07` ICE:ICEFSNCN                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:08` ICE:ICE2KMTT                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:09` ICE:ICE2KENT                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:10` INDEX:QVLD                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:11` INDEX:MAHC                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:12` INDEX:HLUS                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:13` INDEX:Z5FI                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:14` TVC:TW02Y-TVC:NZ02Y          ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:15` TVC:JP03MY                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:16` TVC:EU02Y-TVC:EU10Y          ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:17` TVC:EU05                     ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:18` INTOTHEBLOCK:ERC20_INFLOWTXCOUNT ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:19` INTOTHEBLOCK:USDS_WHALESASSETS ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:20` INTOTHEBLOCK:BTCL_BEARSCOUNT ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:21` INTOTHEBLOCK:USDS_RETAILPERCENTAGE ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:22` USI:BASPRD.AX                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:24` USI:ADV                      ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:25` USI:BATD.NQ                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:26` USI:VOL.UPTK.NY              ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:27` SGX:BANKEUNR                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:28` SGX:ICOCO20N                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:29` SGX:EUSELNR                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:30` SGX:ESGTW5NR                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:31` NASDAQ:NQNA4030GBPT          ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:32` NASDAQ:CRSPSCGT              ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:33` NASDAQ:BKO                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:34` NASDAQ:NQGAUD                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:35` DJ:D067746T                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:36` DJ:D067391T                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:37` DJ:D067283                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:39` DJ:D067392T                  ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:40` CBOE:AVT5SMID                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:41` CBOE:SPRI                    ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:42` CBOE:SET                     ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:43` CBOE:OET                     ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:44` SSE:931802                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:45` SSE:931877                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:46` SSE:000057                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:47` SSE:000028                   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:48` HSI:HSHDYI.TRI.GRS           ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:49` HSI:HSTECH.TRI.NET           ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:50` HSI:HSCAP                    ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:51` HSI:HSCSHEI.TRI.NET          ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:52` GLASSNODE:CRV_NEWADDRESSES   ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:54` GLASSNODE:CRV_MEANVOLUME     ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:55` GLASSNODE:USDT_MEANVOLUMEUSD ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:56` GLASSNODE:CRV_RECEIVINGADDRESSES ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:42:57` CBOEEU:BSE30N                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:58` CBOEEU:BAT20N                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.1s)
- `14:42:59` CBOEEU:BFI25P                ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:43:00` CBOEEU:BEPFINN               ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:43:01` EUREX:FMWO1!                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:43:02` EUREX:FTDD1!                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:43:03` EUREX:FMEN2!                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:43:04` EUREX:FMSC2!                 ('error', 'ProviderDenied', 'TradingView upgrade refused (HTTP 400); no fallback attempted')  (0.0s)
- `14:43:05` bars by namespace in the sample: {'ECONOMICS': '0/4', 'FTSE': '0/4', 'ICE': '0/4', 'INDEX': '0/4', 'TVC': '0/4', 'INTOTHEBLOCK': '0/4', 'USI': '0/4', 'SGX': '0/4', 'NASDAQ': '0/4', 'DJ': '0/4', 'CBOE': '0/4', 'SSE': '0/4', 'HSI': '0/4', 'GLASSNODE': '0/4', 'CBOEEU': '0/4', 'EUREX': '0/4'}
## 3. every series in the system: random sample

- `14:43:05` library 20261218T071011Z: 2467743 docs, categories [('s', 7352), ('f', 2677), ('u', 51983), ('x', 50351), ('c', 11865), ('i', 159), ('b', 39580), ('e', 2255105), ('o', 352), ('d', 48319)]
- `14:44:05` sample 700: TradingView-namespace ids 17 (counted, not opened), others 683
- `14:44:05` installing playwright
- `14:47:49` by category: {'i': {'bars': 1}, 'e': {'bars': 447, 'blank': 188}, 's': {'blank': 1}, 'o': {'blank': 1}, 'u': {'blank': 5, 'bars': 8}, 'x': {'bars': 7, 'blank': 1}, 'c': {'blank': 2, 'bars': 1}, 'd': {'blank': 11}, 'b': {'blank': 3, 'bars': 7}}
- `14:47:49` blank sample ids: ['EFCpC', 'lib:occ/options.total.volume', 'lib:cftc/disagg_combined.0063DZ.swap.short', 'lib:cftc/disagg_combined.006NFF.swap.spread', 'lib:bea/T20405.DUTERC.L11.Q', 'fred:PCU325311325311P', 'lib:nyfed-research/household-debt.Page-39-Data.Percent-of-Consumers-with-New-Foreclosures-by-State.FL', 'fred:APU0300718631', 'fred:B008RG3A086NBEA', 'fred:CIU3026100000000I', 'lib:fed-board/FA754090005.Q', 'lib:coinmetrics/qtum.CapMrktEstUSD', 'fred:IP3926', 'fred:IQ122', 'bls:CUURS24BSAF111', 'lib:coinmetrics/vooi.ReferenceRateETH', 'census:qfr:E_223:334:no:US', 'statcan:36100071', 'lib:cftc/disagg_combined.064EVA.mm.short', 'imf:PI:BEL.IND.SA_POP_PCH_PT.Q', 'eurostat:ILC_MDDU07G', 'fred:M13025USM156NNBR', 'census:qss:E_QREV:5417T:yes:US', 'statcan:14100163', 'eurostat:TPS00001', 'lib:cftc/disagg.06465B.other.net', 'boj:PR01:PRCG15_2200240004', 'worldbank:DT.DOD.DLXF.CD.FC.GG.OT.US', 'fred:EQZOXFBNQ', 'census:qtax:T14:QTAXCAT3:no:ME', 'lib:cftc/legacy_combined.0233BY.nonrept.net', 'boj:PR01:PRCG15_2600830003', 'census:mrts:MPCSM:4413:no:US', 'census:mrts:MPCSM:44831:yes:US', 'oecd:DSD_ECH@COAS_FLOOD', 'bls:CES5552429803', 'fred:NASDAQNQGB10LMN', 'fred:RUSLFTOTQDSMEI', 'fred:H4114C0A144NBEA', 'worldbank:SH.UHC.NOP1.TO']
- `14:47:49` page errors 0 []
- `14:47:49` ✅ read-only: tv feed state, live socket sample, library blank share
