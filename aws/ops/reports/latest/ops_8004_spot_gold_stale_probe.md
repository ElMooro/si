- `21:57:09` TVC:GOLD bank data/warm/fmp-tv/TVC__GOLD.json.gz last=2026-12-11 n=12178 modified=2026-12-13T22:06:01+00:00 source=FMP daily history (XAUUSD)
- `21:57:09` TVC:GOLD bank data/series-cache/db/db43f87c67de698d81e54dd25a66a91328843298.json last=2026-12-11 n=12178 modified=2026-12-15T19:20:41+00:00 source=warehouse:data/series-cache/db/db43f87c67de698d81e54dd25a66a91328843298.json
**Status:** success  
**Duration:** 30.2s  
**Finished:** 2026-12-15T21:57:39+00:00  

## Data

| stale_4d | universe |
|---|---|
| 15 | 309 |

## Log
- `21:57:10` TVC:GOLD /series last=2026-12-11 n=12178 source=warehouse:data/series-cache/db/db43f87c67de698d81e54dd25a66a91328843298.json via=None
- `21:57:10` TVC:SILVER bank data/warm/fmp-tv/TVC__SILVER.json.gz last=2026-12-11 n=11239 modified=2026-12-13T22:06:02+00:00 source=FMP daily history (XAGUSD)
- `21:57:10` TVC:SILVER bank data/series-cache/c1/c1b09c1599c7cc0798b52334f209d8bd4cf2dd6f.json last=2026-12-11 n=11239 modified=2026-12-13T22:24:40+00:00 source=FMP daily history (XAGUSD)
- `21:57:32` TVC:SILVER /series last=2026-12-11 n=11239 source=warehouse:data/series-cache/c1/c1b09c1599c7cc0798b52334f209d8bd4cf2dd6f.json via=None
- `21:57:34` TVC:USOIL /series last=None n=0 source=warehouse:fred-scoped/On_Demand (TVC:USOIL → fred:USOILGASNGSP) via=None
- `21:57:35` TVC:UKOIL /series error HTTP Error 500: Internal Server Error
- `21:57:35` TVC:DXY bank data/warm/fmp-tv/TVC__DXY.json.gz last=2026-12-15 n=12111 modified=2026-12-15T19:20:38+00:00 source=FMP daily history (DX-Y.NYB)
- `21:57:35` TVC:DXY bank data/series-cache/7f/7f5329849a69051b9ecce0473c0b4ec9164e9b81.json last=2026-12-15 n=12111 modified=2026-12-15T19:20:40+00:00 source=FMP daily history (DX-Y.NYB)
- `21:57:36` TVC:DXY /series last=2026-12-15 n=12111 source=FMP daily history (DX-Y.NYB) via=None
- `21:57:36` TVC:VIX bank data/warm/tv-bars/universe/TVC__VIX.json.gz last=2026-09-04 n=9238 modified=2026-09-04T16:26:39+00:00 source=yahoo-chart:^VIX
- `21:57:36` TVC:VIX bank data/series-cache/9e/9e114a0ccafd6105de233552defc9a8f1f142e9e.json last=2026-09-04 n=9238 modified=2026-12-12T21:49:02+00:00 source=warehouse:data/warm/tv-bars/universe/TVC__VIX.json.gz
- `21:57:37` TVC:VIX /series last=2026-09-04 n=9238 source=warehouse:data/warm/tv-bars/universe/TVC__VIX.json.gz via=None
- `21:57:37` FX:EURUSD bank data/warm/tv-bars/universe/FX__EURUSD.json.gz last=2026-10-02 n=6045 modified=2026-10-04T02:30:09+00:00 source=yahoo-chart:EURUSD=X
- `21:57:37` FX:EURUSD bank data/series-cache/82/8203479ea1b599f32728b2a43018f555b6a711ea.json last=2026-10-02 n=6045 modified=2026-12-15T19:20:45+00:00 source=warehouse:data/warm/tv-bars/universe/FX__EURUSD.json.gz
- `21:57:37` FX:EURUSD /series last=2026-10-02 n=6045 source=warehouse:data/warm/tv-bars/universe/FX__EURUSD.json.gz via=None
- `21:57:37` OANDA:XAUUSD bank data/warm/fmp-tv/OANDA__XAUUSD.json.gz last=2026-12-15 n=12181 modified=2026-12-15T19:50:23+00:00 source=FMP daily history (XAUUSD)
- `21:57:37` OANDA:XAUUSD bank data/series-cache/8e/8e9a97f3642dbb318a7bf5cf2200ec9d66c66f3c.json last=2026-12-15 n=12181 modified=2026-12-15T19:50:23+00:00 source=FMP daily history (XAUUSD)
- `21:57:38` OANDA:XAUUSD /series last=2026-12-15 n=12181 source=FMP daily history (XAUUSD) via=None
- `21:57:38` universe index modified=2026-12-15T18:05:36+00:00 symbols=309 updated_at=2026-12-15T18:05:35+00:00
- `21:57:38` index TVC:GOLD None failure=None
- `21:57:38` index TVC:SILVER None failure=None
- `21:57:38` index TVC:USOIL None failure=None
- `21:57:38` index TVC:UKOIL None failure=None
- `21:57:38` index TVC:DXY None failure=None
- `21:57:38` index TVC:VIX None failure={'err': "all endpoints refused: data.tradingview.com/socket.io/websocket?from= -> handshake b'HTTP/1.1 400 Ba", 'at': '2026-09-02T14:29:58+00:00'}
- `21:57:38` index FX:EURUSD {'key': 'data/warm/tv-bars/universe/FX__EURUSD.json.gz', 'n': 6045, 'first': '2003-12-01', 'last': '2026-10-02', 'as_of': '2026-10-04T02:30:08+00:00'} failure={'err': 'fmp-append: Malformed predecessor bars; existing bank preserved', 'at': '2026-12-14T23:58:01+00:00'}
- `21:57:38` index OANDA:XAUUSD None failure=None
- `21:57:38` index as_of days (newest 12): [('2026-09-03', 2), ('2026-09-12', 1), ('2026-10-04', 7), ('2026-10-06', 1), ('2026-10-12', 1), ('2026-10-30', 1), ('2026-11-03', 1), ('2026-12-02', 1), ('2026-12-14', 9), ('2026-12-15', 285)]
- `21:57:38` stale sample: ['C:BRLUSD', 'CME_MINI:ES1!', 'COINBASE:BTCUSD', 'COINBASE:ETHUSD', 'FX:EURUSD', 'HKEX:700', 'US:BNT', 'US:FM', 'US:HEPA', 'US:KVUE', 'US:NGE', 'US:PSKY', 'US:SBTU', 'X:BTCUSD', 'X:PEPEUSD']
- `21:57:38` failures 8686, newest: [('ECONOMICS:LBUR', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T17:59:38+00:00'}), ('CQ:BTC_DIFFICULTY', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:00:49+00:00'}), ('US:MU', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:00:51+00:00'}), ('US:TDIC', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:00:53+00:00'}), ('CQ:BTC_ADDRESSES_COUNT_RECEIVER', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:02:48+00:00'}), ('US:LAWR', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:03:33+00:00'}), ('US:DAVI', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:04:55+00:00'}), ('US:CPA', {'err': 'TradingView upgrade refused (HTTP 400); no fallback attempted', 'at': '2026-12-15T18:05:35+00:00'})]
- `21:57:39` state modified=2026-08-15T12:05:12+00:00 keys=['as_of', 'catalog', 'failures', 'lease_until', 'progress_pct', 'status']
- `21:57:39` rule justhodl-tv-bars-hourly DISABLED cron(11 23 * * ? *) input=[None]
- `21:57:39` schedule justhodl-tv-bars-fmp-append ENABLED cron(58 23 * * ? *) input={"mode":"fmp-append"}
- `21:57:39` schedule justhodl-tv-bars-universe-refresh ENABLED cron(30 2 * * ? *) input={"mode": "refresh", "fanout": 4}
- `21:57:39` schedule justhodl-tv-bars-polygon-append ENABLED cron(52 22 ? * MON-FRI *) input={"mode":"polygon-append"}
- `21:57:39` ✅ probe ran
