# ops 8900 - dealer gamma + volatility surface sources

**Status:** success  
**Duration:** 19.2s  
**Finished:** 2026-12-17T05:12:09+00:00  

## Log
## Fleet option documents on S3 now

- `05:11:51` data/cboe-options-chain.json modified=2026-12-16T16:05:28+00:00 size=469 | generated_at:str=2026-12-16T16:05:27.289979+00:00, risk_free_rate:float=0.04, risk_free_source:str=FRED cache FEDFUNDS (fallback 0.04), universe:list[5], tickers:dict[0], meta:dict[4]
- `05:11:51` data/cboe-options-chain-history.json modified=2026-12-16T16:05:28+00:00 size=23771 | snapshots:list[72]
- `05:11:51` data/option-population-research.json modified=2026-12-07T20:38:01+00:00 size=48699 | call:NoneType=None, calls_eligible:bool=False, contract:str=option-population-desk.v1, dealer_hedging_flow:NoneType=None, evidence_roots:list[1], execution_eligible:bool=False, forecast_qualified:bool=False, generated_at:str=2026-12-07T20:35:27.961659+00:00, independent_investment_votes:int=0, interpretation:str=Call and put populations stay separate. , observed_dealer_inventory:NoneType=None, portfolio_action:str=WAIT, predecessors:dict[3], quality:dict[10]
- `05:11:51` data/vol-surface.json modified=2026-12-16T13:31:06+00:00 size=74927 | alerts:list[0], as_of:str=2026-12-14, call:NoneType=None, calls_eligible:bool=False, collection:dict[6], compatibility:dict[2], composite_stress_score:NoneType=None, contract:str=volatility-native-research.v1, cross_asset:dict[3], cross_asset_comparisons:dict[7], data_freshness:dict[3], data_rights:dict[2], data_source:str=Source-defined Cboe index research: 14 F, definitions:dict[7]
- `05:11:51` data/vix-curve.json modified=2026-12-16T23:01:13+00:00 size=1467 | generated_at:str=2026-12-16T23:01:12.270031+00:00, generated_at_unix:int=1797462072, version:str=2.0.0, source:str=cdn.cboe.com/api/global/us_indices/daily, data_date:str=2026-12-15, elapsed_seconds:float=1.42, current:dict[8], spreads:dict[5], spread_regimes:dict[4], composite_regime:str=BACKWARDATED, composite_signal:str=Partial inversion — front-end stress · m, regime_changed_from_prior:bool=False, z_scores_60d:dict[5], percentile_ranks:dict[3]
- `05:11:52` data/crypto-gex.json modified=2026-12-16T05:37:12+00:00 size=1020 | generated_at:str=2026-12-16T05:37:10Z, version:str=1.0, btc:dict[13], eth:dict[13], interpretation:str=BTC dealer gamma NEGATIVE; net GEX $-63M, duration_s:float=0.9, sources:list[1]
- `05:11:52` data/crypto-options-surface.json modified=2026-12-17T01:20:26+00:00 size=4158 | generated_at:str=2026-12-17T01:20:23Z, version:str=1.0, btc:dict[6], eth:dict[6], regime:str=PUT SKEW — downside puts bid, hedging/fe, rr_25d_30d:float=-17.29, term_regime:str=BACKWARDATION (near-term stress), history_n:int=167, event_study_note:str=No free historical option surface; RR si, duration_s:float=1.2
- `05:11:52` data/options-gamma.json modified=2026-12-16T21:55:30+00:00 size=431 | generated_at:str=2026-12-16T21:55:29+00:00, underlying:str=SPY, spot:float=688.57, vix:float=25.4, regime:str=market_closed, interpretation:str=Options market closed (weekend / holiday, market_closed:bool=True, last_valid_at:str=2026-12-16T21:50:29+00:00, last_valid_total_gex:NoneType=None, last_valid_regime:str=market_closed, fetch_duration_s:float=0.2
- `05:11:52` data/dealer-gex.json modified=2026-12-07T20:38:01+00:00 size=2111 | call:NoneType=None, calls_eligible:bool=False, canonical:dict[2], contract:str=dealer-gex-compatibility.v1, engine:str=justhodl-dealer-gex, evidence_note:str=Legacy dealer regimes, flip levels and d, execution_eligible:bool=False, forecast_qualified:bool=False, generated_at:str=2026-12-07T20:35:27.961659+00:00, independent_investment_votes:int=0, legacy_history:dict[2], market_composite:dict[0], n_underlyings_modeled:int=0, portfolio_action:str=WAIT
- `05:11:52` data/gex.json absent (ClientError)
- `05:11:52` data/options-analytics.json modified=2026-12-16T21:55:46+00:00 size=2473 | engine:str=justhodl-options-analytics, version:str=1.1.0, ok:bool=True, generated_at:str=2026-12-16T21:55:45.689295+00:00, thesis:str=Per-name options analytics on the Polygo, universe_size:int=155, n_analyzed:int=0, not_analyzed:list[155], distribution:dict[4], board:list[0], top_picks:list[0], squeeze_setups:list[0], most_unusual:list[0], richest_iv_vrp:list[0]
- `05:11:52` options-bank/cboe/manifest.json absent (ClientError)
- `05:11:53` data/vrp.json modified=2026-12-16T23:06:46+00:00 size=182031 | as_of:str=2026-12-15, call:NoneType=None, calls_eligible:bool=False, contract:str=vrp-native-research.v1, dependency_graph:dict[4], descriptive_gaps:dict[2], desk_note:str=Descriptive gaps and retrospective outco, engine:str=justhodl-vrp, execution_eligible:bool=False, expost_research:dict[14], forecast_qualified:bool=False, freshness:dict[2], gap_history:dict[4], generated_at:str=2026-12-16T23:06:20.896926+00:00
- `05:11:53` data/skew-tail-hedging.json modified=2026-12-16T22:31:08+00:00 size=1396 | engine:str=skew-tail-hedging, version:str=1.0.0, as_of:str=2026-12-16T22:31:07Z, state:str=NORMAL, signal_strength:float=0.2, current_metrics:dict[11], regime_explanation:str=SKEW in normal range; no extreme tail-he, trade_tickets:list[0], n_tickets:int=0, methodology:str=CBOE SKEW tail-hedging detector. SKEW me, sources:list[3], why_now:str=SKEW in normal range; no extreme tail-he, run_seconds:float=6.2
- `05:11:53` options-bank/ keys: []
## Alpaca keys in SSM (names only)

- `05:11:53` /justhodl/alpaca/api-key-id present=False
- `05:11:53` /justhodl/alpaca/api-secret-key present=False
## Cboe delayed option chains (honest client)

- `05:11:53` CBOE cdn.cboe.com SPY status=403 n=None 0.1s 
- `05:11:54` CBOE cdn.cboe.com _SPX status=403 n=None 0.1s 
- `05:11:54` CBOE cdn.cboe.com QQQ status=403 n=None 0.1s 
- `05:11:55` CBOE cdn.cboe.com IWM status=403 n=None 0.1s 
- `05:11:55` CBOE cdn.cboe.com AAPL status=403 n=None 0.1s 
- `05:11:56` CBOE cdn.cboe.com NVDA status=403 n=None 0.1s 
- `05:11:56` CBOE cdn.cboe.com TSLA status=403 n=None 0.1s 
- `05:11:56` CBOE cdn-api.cboe.com SPY status=403 n=None 0.0s 
- `05:11:57` CBOE cdn-api.cboe.com _SPX status=403 n=None 0.0s 
- `05:11:57` CBOE cdn-api.cboe.com QQQ status=403 n=None 0.0s 
- `05:11:58` CBOE cdn-api.cboe.com IWM status=403 n=None 0.0s 
- `05:11:58` CBOE cdn-api.cboe.com AAPL status=403 n=None 0.0s 
- `05:11:59` CBOE cdn-api.cboe.com NVDA status=403 n=None 0.0s 
- `05:11:59` CBOE cdn-api.cboe.com TSLA status=403 n=None 0.0s 
## Cboe index daily histories (csv)

- `05:11:59` ✅ IDX VIX rows=9340 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/02/1990', '17.240000', '17.240000', '17.240000', '17.240000'] last=['12/16/2026', '24.420000', '25.360000', '23.230000', '23.770000']
- `05:12:00` ✅ IDX VIX9D rows=4013 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/04/2011', '16.060000', '16.060000', '16.060000', '16.060000'] last=['12/16/2026', '24.800000', '25.290000', '22.370000', '23.250000']
- `05:12:00` ✅ IDX VIX3M rows=4339 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['09/18/2009', '25.910000', '26.660000', '25.910000', '26.540000'] last=['12/16/2026', '25.470000', '25.860000', '24.170000', '24.510000']
- `05:12:00` ✅ IDX VIX6M rows=4771 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/02/2008', '24.360000', '24.360000', '24.360000', '24.360000'] last=['12/16/2026', '25.940000', '26.220000', '24.850000', '25.090000']
- `05:12:01` ✅ IDX VIX1Y rows=5016 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/03/2007', '15.180000', '15.180000', '15.180000', '15.180000'] last=['12/16/2026', '25.740000', '25.860000', '24.880000', '24.990000']
- `05:12:01` ✅ IDX VIX1D rows=1154 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['05/13/2022', '33.630000', '33.630000', '33.630000', '33.630000'] last=['12/16/2026', '16.970000', '22.950000', '15.070000', '22.950000']
- `05:12:01` ✅ IDX VVIX rows=5170 head=['DATE', 'VVIX'] first=['03/06/2006', '71.730000'] last=['12/16/2026', '99.890000']
- `05:12:02` ✅ IDX SKEW rows=9293 head=['DATE', 'SKEW'] first=['01/02/1990', '126.090000'] last=['12/16/2026', '139.520000']
- `05:12:02` ✅ IDX VXN rows=4345 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['09/14/2009', '26.410000', '26.480000', '24.810000', '24.930000'] last=['12/16/2026', '30.550000', '32.590000', '29.840000', '30.500000']
- `05:12:02` ✅ IDX RVX rows=4336 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['09/16/2009', '28.890000', '29.320000', '28.660000', '28.860000'] last=['12/16/2026', '25.540000', '25.760000', '23.990000', '24.230000']
- `05:12:02` ✅ IDX VXD rows=4339 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['09/18/2009', '21.150000', '21.620000', '20.840000', '21.220000'] last=['12/16/2026', '21.160000', '21.520000', '19.640000', '20.200000']
- `05:12:03` ✅ IDX GVZ rows=4337 head=['DATE', 'GVZ'] first=['09/18/2009', '22.620000'] last=['12/16/2026', '29.340000']
- `05:12:03` ✅ IDX OVX rows=4337 head=['DATE', 'OVX'] first=['09/18/2009', '41.670000'] last=['12/16/2026', '38.910000']
- `05:12:03` ✅ IDX VXEEM rows=3960 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['03/16/2011', '29.180000', '34.320000', '28.530000', '32.860000'] last=['12/16/2026', '31.110000', '34.220000', '30.930000', '32.420000']
- `05:12:04` ✅ IDX VXSLV rows=3145 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['03/16/2011', '45.300000', '46.560000', '44.170000', '45.970000'] last=['12/16/2026', '56.200000', '56.660000', '54.590000', '54.660000']
- `05:12:04` ✅ IDX VXAPL rows=4006 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/07/2011', '31.860000', '32.410000', '31.330000', '31.570000'] last=['12/16/2026', '29.300000', '29.540000', '27.950000', '28.180000']
- `05:12:04` ✅ IDX VXAZN rows=4006 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/07/2011', '38.460000', '39.380000', '37.170000', '37.290000'] last=['12/16/2026', '40.670000', '40.820000', '39.110000', '39.380000']
- `05:12:04` ✅ IDX VXGOG rows=4006 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/07/2011', '30.350000', '30.470000', '29.460000', '29.610000'] last=['12/16/2026', '42.390000', '42.790000', '41.340000', '41.570000']
- `05:12:05` ✅ IDX VXGS rows=4006 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/07/2011', '28.680000', '30.400000', '28.600000', '29.290000'] last=['12/16/2026', '37.520000', '38.960000', '36.810000', '37.430000']
- `05:12:05` ✅ IDX VXIBM rows=4006 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['01/07/2011', '20.790000', '21.990000', '20.790000', '21.290000'] last=['12/16/2026', '38.500000', '39.430000', '37.600000', '38.540000']
- `05:12:06` ✅ IDX VXTLT rows=5765 head=['DATE', 'VXTLT'] first=['01/02/2004', '12.370000'] last=['12/16/2026', '12.240000']
- `05:12:06` ✅ IDX VXEWZ rows=3960 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['03/16/2011', '29.250000', '33.590000', '28.520000', '32.160000'] last=['12/16/2026', '31.560000', '31.580000', '29.760000', '30.280000']
- `05:12:06` ✅ IDX VXFXI rows=3061 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['03/16/2011', '30.150000', '35.890000', '29.530000', '35.840000'] last=['12/16/2026', '22.980000', '24.220000', '22.760000', '23.870000']
- `05:12:07` ✅ IDX VXGDX rows=3061 head=['DATE', 'OPEN', 'HIGH', 'LOW', 'CLOSE'] first=['03/16/2011', '36.100000', '42.630000', '35.740000', '38.090000'] last=['12/16/2026', '49.240000', '49.930000', '47.130000', '47.250000']
- `05:12:08` IDX VXXLE cdn=403 cdn-api=403
- `05:12:08` ✅ IDX SPX rows=13101 head=['DATE', 'SPX'] first=['01/02/1975', '70.230000'] last=['12/16/2026', '6974.080000']
## Cboe VIX futures settlement (term structure)

- `05:12:08` /api/global/delayed_quotes/futures/VX.json status=403 len=243 head=b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code><Message>Access Denied</Message><RequestId>85Y3DJDWD40ST8PT</RequestId><HostId>GjiWsXO08sw7pgTsRCg4MaZoDROa3/tjOm8XdtCfS70qD1xVoS0MqKunIKcYANP9cWU3FOizB64=</HostId></Error>'
- `05:12:08` /api/global/us_indices/daily_prices/VX_History.csv status=403 len=111 head=b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>'
- `05:12:08` /us/futures/market_statistics/settlement/csv/ status=200 len=1731 head=b'Product,Symbol,Expiration Date,Price\r\nVX,VX/Z6,2026-12-16,24.58\r\nVX,VX51/Z6,2026-12-23,22.8234\r\nVX,VX52/Z6,2026-12-30,22.8234\r\nVX,VX01/F7,2027-01-06,22.8234\r\nVX,VX02/F7,2027-01-13,22.8234\r\nVX,VX/F7,2027-01-20,22.8234\r\nVX,VX04/F7,2027-01-27,22.8234\r\nVX,VX/G7,2027-02-17,22.8999\r\nVX,VX/H7,2027-03-17,22'
## Yahoo options (honest client, no cookie)

- `05:12:08` YF options SPY status=401 head=b'{"finance":{"result":null,"error":{"code":"Unauthorized","description":"Invalid Crumb"}}}'
- `05:12:08` YF options AAPL status=401 head=b'{"finance":{"result":null,"error":{"code":"Unauthorized","description":"Invalid Crumb"}}}'
## Deribit option book (coins)

- `05:12:09` ✅ Deribit BTC n=1052 oi=501370 sample={'high': None, 'low': None, 'last': 1.027, 'instrument_name': 'BTC-25DEC26-95000-P', 'bid_price': 1.1105, 'ask_price': 1.1185, 'open_interest': 85.2, 'mark_price': 1.11426342, 'interest_rate': 0.0, 'creation_timestamp': 1797484326757, 'volume': 0.0, 'underlying_index': 'BTC-25DEC26', 'estimated_delivery_price': 44944.86, 'underlying_price': 44937.13, 'mark_iv': 168.33, 'price_change': None, 'base_currency': 'BTC', 'quote_currency': 'BTC', 'volume_delayed': 0.0, 'volume_realtime': 0.0, 'volume_delayed_usd': 0.0, 'volume_realtime_usd': 0.0, 'volume_usd': 0.0, 'mid_price': 1.1145}
- `05:12:09` Deribit ticker BTC status=200
- `05:12:09` ✅ Deribit ETH n=782 oi=1866230 sample={'high': 0.0075, 'low': 0.0075, 'last': 0.0075, 'instrument_name': 'ETH-20DEC26-1250-P', 'bid_price': 0.0026, 'ask_price': 0.003, 'open_interest': 99.0, 'mark_price': 0.002815, 'interest_rate': 0.0, 'creation_timestamp': 1797484328782, 'underlying_index': 'ETH-20DEC26', 'estimated_delivery_price': 1394.1, 'volume': 99.0, 'underlying_price': 1393.67, 'mark_iv': 84.98, 'price_change': 0.0, 'base_currency': 'ETH', 'quote_currency': 'ETH', 'volume_delayed': 0.0, 'volume_realtime': 99.0, 'volume_delayed_usd': 0.0, 'volume_realtime_usd': 1018.84, 'volume_usd': 1018.84, 'mid_price': 0.0028}
- `05:12:09` Deribit ticker ETH status=200
## S&P 500 daily history for realised vol

- `05:12:09` ✅ YF ^GSPC daily status=200 n=9308 first=631290600
