# 7190 - the buy desk's coin lane and 4-hour lane in its own words (read-only), 2026-12-03T02:32+00:00

**Status:** success  
**Duration:** 1.7s  
**Finished:** 2026-12-03T02:32:56+00:00  

## Log
## 1. its newest runs' log lines on coins, Polygon, the 4-hour lane, splits

- `02:32:55` stream last written 12-02 23:51
- `02:32:55`    REPORT RequestId: f16b10ae-e470-4266-ab40-75b6b932764c	Duration: 3199.80 ms	Billed Duration: 3810 ms	Memory Size: 8192 MB	Max Memory Used: 274 MB	Init Duration: 609.34 ms	
XRAY TraceId: 1-6b10aef0-3627865a5b80e4b07a67d809	SegmentId: 4bb1131a7dd54c23	Sampled: true
- `02:32:55` stream last written 12-02 04:13
- `02:32:55`    [katlin] split repair: 30 names rebased for splits since 2026-08-29
- `02:32:55`    [katlin] crypto lane: 93 symbols banked, 90 with >=200 days, 88 errors (BTC=ok:+0, ETH=err:HTTP Error 429: Too Many Requests, SOL=ok:+0, XRP=ok:+0, BNB=ok:+0)
- `02:32:55`    [katlin] sniper: 69/70 shortlist names got 4h bars (1 errors)
- `02:32:55`    REPORT RequestId: c56b0f9a-1850-46fe-9ff5-a5dc0fc08b46	Duration: 186740.77 ms	Billed Duration: 187451 ms	Memory Size: 8192 MB	Max Memory Used: 935 MB	Init Duration: 710.19 ms	
XRAY TraceId: 1-6b0f9a24-13e065e26868eb9f236c874c	SegmentId: a1943ef2404c5e88	Sampled: true
## 2. the shape of data/katlin.json

- `02:32:56` generated 2026-12-02T23:51:13.172385+00:00; session 2026-12-01; version 2.5.2; degraded ['crypto lane: 88/93 Polygon errors']
- `02:32:56` tiers: a table with 6 entries: {'KATLIN_PRIME': 0, 'READY': 2, 'BASING': 68, 'CRASH_BARBELL': 71, 'WATCH': 2378, 'SCREENED': 3206}
- `02:32:56` picks: a list of 141; first entry's fields: ['above_ema10_w', 'absorption_clv', 'accum_evidence', 'accum_legs', 'ad_slope_40', 'adv_usd', 'alpha_prior', 'asset_class', 'asymmetry', 'atr_pctile', 'base_weeks', 'bbw_pctile', 'below_sma200', 'below_sma250', 'beta_1y', 'catalysts', 'composite', 'conviction', 'country', 'cvar5_pct', 'days_below_sma200', 'dd_52w_pct', 'dist_ema200_pct', 'dist_ema250_pct', 'dist_sma200_pct', 'dist_sma250_pct', 'double_bottom_d', 'double_bottom_w', 'ema200', 'ema250', 'evidence_coverage_pct', 'fleet_accumulation', 'gap_risk_pct', 'gates', 'gates_passed', 'high_52w', 'higher_lows_w', 'industry', 'industry_etf', 'inflow_evidence', 'inflow_legs', 'knife', 'knife_why', 'last', 'learned_excess_126s_pct', 'location_legs', 'low_52w', 'lower_half_days_20', 'lower_highs_w', 'lower_lows_w', 'lt_downtrend', 'lt_trend_break', 'm_close_vs_sma12_pct', 'm_higher_low', 'm_lower_lows', 'm_ret_pct', 'macd_w_turn', 'max_dd_1y_pct', 'mcap', 'mom_evidence']
- `02:32:56` top_picks: a list of 2; first entry's fields: ['asset_class', 'score', 'ticker', 'tier']
- `02:32:56` watch: a list of 400; first entry's fields: ['asset_class', 'composite', 'dist_sma200_pct', 'dist_sma250_pct', 'gates', 'industry', 'knife', 'last', 'name', 'pillars', 'rsi_d', 'rsi_w', 'sector', 'structure_state', 'sub_class', 'ticker', 'tier']
- `02:32:56` universe: a table with 10 entries: {'stocks_in_universe': 3701, 'etfs_in_universe': 3799, 'crypto_symbols': 93, 'scored': 5725, 'stocks_scored': 3021, 'etfs_scored': 2644, 'crypto_scored': 60, 'sessions': 1260, 'first_session': '2021-11-24', 'published': 2519}
- `02:32:56` params: a table with 17 entries: {'sessions': 1260, 'min_sessions': 400, 'min_price': 2.0, 'min_adv_usd': 1500000.0, 'min_mcap': 150000000.0, 'min_etf_aum': 50000000.0, 'location_max_above_sma200_pct': 0.0, 'knife_3m_ret_pct': -40.0, 'knife_dist_sma200_pct': -45.0, 'rsi_w_oversold': 40.0, 'rsi_d_oversold': 35.0, 'rsi_m_oversold': 45.0, 'accum_gate': 55.0, 'inflow_gate': 55.0}
- `02:32:56` basket: a table with 6 entries: {'exposure_cap_pct': 0.0, 'posture': 'DATA_HOLD', 'core': 0, 'barbell': 0, 'cash_pct': 100.0, 'notes': 4}
- `02:32:56` rows that carry a 4-hour read: 70 names; where they sit: {'.picks[]': 70}
- `02:32:56` their state: {'SNIPE_PULLBACK': 22, 'WAIT_BREAK': 18, 'WAIT': 20, 'WAIT_TURN': 1, 'SNIPE_NOW': 2, 'None': 7}; asset class: {'stock': 53, 'etf': 16, 'crypto': 1}; tier: {'READY': 2, 'BASING': 68}
- `02:32:56`    one: PLNT {"rsi_4h": 39.4, "ema20_4h": 57.04, "ema50_4h": 57.02, "pct_b_4h": 0.16, "higher_low_4h": true, "micro_downtrend_line": 57.21, "vol_ratio_6_60": 0.83, "n": 167, "last_4h": 57.0, "asof": "2026-12-01T20:00Z", "state": "SNIPE_PULLBACK", "text": "4h is holding a higher low and sitting on its 20-EMA (57.04) -- buy the hold, stop unde
- `02:32:56`    one: EGHT {"rsi_4h": 44.8, "ema20_4h": 2.01, "ema50_4h": 2.01, "pct_b_4h": 0.4, "higher_low_4h": true, "micro_downtrend_line": 1.52, "vol_ratio_6_60": 0.94, "n": 178, "last_4h": 2.01, "asof": "2026-12-01T20:00Z", "state": "SNIPE_PULLBACK", "text": "4h is holding a higher low and sitting on its 20-EMA (2.01) -- buy the hold, stop under 1.9
- `02:32:56`    one: LULU {"rsi_4h": 46.0, "ema20_4h": 103.84, "ema50_4h": 103.84, "pct_b_4h": 0.38, "higher_low_4h": false, "micro_downtrend_line": 103.16, "vol_ratio_6_60": 0.95, "n": 215, "last_4h": 103.84, "asof": "2026-12-02T00:00Z", "state": "WAIT_BREAK", "text": "4h still under its micro downtrend line at 103.16 -- trigger is a 4h close above it."
- `02:32:56` ✅ read
