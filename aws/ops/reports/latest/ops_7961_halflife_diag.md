# ops 7961 - signal-halflife diagnosis

**Status:** success  
**Duration:** 6.2s  
**Finished:** 2026-12-15T09:47:20+00:00  

## Data

| avg_json | billing | bytes | computed_at | consumed | done | elapsed | gsis | items | keys | max_json | memory | modified | n_outcomes | page_items | rcu | reserved | secs | summary | timeout | ttl |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  |  |  |  | 1024 | 2026-09-09T03:34:28.000+0000 |  |  |  | None |  |  | 600 |  |
|  | PAY_PER_REQUEST | 482494345 |  |  |  |  | [] | 361222 | [{"AttributeName": "outcome_id", "KeyType": "HASH"}] |  |  |  |  |  | 0 |  |  |  |  | {"TimeToLiveStatus": "DISABLED"} |
| 1953 |  |  |  | {"TableName": "justhodl-outcomes", "CapacityUnits": 128.5} |  |  |  |  |  | 4790 |  |  |  | 827 |  |  | 0.97 |  |  |  |
|  |  |  |  |  | False |  |  | 8068 |  |  |  |  |  |  | 1285.0 |  | 1.09 |  |  |  |
|  |  |  | 2026-12-07T06:00:07.007941+00:00 |  |  | 26.35 |  |  |  |  |  |  | 101000 |  |  |  |  | {"n_engines": 424, "n_fresh": 71, "n_decaying_or_dead": 61, "n_strengthening": 0, "n_marginal": 292} |  |  |

## Log
## function

## table

- `09:47:15` attrs [{"AttributeName": "outcome_id", "AttributeType": "S"}]
## sample pages (full items)

- `09:47:16` top-level keys: [["checked_at", 827], ["signal_type", 827], ["logged_at", 827], ["predicted_dir", 827], ["signal_id", 827], ["correct", 827], ["outcome_id", 827], ["ttl", 827], ["outcome", 827], ["window_key", 827], ["regime_at_log", 697], ["signal_value", 488], ["prediction_origin", 265], ["grade_source", 265], ["status", 83], ["is_legacy", 8], ["legacy_reason", 8], ["backfilled_at", 3]]
- `09:47:16` signal_type sample: [["screener_top_pick", 66], ["attention_igniting", 23], ["best-setup-stack", 16], ["alpha_scoreboard", 12], ["buyback_net_shrinker", 12], ["eng:finviz-news", 11], ["etf_rotation", 11], ["ma200_retest", 10], ["attention_distribution", 10], ["correlation_break", 9], ["eng:talent-migration", 9], ["eng:stocktwits", 8], ["bottleneck_boom", 8], ["eng:narrative-vs-tape", 8], ["eng:executive-intel", 7]]
- `09:47:16` window_key sample: [["day_14", 197], ["day_30", 192], ["day_7", 187], ["day_21", 59], ["day_60", 43], ["day_5", 35], ["day_63", 28], ["day_90", 28], ["day_3", 21], ["day_10", 17], ["day_20", 13], ["day_1", 5], ["day_28", 1], ["day_56", 1]]
- `09:47:16` largest item shape: {"signal_type": ["S", 35], "checked_at": ["S", 41], "logged_at": ["S", 41], "correct": ["BOOL", 15], "regime_at_log": ["S", 16], "outcome_id": ["S", 51], "ttl": ["N", 19], "prediction_origin": ["S", 25], "signal_id": ["S", 45], "predicted_dir": ["S", 16], "outcome": ["M", 4232], "window_key": ["S", 14], "grade_source": ["S", 31]}
- `09:47:16` one item (trimmed): {"checked_at": {"S": "2026-08-09T21:29:02.909112+00:00"}, "signal_type": {"S": "eng:cannibals"}, "logged_at": {"S": "2026-07-25T23:15:32.289068+00:00"}, "predicted_dir": {"S": "UP"}, "signal_id": {"S": "84ac3f6b-f99a-4c0f-a542-93b0842ab5b6"}, "signal_value": {"S": "PICK"}, "correct": {"BOOL": true}, "regime_at_log": {"S": "UNKNOWN"}, "outcome_id": {"S": "84ac3f6b-f99a-4c0f-a542-93b0842ab5b6_day_14"}, "ttl": {"N": "1817846942"}, "outcome": {"M": {"price_at_check": {"N": "152.57"}, "return_pct": {"N": "23.728814"}, "price_at_signal": {"N": "123.31"}, "checked_at": {"S": "2026-08-09T21:29:02.909112+00:00"}, "regime_at_log": {"S": "UNKNOWN"}, "actual_direction": {"S": "UP"}, "correct": {"BOOL": true}}}, "window_key": {"S": "day_14"}}
## projected scan speed (10 pages)

## past runs: scanned counts

- `09:47:18` 12-07 06:00:32 [WARNING]	2026-12-07T06:00:32.758Z	3a307c88-e5bd-4746-9970-3a8871f01fcd	hit_100k_cap
- `09:47:18` 12-07 06:00:32 [INFO]	2026-12-07T06:00:32.761Z	3a307c88-e5bd-4746-9970-3a8871f01fcd	scanned 101000 outcomes
- `09:47:18` 12-07 06:00:33 [INFO]	2026-12-07T06:00:33.356Z	3a307c88-e5bd-4746-9970-3a8871f01fcd	computed stats for 424 engines
- `09:47:18` 12-07 06:00:36 REPORT RequestId: 3a307c88-e5bd-4746-9970-3a8871f01fcd	Duration: 29048.86 ms	Billed Duration: 29609 ms	Memory Size: 1024 MB	Max Memory Used: 408 MB	Init Duration: 559.38 ms	
XRAY TraceId: 1-6b164b66-004ff1173b3a9cb9287de4b9	Segmen
- `09:47:19` 12-14 06:10:07 REPORT RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a	Duration: 600000.00 ms	Billed Duration: 600588 ms	Memory Size: 1024 MB	Max Memory Used: 1024 MB	Init Duration: 587.09 ms	Status: timeout
XRAY TraceId: 1-6b1f85e6-5694fa272f430
- `09:47:19` 12-14 06:21:01 REPORT RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a	Duration: 600000.00 ms	Billed Duration: 600000 ms	Memory Size: 1024 MB	Max Memory Used: 1024 MB	Status: timeout
XRAY TraceId: 1-6b1f85e6-5694fa272f4301ca27c60016	SegmentId: c2
- `09:47:19` 12-14 06:32:55 REPORT RequestId: 24f40d64-06ee-4535-8332-8a3895516d8a	Duration: 600000.00 ms	Billed Duration: 600000 ms	Memory Size: 1024 MB	Max Memory Used: 1024 MB	Status: timeout
XRAY TraceId: 1-6b1f85e6-5694fa272f4301ca27c60016	SegmentId: e4
## last document

- `09:47:20` top-level keys: ["computed_at", "elapsed_seconds", "n_outcomes_scanned", "summary", "engines", "rankings", "methodology"]
- `09:47:20` engine names: ["ai_market_read", "alpha_scoreboard", "apex_fusion", "attention_crowded", "attention_distribution", "attention_igniting", "attention_stealth", "best-setup-stack", "bottleneck_boom", "btc_mvrv", "buyback_net_shrinker", "buyback_pump", "carry_risk", "corr_break_composite_vs_spy", "corr_break_composite_vs_vxx", "corr_break_top_pair", "correlation_break", "cot_extreme", "crisis_broad_dollar_vs_eem", "crisis_broad_dollar_vs_spy", "crisis_dfii10_vs_gld", "crisis_dfii10_vs_spy", "crisis_hy_oas_vs_hyg", "crisis_hy_oas_vs_spy", "crisis_ig_bbb_oas", "crisis_index_anfci", "crisis_index_kcfsi", "crisis_index_nfci", "crisis_index_stlfsi4", "crisis_obfr_iorb", "crisis_rate_diff_eur_3m", "crisis_rate_diff_jpy_3m", "crisis_sloos_tighten", "crisis_sofr_iorb", "crisis_t10yie_extreme", "crypto_cot_assetmgr", "crypto_dvol", "crypto_dvol_buyfear", "crypto_etf_flow", "crypto_exchange_flow", "crypto_fear_greed", "crypto_options_rr", "crypto_risk_score", "cycle_bottom", "cycle_top", "deal-win", "divergence_extreme", "earnings_pead", "edge_composite", "edge_regime", "eng:13f-positions", "eng:52wk-quality-breakout", "eng:8k-filings-enriched", "eng:accum-composite", "eng:accumulation-radar", "eng:ai-infra-stack", "eng:ai-rerating-radar", "eng:allocator", "eng:alpha-council", "eng:analyst-actions", "eng:analyst-consensus", "eng:apex-fusion", "eng:ark-holdings", "eng:asset-compass", "eng:asymmetric-scorer", "eng:attention-signals", "eng:auction-decisive-call", "eng:backlog", "eng:baggers-names", "eng:be
