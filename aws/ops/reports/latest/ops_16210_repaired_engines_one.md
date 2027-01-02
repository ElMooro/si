- `00:16:22` ✅ justhodl-bank-factors: 403 s, version fbf6c0e7: {"ok": true, "version": "1.0.11", "symbols": 27190, "written": 27190, "unchanged": 0, "failed": 0, "coverage": {"profile": 27190, "scores": 16004, "rating": 10747, "dcf": 9212, "price_target": 4232, "consensus": 6885, "key_metrics_ttm": 16570, "ratios_ttm": 16
- `00:16:22` ✅ justhodl-insider-trades: 35 s, version fbf6c0e7: {"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"}, "body": "{\"ok\": true, \"stats\": {\"total_buys\": 542, \"total_value_usd\": 1397374704.44, \"unique_companies\": 228, \"unique_insiders\": 263, \"cluster
**Status:** success  
**Duration:** 1080.3s  
**Finished:** 2026-12-24T00:27:39+00:00  

## Data

| engines | failed | waiting |
|---|---|---|
| 68 | [] | ["justhodl-firm-stress"] |

## Log
- `00:16:22` ✅ justhodl-finviz-universe: 7 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"n_tickers\": 5549, \"short_float\": 5389, \"float\": 5397, \"rel_volume\": 5535, \"elapsed_s\": 6.4}"}
- `00:18:40` ✅ justhodl-ecb-derived: 541 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"n_flashing\": 5}"}
- `00:18:40` ✅ justhodl-fundamental-census: 77 s, version fbf6c0e7: {"ok": true, "version": "1.11.1", "generated_at": "2026-12-24T00:10:56.879821+00:00", "elapsed_s": 75.9, "cadence": "1st + 15th monthly, 06:00 UTC", "top_quality": [{"t": "APP", "sector": "Technology", "score": 39, "n_elite": 14, "n_green": 14, "n_red": 2, "to
- `00:18:40` ✅ justhodl-share-flows-desk: 249 s, version fbf6c0e7: {"ok": true, "version": "1.0.1", "dry_run": false, "seconds": 248.2, "filers": {"filers": 5909, "read": 5909, "unreadable": 0, "no_twelve_months": 1768, "not_a_companys_shares": 77, "too_old": 21, "left": 0}, "rows": 4062, "companies": 4000, "reads": {"BUYBACK
- `00:18:40` ✅ justhodl-whales: 9 s, version fbf6c0e7: {"ok": true, "quarter": "2026Q3", "n_whales_ok": 33, "n_stocks": 5048}
- `00:18:40` ✅ justhodl-market-map: 15 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"tiles\": 500, \"groups\": 11}"}
- `00:18:40` ✅ justhodl-forward-orders: 75 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_with_rpo\": 71, \"n_scored\": 43, \"top_score\": 93.9, \"top_ticker\": \"LMT\", \"duration_s\": 74.2}"}
- `00:18:40` ✅ justhodl-gf-value: 41 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_valid\": 427, \"universe_state\": \"MARKET_SIGNIFICANTLY_OVERVALUED\", \"n_deep_value\": 24, \"median_mos_pct\": -27.3}"}
- `00:18:40` ✅ justhodl-accumulation-radar: 6 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"scored\": 494, \"tops\": 9, \"bottoms\": 52}"}
- `00:18:40` ✅ justhodl-insider-cluster-scanner: 9 s, version fbf6c0e7: {"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": "{\"n_clusters\": 338, \"n_strong\": 71, \"n_smart_money_dual\": 26, \"duration_s\": 8.8, \"top_5_tickers\": [\"JUSH\", \"MTDR\", \"BORR\", \"UEC\", \"CLF\"]}"}
- `00:19:36` ✅ justhodl-factor-risk: 55 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"annual_vol_pct\": 5.31, \"pct_systematic\": 34.1, \"n_direct\": 204, \"n_proxy\": 8}"}
- `00:19:40` ✅ justhodl-opportunity-engine: 59 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"schema\": \"2.0\", \"n_covered\": 1709, \"n_opportunities\": 30, \"verdict_counts\": {\"OPPORTUNITY\": 170, \"STRONG OPPORTUNITY\": 16, \"HIGH RISK\": 123, \"FAIR VALUE\": 131, \"NO READING\": 1207, \"EXPENSIVE\": 
- `00:19:40` ✅ justhodl-backlog: 31 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"covered\": 151, \"accelerating\": 0, \"archive\": {\"key\": \"data/backlog/history/0f49dd982faf5ecd226026e3ce73253dd476d6f5e710b130bf17b0bb380fce36.json\", \"sha256\": \"0f49dd982faf5ecd226026e3ce73253dd476d6f5e710
- `00:21:12` ✅ justhodl-finviz-signals: 151 s, version fbf6c0e7: {"ok": true, "counts": {"golden_cross": 115, "death_cross": 200, "sma20_cross50a": 150, "sma20_cross50b": 150, "price_cross200a": 111, "price_cross200b": 125, "price_cross50a": 150, "price_cross50b": 150, "price_cross20a": 150, "price_cross20b": 150, "new_high
- `00:21:12` ✅ justhodl-smart-beta: 5 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"version\": \"1.1.1\", \"factor_regime\": \"NO_READING\", \"leading_factor\": null, \"factor_medians\": {\"value\": 50.0, \"quality\": 50.0, \"momentum\": 50.0, \"low_vol\": 50.0}, \"n_valid\": 49, \"n_diversified\"
- `00:21:12` ✅ justhodl-eva-spread: 12 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"version\": \"1.3.1\", \"universe_state\": \"CREATING_VALUE_BROAD\", \"n_valid\": 46, \"n_value_creators\": 34, \"n_value_destroyers\": 12, \"n_super_compounders\": 12, \"wacc_inputs\": {\"risk_free_10y_pct\": 5.02,
- `00:21:12` ✅ justhodl-dividend-growth: 21 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_compounders\": 130, \"aristocrats\": 79, \"yield_traps\": 39, \"elapsed_s\": 20.3}"}
- `00:21:12` ✅ justhodl-spx-beaters: 4 s, version fbf6c0e7: {"ok": true, "counts": {"large": 364, "mid": 17, "small": 4, "micro": 4, "etf_equity": 13, "etf_bond": 0, "etf_commodity": 1, "etf_crypto_alt": 0, "comeback": 6}, "weeks": 71}
- `00:21:15` ✅ justhodl-alpha-calibrator: 2 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"success\": true, \"version\": \"1.0.1\", \"n_calls\": 752, \"n_strategies\": 3, \"n_significant\": 2, \"proposed_weights\": {\"quality\": 0.1874, \"growth\": 0.1549, \"momentum\": 0.11, \"smart_money\": 0.2102, \"sentiment\": 0.
- `00:21:52` ✅ justhodl-altseason: 40 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"phase\": \"SETUP\", \"score\": 26.2}"}
- `00:21:52` ✅ justhodl-anomaly-detector: 7 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"success\": true, \"version\": \"3.0.1\", \"macro_stress_score\": 38.7, \"stress_interpretation\": \"Normal \\u2014 typical market noise, no warnings.\", \"anomalies_count\": 8, \"high_or_extreme_count\": 0, \"by_severity\": {\"M
- `00:21:52` ✅ justhodl-apac-flows: 26 s, version fbf6c0e7: {"ok": true, "status": "LIVE", "sources": {"twse_t86": true, "twse_bfi": true, "taiwan_company_sales": true, "korea_naver": true, "korea_marketwide": true, "japan_jpx": true, "hk_southbound": true}, "tw_stocks": 1075, "tw_foreign_col": "外陸資買賣超股數(不含外資自營商)", "tw
- `00:21:52` ✅ justhodl-asymmetric-hunter: 4 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"n_candidates_scored\": 275, \"n_tier_a_nobrainer\": 0, \"n_mu_grade\": 8, \"duration_s\": 3.2}"}
- `00:27:20` ✅ justhodl-bagger-engine: 368 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_scored\": 3826, \"tier_counts\": {\"potential_100x\": 30, \"potential_25x\": 30, \"potential_10x\": 30, \"steady_compounders\": 30}, \"top_5\": [\"PSTL\", \"STNE\", \"CMCL\", \"ESEA\", \"LCLN\"]}"}
- `00:27:20` ✅ justhodl-blackswan-watch: 124 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"list\": \"Black Swan Event\", \"resolved\": 383, \"alarm\": \"AMBER\"}"}
- `00:27:20` ✅ justhodl-cds-monitor: 13 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"composite\": 23.1, \"regime\": \"CALM\", \"alarm_board\": \"WATCH\", \"errors\": 0}"}
- `00:27:20` ✅ justhodl-chokepoint: 78 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"mode\": \"PROVISIONAL\", \"chokepoints\": 996, \"cheap\": 72}"}
- `00:27:20` ✅ justhodl-congress-alpha: 16 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"buys\": 15, \"logged\": 15}"}
- `00:27:20` ✅ justhodl-cross-asset-rv: 27 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"rv_state\": \"DISLOCATION_PRESENT\", \"n_dislocated\": 1, \"n_stretched\": 0, \"data_failed\": []}"}
- `00:27:20` ✅ justhodl-crypto-emergence: 3 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"complex_stage\": \"BEAR / DECLINING\", \"breadth50\": 0, \"emerging\": []}"}
- `00:27:20` ✅ justhodl-crypto-liquidity: 13 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"regime\": \"DRY-POWDER LOADED\", \"score\": 89.8, \"ssr_verdict\": \"INCONCLUSIVE\", \"fng_verdict\": \"INVERTED_DIAGNOSTIC\"}"}
- `00:27:20` ✅ justhodl-crypto-narratives: 1 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"stance\": \"RISK-OFF\", \"narrative_breadth_pct\": 19.9, \"n_categories\": 277}"}
- `00:27:20` ✅ justhodl-cyclical-bagger: 21 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"mode\": \"PROVISIONAL\", \"shape\": 6}"}
- `00:27:20` ✅ justhodl-deal-scanner: 10 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_prs\": 3596, \"n_deals\": 10, \"n_small_cap\": 8, \"n_high_materiality\": 5, \"logged\": 1}"}
- `00:27:20` ✅ justhodl-deep-value-screener: 14 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"n_universe\": 500, \"n_qualifying\": 353, \"n_tier_a\": 20, \"duration_s\": 14.2}"}
- `00:27:20` ✅ justhodl-dxy-predict: 165 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"list\": \"DXY FAMILY (21 lists)\", \"resolved\": 229, \"alarm\": \"AMBER\"}"}
- `00:27:20` ✅ justhodl-equity-ftd: 10 s, version fbf6c0e7: {"ok": true, "version": "1.1.1", "unchanged": true, "latest_tag": "202611b", "generated_at": "2026-12-24T00:22:25.865990+00:00"}
- `00:27:20` ✅ justhodl-euro-fragmentation: 23 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"score\": 65.2, \"regime\": \"FRAGMENTATION RISK\", \"france_oat_bund_bp\": 152.2, \"errors\": 0}"}
- `00:27:20` ✅ justhodl-floor-audit: 121 s, version fbf6c0e7: {"ok": 164, "universe": 170, "screened": 2905, "alerts": 94, "as_of": "2026-12-24T00:24:27+00:00"}
- `00:27:20` ✅ justhodl-fundamentals-engine: 27 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_covered\": 25, \"n_failed\": 0, \"summary\": {\"n_undervalued\": 3, \"n_overvalued\": 2, \"n_distress_risk\": 8, \"n_strong_quality\": 3, \"n_without_dcf_value\": 18, \"avg_dcf_gap_pct\": 40.4}}"}
- `00:27:20` ✅ justhodl-funding-plumbing: 4 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"regime\": \"FRAGILE\", \"score\": 67.8, \"bs\": \"FLAT\"}"}
- `00:27:20` ✅ justhodl-gap-metrics: 38 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": 10, \"total\": 12, \"elapsed_s\": 37.1}"}
- `00:27:20` ✅ justhodl-hot-money: 60 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"published\": true, \"generated_at\": \"2026-12-24T00:23:50.155970+00:00\", \"quality\": {\"status\": \"fresh\", \"fresh_boards\": 2, \"expected_boards\": 2, \"calendar_completeness_verified\": false, \"original_verified_rows\": 
- `00:27:20` ✅ justhodl-index-recon: 1 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": false, \"n_universe\": 1383}"}
- `00:27:20` ✅ justhodl-ipo-pipeline: 5 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"regime\": \"NO_DATA\", \"n_upcoming\": 0, \"n_recent_with_perf\": 0, \"avg_return_pct\": null}"}
- `00:27:20` ✅ justhodl-master-allocator: 7 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"contract\": \"master-allocation-research.v1\", \"posture\": \"WAIT\", \"confidence\": null, \"active_bps\": null, \"sizing_eligible\": false, \"execution_eligible\": false, \"signals_used\": 1, \"elapsed_s\": 6.3}"
- `00:27:20` ✅ justhodl-merger-arb-risk: 1 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"posture\": \"GREEN\", \"cluster_break_pct\": -0.92, \"n_live_deals\": 12, \"n_arb_positions\": 17}"}
- `00:27:20` ✅ justhodl-metals-miners: 3 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"complexes\": 5, \"universe\": 0, \"working\": []}"}
- `00:27:20` ✅ justhodl-opex-calendar: 3 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"state\": \"POST_OPEX\", \"prev\": \"POST_OPEX\", \"intensity\": 65, \"next_opex\": \"2027-01-15\"}"}
- `00:27:20` ✅ justhodl-pairs-scanner: 27 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_pairs\": 37, \"n_analyzed\": 37, \"n_extreme\": 0, \"n_extended\": 2, \"top_5\": [\"Broadcom vs Qualcomm\", \"Oil vs Broad Commodities\", \"Meta vs Google\", \"Spain vs Italy\", \"Korea vs Taiwan\"], \"duration_s
- `00:27:20` ✅ justhodl-rotation-dashboard: 11 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"scored\": 37, \"eligible\": 7, \"overweight\": [\"XLP\", \"XLRE\", \"RSP\", \"IWD\", \"XLV\"]}"}
- `00:27:20` ✅ justhodl-russell-recon-frontrun: 1 s, version fbf6c0e7: {"statusCode": 500, "body": "{\"error\": \"insufficient universe\", \"n\": 0}"}
- `00:27:20` ✅ justhodl-rv-iv-scanner: 4 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"state\": \"NORMAL\", \"signal_strength\": 0, \"vrp_spy\": -2.459381714643083, \"dispersion_gap\": null, \"basket_size\": 3}"}
- `00:27:20` ✅ justhodl-sec-filing-diff: 17 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"version\": \"1.0.1\", \"state\": \"NO_READING\", \"n_ok\": 0, \"n_high_severity_alerts\": 0, \"top_3_alerts\": []}"}
- `00:27:20` ✅ justhodl-vix-backwardation-trigger: 3 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"engine\": \"vix-backwardation-trigger\", \"version\": \"1.1\", \"as_of\": \"2026-12-24T00:24:03.248591+00:00\", \"state\": \"NULL\", \"prev_state\": \"NULL\", \"state_since\": \"2026-12-18T13:15:02.048022+00:00\", \"state_transi
- `00:27:20` ✅ justhodl-vol-regime: 4 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_with_iv\": 5, \"composite_score\": 25.0, \"composite_regime\": \"NORMAL\", \"duration_s\": 3.0}", "headers": {"Cache-Control": "private, no-store"}}
- `00:27:20` ✅ justhodl-vol-target-unwind: 4 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"state\": \"PANIC\", \"rv21\": 20.458586673007915, \"signal\": 80}"}
- `00:27:26` ✅ justhodl-deep-value-overlap: 5 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"scored\": 95, \"prime\": 28, \"top\": [\"INTU\", \"EXE\", \"OSCR\", \"BKNG\", \"FSLR\"]}"}
- `00:27:26` ✅ justhodl-catalyst: 3 s, version fbf6c0e7: {"tickers": 343, "classes": 7}
- `00:27:27` ✅ justhodl-conviction-engine: 6 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"book_posture\": \"MILDLY RISK-OFF\", \"n_setups\": 6, \"n_actionable\": 0, \"headline\": {\"subject\": \"US macro / housing cycle\", \"direction\": \"RISK-OFF / DEFENSIVE\", \"conviction\": 35, \"confidence\": \"LO
- `00:27:27` ✅ justhodl-crypto-confluence: 2 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"bullish_any\": 13, \"bullish_multi\": 1, \"bearish_any\": 2}"}
- `00:27:27` ✅ justhodl-edge-engine: 3 s, version fbf6c0e7: {"statusCode": 200, "headers": {"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "Content-Type", "Access-Control-Allow-Methods": "GET,POST,OPTIONS", "Content-Type": "application/json"}, "body": "{\"generated_at\": \"2026-12-24T00:27:24.01428
- `00:27:28` ✅ justhodl-allocator: 7 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"regime\": \"BALANCED_NEUTRAL\", \"n_overweights\": 0, \"n_underweights\": 1, \"cash_pct\": 20.0, \"duration_s\": 6.63}"}
- `00:27:30` ✅ justhodl-factor-regime: 7 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"risk_appetite\": -8.8, \"thrusts\": 3, \"leading\": 4}"}
- `00:27:39` ✅ justhodl-master-ranker: 9 s, version fbf6c0e7: {"statusCode": 200, "body": "{\"ok\": true, \"n_tickers\": 25, \"n_macro\": 8, \"n_tier_3_plus\": 6, \"n_tier_5_plus\": 0, \"regime\": \"UNKNOWN\", \"duration_s\": 7.16}"}
- `00:27:39` ⚠ justhodl-firm-stress: its new version is not in place yet (9f989717)
