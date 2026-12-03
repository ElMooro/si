# ops 7207 - triage: which engines are alive and what they hold (read-only)

**Status:** success  
**Duration:** 14.9s  
**Finished:** 2026-12-03T15:09:47+00:00  

## Log
## off-exchange / dark pools

- `15:09:35` justhodl-dark-pool | schedule cron(31 23 ? * MON-FRI *) (off: 1) | 3 days: 18 runs, 18 failed | 300 s, 1024 MB | code of 2026-09-25
- `15:09:35`       data/dark-pool.json: written 1145 h ago (47.7 d), 1,454,842 B, monitor says SOURCE_STALE | 31 fields: board[0], call, calls_eligible, contract, counts[6], coverage[6], daily[5], dark_map[0], decision[4], distribution[0], dix[2], engine, evidence_dependencies[3], execution_eligible, forecast_qualified, generated_at, quality[4], record_shards[128], replay[2], scope, score, signal, sizing_eligible, state, symbols[14090], tickets[0], top_accumulation[0], top_distribution[0], top_picks[0], version, xray_map[0]
- `15:09:35` justhodl-dark-pool-weekly | schedule (justhodl-dark-pool-weekly-daily) | 3 days: 4 runs, 0 failed | 900 s, 3008 MB | code of 2026-11-30
- `15:09:35`       data/dark-pool-weekly.json: written 36 h ago (1.5 d), 179,122 B, monitor says FRESH | 18 fields: engine, version, schema, generated_at, as_of[3], finra_updated, note, tiers[2], totals_columns[8], totals[51], stocks, current, boards[8], venues[2], firms[2], source[8], files[2], run_seconds
- `15:09:35`       data/dark-pool-weekly/stocks.json: written 70 h ago (2.9 d), 2,395,932 B, monitor says None
- `15:09:35`       data/warm/dark-pool-weekly/_state/state.json.gz: written 36 h ago (1.5 d), 212,395 B, monitor says None
- `15:09:35` justhodl-finra-short | schedule (finra-short-sched) | 3 days: 3 runs, 0 failed | 300 s, 1024 MB | code of 2026-09-25
- `15:09:35`       data/finra-short.json: written 14 h ago (0.6 d), 534,535 B, monitor says FRESH | 33 fields: board[0], call, calls_eligible, contract, counts[5], daily_sources[61], data_date, dates[61], days_to_cover, decision[4], engine, evidence_dependencies[2], execution_eligible, forecast_qualified, generated_at, high_short_volume[0], methodology[11], point_fields[6], quality[5], record_shards[256], replay[2], scope, score, selection_cutoff, short_interest_shares, signal, sizing_eligible, squeeze_candidates[0], stocks[0], symbols[13607], tickets[0], top_picks[0], version
- `15:09:35` justhodl-short-pressure | schedule (short-pressure-sched) | 3 days: 3 runs, 0 failed | 300 s, 512 MB | code of 2026-09-25
- `15:09:36`       data/short-pressure.json: written 3 h ago (0.1 d), 534,535 B, monitor says FRESH | 33 fields: board[0], call, calls_eligible, contract, counts[5], daily_sources[61], data_date, dates[61], days_to_cover, decision[4], engine, evidence_dependencies[2], execution_eligible, forecast_qualified, generated_at, high_short_volume[0], methodology[11], point_fields[6], quality[5], record_shards[256], replay[2], scope, score, selection_cutoff, short_interest_shares, signal, sizing_eligible, squeeze_candidates[0], stocks[0], symbols[13607], tickets[0], top_picks[0], version
- `15:09:36` justhodl-regsho | schedule NONE | 3 days: 0 runs, 0 failed | 900 s, 512 MB | code of 2026-10-02
- `15:09:36`       data/regsho-threshold.json: ABSENT
- `15:09:36` justhodl-finra-full | schedule (justhodl-finra-full-6h); (justhodl-finra-full-weekly) | 3 days: 4 runs, 0 failed | 780 s, 1024 MB | code of 2026-11-03
- `15:09:36`       data/warm/finra-full/_state/state.json: written 13 h ago (0.5 d), 4,059 B, monitor says FRESH
- `15:09:36`       data/warm/finra-full/manifest.json: written 13 h ago (0.5 d), 433 B, monitor says FRESH
## share counts / buybacks

- `15:09:36` justhodl-share-flows | schedule (justhodl-share-flows-daily) | 3 days: 9 runs, 9 failed | 900 s, 4096 MB | code of 2026-09-26
- `15:09:36`       data/share-flows.json: written 1633 h ago (68.1 d), 7,595,375 B, monitor says SOURCE_STALE | 28 fields: call, calls_eligible, contract, corroborated_current_issuer_[1453], empty_responses, execution_eligible, forecast_qualified, generated_at, identity_index[6], independent_investment_votes, issuers[1615], methodology[10], metric_statuses[5], provider_responses, provider_rows, quality[11], record_statuses[5], replay[2], reported_names, score, sizing_eligible, snapshot_atomic, source_acquisition_completed, source_acquisition_started_a, source_manifest_sha256, sources[11305], unrequestable_label_origins[1], u
- `15:09:36` justhodl-buyback-engine | schedule cron(40 13 * * ? *) | 3 days: 3 runs, 0 failed | 600 s, 512 MB | code of 2026-11-21
- `15:09:36`       data/buyback-engine.json: written 1 h ago (0.1 d), 6,442,433 B, monitor says UNKNOWN | 39 fields: provider_sources[7], calendar_sources[7], capital_structure_context[20], input_eligibility[1], calls_eligible, sizing_eligible, execution_eligible, forecast_qualified, engine, version, measurement_contract, call, quality[3], generated_at, thesis, universe_n, n_scored, n_research_rows, n_fmp_resolved, n_excluded, excluded_sample[8], excluded[8], market_blackout[2], counts[8], scanner_state, unverified_scanner_records[39], high_conviction_pumps[0], fresh_authorizations[0], net_shrinkers[0], high_shareholde
- `15:09:36` justhodl-capital-return | schedule (capital-return-sched) | 3 days: 3 runs, 0 failed | 120 s, 256 MB | code of 2026-09-09
- `15:09:37`       data/capital-return.json: written 1 h ago (0.1 d), 54,190 B, monitor says FRESH | 11 fields: schema_version, method, generated_at, elapsed_s, ok, headline, how_to_read, n_evaluated, n_cannibals, cannibals[60], source
- `15:09:37` justhodl-cannibals | schedule (justhodl-cannibals-daily) | 3 days: 3 runs, 0 failed | 180 s, 256 MB | code of 2026-10-02
- `15:09:37`       data/cannibals.json: written 17 h ago (0.7 d), 1,615 B, monitor says FRESH | 10 fields: ok, version, generated_at, elapsed_s, n_rows_scanned, plans[0], logged, capital_structure_context[20], input_eligibility[1], methodology
- `15:09:37` justhodl-buyback-yield-ranking | schedule cron(2 14 * * ? *) (off: 1) | 3 days: 3 runs, 0 failed | 540 s, 1024 MB | code of 2026-11-21
- `15:09:37`       data/buyback-yield-ranking.json: written 1 h ago (0.0 d), 417,709 B, monitor says FRESH | 22 fields: engine, version, as_of, state, signal_strength, n_qualified, n_strong, n_medium, universe_size, universe_basis, n_book_candidates, book_as_of[7], price_source_counts[1], cashflow_source_counts[1], top_20_ranked[20], all_ranked[284], trade_tickets[20], n_tickets, methodology, sources[5], why_now, run_seconds
- `15:09:37` justhodl-buyback-scanner | schedule cron(0 12 ? * MON *) (off: 1) | 3 days: 0 runs, 0 failed | 300 s, 1024 MB | code of 2026-11-21
- `15:09:37`       data/buyback-scanner.json: written 75 h ago (3.1 d), 76,039 B, monitor says SOURCE_STALE | 23 fields: engine, version, as_of, state, state_description, signal_strength, n_total_candidates_8k, n_unique_tickers, n_enriched_opportunities, n_fresh_last_7d, annual_buyback_auth_usd_bn, lookback_days, tranche_priors_drift_90d_pct[4], cross_confirmation_multiplie[4], trigger_conditions[4], forward_expectations[3], top_opportunities[39], recommended_trade[3], why_now_explainer, methodology, sources[4], schedule, run_duration_seconds
## estimate revisions

- `15:09:37` justhodl-estimate-revisions | schedule cron(1 12 * * ? *) (off: 2) | 3 days: 18 runs, 18 failed | 120 s, 512 MB | code of 2026-11-21
- `15:09:37`       data/estimate-revisions.json: written 1299 h ago (54.1 d), 4,668,982 B, monitor says SOURCE_STALE | 44 fields: engine, version, measurement_contract, source_files[4], generated_at, acquisition_started_at, checked_as_of, status, estimate_transport[5], calendar_rows[724], calendar_original_http_retai, calendar_acquisition[12], calendar_evidence[7], calendar_transport[5], calendar_lineage, request_records[280], not_selected_calendar_indice[444], horizon_days, min_importance, request_limit, n_tracked, n_requested_occurrences, n_fmp_enriched, n_estimate_observations, n_with_history, n_state_keys, previous_publication[
- `15:09:37`       estimate-revisions/state.json: written 1611 h ago (67.1 d), 196,878 B, monitor says SOURCE_STALE
- `15:09:37` justhodl-eps-revision-velocity | schedule NONE | 3 days: 3 runs, 0 failed | 300 s, 1024 MB | code of 2026-11-21
- `15:09:38`       data/eps-revision-velocity.json: written 4 h ago (0.2 d), 8,236,348 B, monitor says UNKNOWN | 39 fields: engine, version, schema_version, source_files[2], source_imports[1], transport[6], bank_rung[11], measurement_contract, method, status, generated_at, acquisition_started_at, checked_as_of, estimate_baselines[7], acquisition_progress[16], retained_source_io[6], universe_acquisitions[2], legacy_static_backup[236], universe_membership[6], request_records[400], acquisition_policy[5], previous_publication[3], stats[4], n_estimate_observations, n_rating_observations, summary[3], all_qualifying[0], call, calls_
- `15:09:38` justhodl-earnings-whisper | schedule NONE | 3 days: 3 runs, 0 failed | 180 s, 1536 MB | code of 2026-10-26
- `15:09:38`       data/earnings-whisper.json: written 7 h ago (0.3 d), 13,159 B, monitor says FRESH | 11 fields: schema_version, method, as_of, n_upcoming, tier_counts[4], feed_health[6], top_setups[10], all_setups[10], duration_s, engine_version, input_bytes[7]
- `15:09:38` justhodl-starmine | schedule (justhodl-starmine-daily) | 3 days: 3 runs, 0 failed | 900 s, 1536 MB | code of 2026-11-21
- `15:09:38`       data/starmine.json: written 16 h ago (0.6 d), 40,539 B, monitor says FRESH | 23 fields: ok, version, generated_at, universe_regime, universe_median_composite_z, universe_source_tier, universe_basis, n_book_candidates, book_as_of[7], basis_counts[4], live_state[3], n_universe_analyzed, n_scored, median_rrm_raw, median_ptd_pct, median_esp_hit_pct, sector_breakdown_top_25[5], top_25_conviction[25], bottom_25_conviction[25], methodology[5], sources[5], edge_basis, log_summary[8]
- `15:09:38` justhodl-earnings-pead | schedule NONE | 3 days: 3 runs, 0 failed | 600 s, 1024 MB | code of 2026-11-21
- `15:09:38`       data/earnings-pead.json: written 7 h ago (0.3 d), 20,447,626 B, monitor says UNKNOWN
## track record

- `15:09:38` justhodl-research-backtest | schedule cron(2 11 * * ? *) (off: 1) | 3 days: 9 runs, 9 failed | 900 s, 2048 MB | code of 2026-10-25
- `15:09:38`       analytics/backtest_results.json: written 1251 h ago (52.1 d), 17,338,258 B, monitor says SOURCE_STALE
- `15:09:38` justhodl-track-record | schedule cron(0 13 * * ? *) | 3 days: 3 runs, 0 failed | 180 s, 512 MB | code of 2026-09-09
- `15:09:38`       data/track-record.json: written 2 h ago (0.1 d), 1,348 B, monitor says FRESH | 11 fields: schema_version, generated_at, duration_s, window[2], overall[7], by_tier[4], by_horizon[2], equity_curve[2], calibration_confidence, maturity, note
- `15:09:38` justhodl-signal-backtest | schedule cron(1 16 * * ? *) | 3 days: 3 runs, 0 failed | 420 s, 512 MB | code of 2026-11-21
- `15:09:38`       data/factor-ic.json: written 23 h ago (1.0 d), 1,630 B, monitor says FRESH
- `15:09:38`       data/signal-backtest.json: written 23 h ago (1.0 d), 27,960 B, monitor says FRESH | 18 fields: engine, version, generated_at, duration_s, n_observations, snapshots_used, maturity, overall[7], by_verdict[6], by_compounder_bucket[3], by_cap_bucket[4], by_revision[3], by_valuation_vs_peer[3], by_cheap_x_improving[9], by_verdict_stocks[6], by_compounder_stocks[3], note, ai_analysis[9]
- `15:09:38` justhodl-backtest-harness | schedule cron(1 22 * * ? *) (off: 1) | 3 days: 3 runs, 0 failed | 600 s, 512 MB | code of 2026-11-21
- `15:09:38`       data/_backtest/graded.json.gz: written 17 h ago (0.7 d), 8,145 B, monitor says None
- `15:09:38`       data/_backtest/state.json: written 17 h ago (0.7 d), 2,467,608 B, monitor says None
- `15:09:39`       data/backtest-harness.json: written 17 h ago (0.7 d), 4,622 B, monitor says FRESH | 15 fields: engine, version, generated_at, duration_s, universe_n, days, folds, horizon_days, n_pass, qualified_rules, mode_a_qualification[7], rules[8], live_signal_types[6], diagnostics[4], methodology
- `15:09:39` justhodl-signal-scorecard | schedule cron(30 10 * * ? *) | 3 days: 3 runs, 0 failed | 600 s, 1536 MB | code of 2026-12-03
- `15:09:39`       data/_state/signal-alpha-map.json: ABSENT
- `15:09:39`       data/_state/signal-enforcement-map.json: written 5 h ago (0.2 d), 15,767 B, monitor says None
- `15:09:39`       data/engine-alpha.json: written 5 h ago (0.2 d), 203 B, monitor says FRESH
- `15:09:39`       data/signal-scorecard.json: written 5 h ago (0.2 d), 833,585 B, monitor says FRESH | 26 fields: schema_version, method, generated_at, elapsed_s, n_outcomes_scanned, n_outcomes_scored, n_outcomes_neutral, n_outcomes_legacy, n_outcomes_unresolved, n_outcomes_quarantined, integrity[10], n_signals_tracked, n_signals_graded, n_promoted, n_deprecated, n_insufficient, avg_graded_wilson_lb, promoted_signals[0], deprecated_signals[0], alpha[11], data_quality_flags[385], scorecard[551], thresholds[5], interpretation, ssm_writes[2], ssm_ok
- `15:09:39` justhodl-outcome-checker | schedule cron(29 21 * * ? *) (off: 1) | 3 days: 9 runs, 9 failed | 900 s, 1024 MB | code of 2026-12-03
- `15:09:39` justhodl-equity-research | schedule NONE | 3 days: 162 runs, 0 failed | 300 s, 1024 MB | code of 2026-11-21
- `15:09:39`       equity-research/shared/constituents.json: written 1 h ago (0.0 d), 4,677 B, monitor says UNKNOWN
## lead-lag discovery

- `15:09:39` justhodl-causality-scanner | schedule cron(8 14 * * ? *) (off: 2) | 3 days: 9 runs, 9 failed | 600 s, 2048 MB | code of 2026-09-09
- `15:09:39`       data/causality-discoveries.json: written 1033 h ago (43.0 d), 247 B, monitor says SOURCE_STALE
- `15:09:39` justhodl-edge-discovery | schedule cron(3 11 ? * SUN *) | 3 days: 0 runs, 0 failed | 600 s, 1024 MB | code of 2026-12-03
- `15:09:39`       data/edge-discovery-graduated.json: written 100 h ago (4.2 d), 67 B, monitor says SOURCE_STALE | 2 fields: graduated[0], updated_at
- `15:09:39`       data/edge-discovery.json: written 100 h ago (4.2 d), 6,993 B, monitor says SOURCE_STALE
- `15:09:39` justhodl-leadlag-graph | schedule cron(1 13 * * ? *) | 3 days: 3 runs, 0 failed | 300 s, 512 MB | code of 2026-12-03
- `15:09:39`       data/lead-lag-graph.json: written 2 h ago (0.1 d), 16,682 B, monitor says FRESH
- `15:09:39` justhodl-apac-leadlag | schedule cron(15 10 * * ? *) | 3 days: 3 runs, 0 failed | 600 s, 512 MB | code of 2026-11-21
- `15:09:39`       data/apac-leadlag-series.json: written 5 h ago (0.2 d), 15,129 B, monitor says FRESH | 3 fields: generated_at, asia[3], us_close[6]
- `15:09:40`       data/apac-leadlag.json: written 5 h ago (0.2 d), 4,376 B, monitor says FRESH
## analogs

- `15:09:40` justhodl-positioning-analog | schedule cron(40 22 * * ? *) | 3 days: 18 runs, 18 failed | 240 s, 768 MB | code of 2026-11-21
- `15:09:40`       data/positioning-analog.json: written 928 h ago (38.7 d), 1,983 B, monitor says SOURCE_STALE | 15 fields: engine, version, generated_at, as_of_week, panel_weeks, dims, dims_dropped[1], dim_depth[7], vector_today_z[6], verdict, analogs[6], forward_stats[3], ai_outlook, ai_outlook_src, method
- `15:09:40` justhodl-historical-analogs | schedule cron(35 22 ? * MON-FRI *) | 3 days: 3 runs, 0 failed | 300 s, 1024 MB | code of 2026-12-03
- `15:09:40`       data/historical-analogs.json: written 17 h ago (0.7 d), 6,127 B, monitor says FRESH | 14 fields: version, generated_at, duration_s, today[9], feature_order[6], n_historical_dates_evaluated, unprecedentedness[4], k_neighbors, analogs[15], forward_distribution[4], directional_call, directional_description, methodology, data_sources[1]
- `15:09:40` justhodl-episode-reference | schedule cron(0 10 ? * * *) | 3 days: 3 runs, 0 failed | 120 s, 512 MB | code of 2026-09-09
- `15:09:40`       data/episode-reference.json: written 5 h ago (0.2 d), 114,266 B, monitor says FRESH | 8 fields: version, generated_at, duration_s, description, episodes[13], recessions[4], indicators[16], n_indicators
- `15:09:40` justhodl-institutional-footprint | schedule cron(10 23 ? * MON-FRI *) | 3 days: 3 runs, 0 failed | 240 s, 768 MB | code of 2026-10-01
- `15:09:40`       data/history/institutional-footprint.json: written 16 h ago (0.7 d), 7,666 B, monitor says UNKNOWN
- `15:09:40`       data/institutional-footprint.json: written 16 h ago (0.7 d), 12,298 B, monitor says FRESH | 22 fields: engine, version, generated_at, feeds_alive, feeds[20], posture[6], sectors[3], asset_classes[2], asset_ledger[11], dark_by_sector[0], pd[9], history[60], feeds_total, ai_dossier_src, stocks_usd_13f[2], primary_dealer_net, primary_dealer_note, stocks[7], dark_pool_footprint[6], conviction_moves[0], ai_dossier, method
## signal bookkeeping

- `15:09:40` justhodl-signal-genealogy | schedule cron(40 6 * * ? *) | 3 days: 18 runs, 18 failed | 600 s, 2048 MB | code of 2026-10-26
- `15:09:40`       data/signal-genealogy-research/cache/current.json: ABSENT
- `15:09:40`       data/signal-genealogy-research/current.json: written 866 h ago (36.1 d), 79,311 B, monitor says SOURCE_STALE
- `15:09:40` justhodl-signal-fabric | schedule cron(10 0 * * ? *) (off: 1) | 3 days: 10 runs, 9 failed | 300 s, 512 MB | code of 2026-10-02
- `15:09:40`       data/fabric-events.json: written 63 h ago (2.6 d), 743 B, monitor says SOURCE_STALE
- `15:09:40`       data/feature-bus.json: written 63 h ago (2.6 d), 16,152,325 B, monitor says SOURCE_STALE
- `15:09:40`       data/signal-fabric.json: written 63 h ago (2.6 d), 16,561,338 B, monitor says SOURCE_STALE
- `15:09:40` justhodl-best-setups | schedule cron(42 23 * * ? *) | 3 days: 3 runs, 0 failed | 120 s, 512 MB | code of 2026-10-02
- `15:09:40`       data/best-setups.json: written 15 h ago (0.6 d), 17,801,614 B, monitor says SOURCE_STALE
- `15:09:40` justhodl-signal-board | schedule cron(15 2 * * ? *) | 3 days: 3 runs, 0 failed | 600 s, 1024 MB | code of 2026-11-03
- `15:09:41`       data/signal-board.json: written 13 h ago (0.5 d), 147,712 B, monitor says FRESH | 28 fields: calls_eligible, capture_receipts_sha256, categories[20], composite_posture, composite_signal, contract, decision[4], deep_read, dependency_graph[6], elapsed_s, engines[99], execution_eligible, forecast_qualified, generated_at, method, n_engines, n_live, n_stale, note, original_provider_verified, point_in_time_qualified, registry_sha256, replay[2], schema_version, sizing_eligible, snapshot_atomic, source_status_counts[2], sources[98]
- `15:09:41` justhodl-signal-portfolio | schedule NONE | 3 days: 3 runs, 0 failed | 600 s, 512 MB | code of 2026-12-03
- `15:09:41`       portfolio/signal-portfolio-history.json: written 17 h ago (0.7 d), 37,236 B, monitor says UNKNOWN
- `15:09:41`       portfolio/signal-portfolio-state.json: written 17 h ago (0.7 d), 143,552 B, monitor says FRESH
- `15:09:41` justhodl-methodology-scout | schedule rate(7 days) | 3 days: 1 runs, 0 failed | 300 s, 512 MB | code of 2026-08-04
- `15:09:41`       data/methodology-gaps.json: written 61 h ago (2.5 d), 8,286 B, monitor says SOURCE_STALE
- `15:09:41`       data/methodology-kb.json: written 61 h ago (2.5 d), 12,427 B, monitor says SOURCE_STALE
- `15:09:41`       data/source-intel.json: written 61 h ago (2.5 d), 5,381 B, monitor says SOURCE_STALE
- `15:09:41` justhodl-shadow-lab | schedule cron(30 21 ? * MON-FRI *) | 3 days: 3 runs, 0 failed | 600 s, 512 MB | code of 2026-11-21
- `15:09:41`       data/shadow-lab.json: written 18 h ago (0.7 d), 6,187 B, monitor says FRESH | 10 fields: engine, version, debug_key_len, generated_at, elapsed_s, constitution, gap_roster_next[12], n_computed, n_logged, rows[40]
## catalogs

- `15:09:41` justhodl-feed-catalog | schedule cron(15 6 * * ? *) (off: 1) | 3 days: 18 runs, 18 failed | 840 s, 2048 MB | code of 2026-09-09
- `15:09:41`       data/feed-catalog.json: written 368 h ago (15.3 d), 20,011,493 B, monitor says SOURCE_STALE
- `15:09:41` justhodl-feed-registry | schedule (justhodl-feed-registry-daily) | 3 days: 3 runs, 0 failed | 600 s, 1024 MB | code of 2026-09-02
- `15:09:41`       data/feed-registry.json: written 8 h ago (0.3 d), 167,543 B, monitor says FRESH | 8 fields: ok, version, generated_at, elapsed_s, n_feeds, n_stale, stale[60], feeds[1233]
- `15:09:41` justhodl-data-census | schedule (data-census-daily) | 3 days: 5 runs, 3 failed | 900 s, 3008 MB | code of 2026-07-28
- `15:09:41`       data-census/paths-ledger.json: written 26 h ago (1.1 d), 191 B, monitor says FRESH
- `15:09:42`       data/data-census.json: written 26 h ago (1.1 d), 1,031 B, monitor says FRESH | 15 fields: engine, version, marker, generated_at, doctrine, consumes[3], totals[6], mislabel_candidates[0], measure_conflicts[0], gap_fill_candidates[0], metric_directory[0], by_source[0], artifacts[0], honesty, elapsed_s
- `15:09:42` justhodl-engine-registry | schedule (justhodl-engine-registry-daily) | 3 days: 3 runs, 0 failed | 300 s, 512 MB | code of 2026-10-08
- `15:09:42`       data/engine-registry.json: written 9 h ago (0.4 d), 600,996 B, monitor says FRESH | 10 fields: version, marker, generated_at, source, producers_generated_at, n_engines, count, n_scheduled, runtimes[3], engines[943]
- `15:09:42` justhodl-provider-catalog | schedule cron(13 22 * * ? *) | 3 days: 3 runs, 0 failed | 900 s, 1024 MB | code of 2026-10-09
- `15:09:42`       data/audit/provider-join-debug.json: written 17 h ago (0.7 d), 471 B, monitor says UNKNOWN
- `15:09:42`       data/audit/provider-join-lastgood.json: written 17 h ago (0.7 d), 71,783 B, monitor says UNKNOWN
- `15:09:42`       data/provider-catalog.json: written 17 h ago (0.7 d), 46,591 B, monitor says FRESH | 8 fields: as_of, providers[104], breakdown[2], series_extras[3], datasets_total, reconcile_ok, totals[5], search[5]
- `15:09:42`       data/search/provider-shards.json: written 17 h ago (0.7 d), 22,908 B, monitor says FRESH
- `15:09:42` justhodl-lambda-inventory | schedule cron(0 6 * * ? *) | 3 days: 3 runs, 0 failed | 300 s, 1024 MB | code of 2026-08-05
- `15:09:42`       data/audit/lambda-config-issues.json: written 9 h ago (0.4 d), 59,453 B, monitor says FRESH
- `15:09:42`       data/audit/lambda-health.json: written 9 h ago (0.4 d), 9,558 B, monitor says FRESH
- `15:09:42`       data/audit/lambda-inventory.json: written 9 h ago (0.4 d), 422,698 B, monitor says FRESH
- `15:09:42` justhodl-fleet-monitor | schedule (fleet-monitor-sched) (off: 3) | 3 days: 3 runs, 0 failed | 900 s, 1024 MB | code of 2026-11-21
- `15:09:42`       _health/fleet.json: written 13 h ago (0.5 d), 10,911 B, monitor says FRESH
- `15:09:43`       _health/fleet_last_alert.json: written 13 h ago (0.5 d), 109 B, monitor says UNKNOWN
## on-chain / crypto derivatives

- `15:09:43` justhodl-cryptoquant | schedule cron(5 21 * * ? *) | 3 days: 9 runs, 9 failed | 900 s, 1024 MB | code of 2026-10-25
- `15:09:43`       data/config/cryptoquant-spec.json: written 210 h ago (8.8 d), 157,292 B, monitor says UNKNOWN
- `15:09:43`       data/cryptoquant-onchain.json: written 210 h ago (8.8 d), 200,387 B, monitor says SOURCE_STALE | 22 fields: engine, version, generated_at, status, cadence, label, grading, plan_note, n_metrics, n_spec, n_paths, n_core_live, categories[9], ai_master_brief, ai_master_src, forecasts[8], metrics[171], composite_onchain_risk_z, read, max_staleness_days, errors[239], source
- `15:09:43`       data/cryptoquant-series.json: written 210 h ago (8.8 d), 2,320,584 B, monitor says SOURCE_STALE
- `15:09:43`       data/history/alt-px-cm.json: written 210 h ago (8.8 d), 643,366 B, monitor says UNKNOWN
- `15:09:43`       data/history/btc-price-cm.json: written 18 h ago (0.8 d), 177,401 B, monitor says UNKNOWN
- `15:09:43`       data/history/cryptoquant.json: written 210 h ago (8.8 d), 3,987,259 B, monitor says UNKNOWN
- `15:09:43`       data/history/eth-price-cm.json: written 18 h ago (0.8 d), 122,432 B, monitor says UNKNOWN
- `15:09:43` justhodl-cq-feed | schedule (cq-feed-daily) | 3 days: 3 runs, 0 failed | 900 s, 1024 MB | code of 2026-09-22
- `15:09:43`       data/cq-catalog.json: written 4 h ago (0.2 d), 5,701 B, monitor says UNKNOWN
- `15:09:43`       data/cq-feed.json: written 4 h ago (0.2 d), 17,139 B, monitor says FRESH | 8 fields: generated_at, marker, n_metrics, n_paths, metrics[22], prices[0], errors[166], elapsed_s
- `15:09:43` justhodl-onchain-ratios | schedule cron(31 15 * * ? *) (off: 1) | 3 days: 2 runs, 0 failed | 300 s, 768 MB | code of 2026-11-26
- `15:09:43`       data/onchain-ratios.json: written 24 h ago (1.0 d), 37,667 B, monitor says FRESH | 8 fields: generated_at, btc[17], eth[4], interpretation, fetch_duration_s, cryptoquant[15], resurrected, cycle_bands[10]
- `15:09:43` justhodl-crypto-exchange-flows | schedule cron(55 21 * * ? *) (off: 1) | 3 days: 3 runs, 0 failed | 120 s, 256 MB | code of 2026-08-01
- `15:09:43`       data/crypto-exchange-flows-history.json: written 17 h ago (0.7 d), 21,817 B, monitor says FRESH | 3 fields: series[151], updated_at, cq_flows[7]
- `15:09:44`       data/crypto-exchange-flows.json: written 17 h ago (0.7 d), 1,863 B, monitor says FRESH
- `15:09:44` justhodl-exchange-flows | schedule cron(10 15 * * ? *) | 3 days: 2 runs, 0 failed | 180 s, 512 MB | code of 2026-09-09
- `15:09:44`       data/exchange-flows.json: written 24 h ago (1.0 d), 11,499 B, monitor says FRESH | 5 fields: generated_at, btc[10], eth[10], interpretation, fetch_duration_s
- `15:09:44` justhodl-crypto-funding | schedule cron(57 4 * * ? *) (off: 1) | 3 days: 6 runs, 0 failed | 60 s, 512 MB | code of 2026-09-09
- `15:09:44`       data/crypto-funding.json: written 2050 h ago (85.4 d), 5,480 B, monitor says SOURCE_STALE | 12 fields: generated_at, generated_at_unix, version, source, elapsed_seconds, config[3], market_composite[15], composite_regime, composite_signal, regime_changed_from_prior, squeeze_candidates[5], by_coin[9]
- `15:09:44` justhodl-hyperliquid-perps | schedule (hyperliquid-perps-sched) | 3 days: 3 runs, 0 failed | 60 s, 256 MB | code of 2026-06-28
- `15:09:44`       data/hyperliquid-perps-history.json: written 12 h ago (0.5 d), 237,105 B, monitor says UNKNOWN | 1 fields: series[2000]
- `15:09:44`       data/hyperliquid-perps.json: written 12 h ago (0.5 d), 1,816 B, monitor says FRESH
- `15:09:44` justhodl-crypto-basis | schedule cron(25 2 * * ? *) (off: 1) | 3 days: 3 runs, 0 failed | 90 s, 256 MB | code of 2026-09-09
- `15:09:44`       data/crypto-basis-history.json: written 13 h ago (0.5 d), 17,603 B, monitor says FRESH | 2 fields: series[153], updated_at
- `15:09:44`       data/crypto-basis.json: written 13 h ago (0.5 d), 13,584 B, monitor says FRESH
- `15:09:44` justhodl-crypto-intel | schedule NONE (off: 1) | 3 days: 15 runs, 0 failed | 180 s, 1024 MB | code of 2026-10-02
- `15:09:44`       crypto-intel.json: written 1 h ago (0.1 d), 6,826,572 B, monitor says UNKNOWN
- `15:09:44`       data/crypto-intel-history.json: written 1 h ago (0.1 d), 1,349,381 B, monitor says UNKNOWN | 2 fields: points[2880], last_alerts[17]
## catalysts / tickets

- `15:09:44` justhodl-catalyst-clusters | schedule (justhodl-catalyst-clusters-daily) | 3 days: 3 runs, 0 failed | 180 s, 512 MB | code of 2026-09-28
- `15:09:45`       data/catalyst-clusters.json: written 1609 h ago (67.0 d), 144 B, monitor says SOURCE_STALE | 4 fields: schema_version, generated_at, status, error
- `15:09:45` justhodl-catalyst-calendar | schedule cron(0 12 * * ? *) | 3 days: 3 runs, 0 failed | 120 s, 512 MB | code of 2026-11-26
- `15:09:45`       data/catalyst-calendar.json: written 3 h ago (0.1 d), 169,972 B, monitor says FRESH | 16 fields: schema_version, method, version, as_of, window_days, n_events, n_ahead, n_past, events[315], by_type[12], by_type_ahead[10], by_source[16], sources[18], high_impact_next_7d, high_impact_next_30d, duration_s
- `15:09:45` justhodl-catalyst-chain | schedule (justhodl-catalyst-chain-daily) | 3 days: 3 runs, 0 failed | 90 s, 512 MB | code of 2026-08-17
- `15:09:45`       data/catalyst-chain.json: written 17 h ago (0.7 d), 36,894 B, monitor says FRESH | 11 fields: v, engine, as_of, generated_at, doctrine, inputs[4], chains[60], unpriced[30], completed[0], diag[4], status
- `15:09:45` justhodl-catalyst-classifier | schedule (justhodl-catalyst-classifier-daily) | 3 days: 3 runs, 0 failed | 300 s, 768 MB | code of 2026-09-28
- `15:09:45`       data/catalysts.json: written 1 h ago (0.0 d), 6,357 B, monitor says FRESH
- `15:09:45` justhodl-prepump-summary | schedule (justhodl-prepump-summary-30min) | 3 days: 3 runs, 0 failed | 60 s, 256 MB | code of 2026-10-01
- `15:09:45`       data/pump-radar-summary.json: written 13 h ago (0.5 d), 6,537 B, monitor says FRESH
- `15:09:45`       data/pump-radar-summary.json.gz: written 13 h ago (0.5 d), 1,987 B, monitor says None
- `15:09:45`       data/pump-radar-summary.plain.json: written 13 h ago (0.5 d), 6,537 B, monitor says FRESH
- `15:09:45` justhodl-pump-radar-brief | schedule (justhodl-pump-radar-brief-daily) | 3 days: 3 runs, 0 failed | 300 s, 768 MB | code of 2026-10-01
- `15:09:45`       data/pump-radar-brief.json: written 2 h ago (0.1 d), 14,467 B, monitor says FRESH | 31 fields: acquisition_started_at, brief_markdown, call, call_semantics, calls_eligible, conviction_grade, coverage[6], disclaimer, execution_eligible, executive_summary, generated_at, macro_frame, market_temperature[4], measurement_contract, model, model_requests, notifications_sent, quality[2], ranking_eligible, replay[4], risk_warnings[4], schema_version, sizing_eligible, source_versions[13], sources[13], status, top_2_pair_trades[0], top_3_long_ideas[0], what_to_watch_today[0], whats_changed_data[3], whats_chan
- `15:09:45` justhodl-pump-positioning | schedule (justhodl-pump-positioning-hourly) | 3 days: 2 runs, 0 failed | 300 s, 768 MB | code of 2026-11-21
- `15:09:45`       data/pump-positioning.json: written 24 h ago (1.0 d), 7,181 B, monitor says FRESH | 29 fields: acquisition_started_at, acquisitions[0], aggressive_basket[13], bank_rung[6], call, call_semantics, calls_eligible, candidates[0], coverage[5], execution_eligible, forecast_qualified, generated_at, limitations[6], macro_regime, measurement_contract, model_requests, n_candidates, notifications_sent, portfolio_basket[13], price_observations[0], quality[2], ranking_eligible, replay[4], schema_version, selection[5], sizing_assumptions, sizing_eligible, source_inputs[6], status
- `15:09:45` justhodl-ticket-ai-rationale | schedule cron(5 15 * * ? *) | 3 days: 3 runs, 0 failed | 180 s, 512 MB | code of 2026-10-01
- `15:09:45`       data/trade-tickets-ai-rationale.json: written 1587 h ago (66.1 d), 18,137 B, monitor says SOURCE_STALE
- `15:09:45` justhodl-trade-tickets | schedule cron(25 19 ? * MON-FRI *) | 3 days: 3 runs, 0 failed | 180 s, 512 MB | code of 2026-12-03
- `15:09:45`       data/trade-tickets.json: written 20 h ago (0.8 d), 1,169 B, monitor says FRESH
- `15:09:45` justhodl-trade-ticket-monitor | schedule cron(10 20 ? * MON-FRI *) | 3 days: 281 runs, 0 failed | 60 s, 512 MB | code of 2026-12-03
- `15:09:45`       data/_alerts/trade-monitor-state.json: written 1585 h ago (66.0 d), 172 B, monitor says None
- `15:09:45`       data/trade-monitor-snapshots.json: written 1585 h ago (66.0 d), 140 B, monitor says SOURCE_STALE
- `15:09:45` justhodl-prepump-alerts-router | schedule cron(19 14 * * ? *) | 3 days: 3 runs, 0 failed | 60 s, 512 MB | code of 2026-09-21
- `15:09:45`       data/_alerts/prepump-router-state.json: written 1 h ago (0.0 d), 524 B, monitor says None
## filings

- `15:09:45` justhodl-sec-10kq | schedule cron(7 5 * * ? *) | 3 days: 3 runs, 0 failed | 300 s, 768 MB | code of 2026-09-27
- `15:09:46`       data/10kq-filings.json: written 418 h ago (17.4 d), 6,573,546 B, monitor says UNKNOWN
- `15:09:46` justhodl-sec-filing-diff | schedule (justhodl-sec-filing-diff-daily) | 3 days: 3 runs, 0 failed | 600 s, 1024 MB | code of 2026-10-01
- `15:09:46`       data/sec-filing-diff.json: written 3 h ago (0.1 d), 7,508 B, monitor says FRESH | 14 fields: engine, version, generated_at, state, universe_size, n_ok, n_critical, n_elevated, n_high_severity_alerts, high_severity_alerts[0], per_ticker_results[20], severity_categories[9], methodology[7], duration_seconds
- `15:09:46`       sec-filings-cache/company-tickers.json: written 4683 h ago (195.1 d), 792,782 B, monitor says UNKNOWN
- `15:09:46` justhodl-edgar-full-index | schedule cron(35 5 * * ? *) | 3 days: 3 runs, 0 failed | 300 s, 2048 MB | code of 2026-09-18
- `15:09:46`       data/warm/edgar-filings/latest-summary.json: written 10 h ago (0.4 d), 664 B, monitor says FRESH
- `15:09:46` justhodl-sec-8k | schedule NONE (off: 1) | 3 days: 0 runs, 0 failed | 300 s, 768 MB | code of 2026-09-27
- `15:09:46`       data/8k-filings.json: written 1145 h ago (47.7 d), 5,500,804 B, monitor says UNKNOWN
- `15:09:46` justhodl-xbrl-fundamentals | schedule (justhodl-xbrl-fundamentals-schedule) (off: 1) | 3 days: 0 runs, 0 failed | 900 s, 2048 MB | code of 2026-10-02
- `15:09:46`       data/xbrl-fundamentals-index.json: written 105 h ago (4.4 d), 810,959 B, monitor says SOURCE_STALE | 4 fields: generated_at, schema_version, n_tickers, tickers[6039]
- `15:09:46`       data/xbrl-fundamentals/_state.json: written 105 h ago (4.4 d), 221,094 B, monitor says UNKNOWN
- `15:09:46` justhodl-sec-ratios | schedule (justhodl-sec-ratios-daily) | 3 days: 2 runs, 0 failed | 900 s, 3008 MB | code of 2026-12-02
- `15:09:46`       data/warm/sec-ratios/_state.json.gz: written 8 h ago (0.3 d), 102,621 B, monitor says None
- `15:09:46`       data/warm/sec-ratios/fundamentals.json.gz: written 8 h ago (0.3 d), 836,154 B, monitor says None
- `15:09:46`       data/warm/sec-ratios/latest.json.gz: written 8 h ago (0.3 d), 594,772 B, monitor says None
- `15:09:46`       data/warm/sec-ratios/manifest.json: written 8 h ago (0.3 d), 4,620 B, monitor says None
## china

- `15:09:46` justhodl-china-liquidity | schedule cron(30 14 ? * MON-FRI *) | 3 days: 6 runs, 0 failed | 120 s, 256 MB | code of 2026-09-30
- `15:09:46`       data/china-liquidity-history.json: written 505 h ago (21.0 d), 30,469 B, monitor says SOURCE_STALE | 3 fields: history_basis, snapshots[191], updated_at
- `15:09:46`       data/china-liquidity.json: written 505 h ago (21.0 d), 4,018,933 B, monitor says SOURCE_STALE
- `15:09:46`       pboc/afre-flow-cache.json: written 505 h ago (21.0 d), 226 B, monitor says UNKNOWN
- `15:09:46` justhodl-asia-leads | schedule (justhodl-asia-leads-daily) | 3 days: 3 runs, 0 failed | 300 s, 512 MB | code of 2026-11-21
- `15:09:46`       asia/kr-flash-tape.json: written 1 h ago (0.0 d), 51 B, monitor says UNKNOWN
- `15:09:46`       asia/tw-orders-levels.json: written 1 h ago (0.0 d), 111 B, monitor says UNKNOWN
- `15:09:47`       data/asia-leads.json: written 1 h ago (0.0 d), 323,865 B, monitor says FRESH | 26 fields: calls_eligible, compiler_sha256[4], contract, disclaimer, elapsed_s, elapsed_status, engine, execution_eligible, forecast_qualified, generated_at, korea_exports[21], korea_flash[14], korea_flash_tape[13], legacy_calculation[13], measurement_review[9], methodology[2], portfolio_action, publication_context[6], quality[3], research_limits, siblings[2], sizing_eligible, sources[2], taiwan_exports[21], taiwan_orders[25], version
- `15:09:47`       kcs/flash-cache.json: ABSENT
- `15:09:47` justhodl-global-tide | schedule cron(30 11 * * ? *) | 3 days: 3 runs, 0 failed | 180 s, 512 MB | code of 2026-09-09
- `15:09:47`       data/global-tide.json: written 4 h ago (0.2 d), 1,483 B, monitor says FRESH | 18 fields: engine, version, generated_at, fed[6], ecb[7], boj[7], china[5], gli[5], hy_oas_pct, hy_oas_3m_chg_bp, nfci, risk[3], indicators[0], spx_60d_pct, n_flashing, headline, read, duration_s
## sizing

- `15:09:47` justhodl-position-sizer | schedule cron(9 6 * * ? *) | 3 days: 3 runs, 0 failed | 60 s, 256 MB | code of 2026-09-29
- `15:09:47`       data/position-sizing.json: written 1552 h ago (64.7 d), 2,734 B, monitor says SOURCE_STALE
- `15:09:47` justhodl-risk-sizer | schedule NONE | 3 days: 3 runs, 0 failed | 60 s, 256 MB | code of 2026-09-11
- `15:09:47`       data/risk-sizer.json: written 4 h ago (0.2 d), 55,410 B, monitor says None
- `15:09:47`       risk/recommendations.json: written 4 h ago (0.2 d), 55,410 B, monitor says None
- `15:09:47` justhodl-portfolio-sizer | schedule cron(45 19 * * ? *) (off: 1) | 3 days: 3 runs, 0 failed | 180 s, 512 MB | code of 2026-12-03
- `15:09:47`       portfolio/sizing-alert-history.json: written 1821 h ago (75.9 d), 2 B, monitor says None
- `15:09:47`       portfolio/sizing.json: written 19 h ago (0.8 d), 1,474 B, monitor says None
- `15:09:47` ✅ read complete
