# ops 14806 - checked grades, auction calendars, industry shares, one bar

**Status:** success  
**Duration:** 751.4s  
**Finished:** 2026-12-22T03:50:44+00:00  

## Log
- `03:42:26` ✅ stage 1 justhodl-outcome-checker: data/signal-grades/summary.json written after 252s
- `03:42:26` ✅ stage 1 justhodl-pead-detector: data/pead-signals.json written after 18s
- `03:42:26` ✅ stage 1 justhodl-backlog: data/backlog.json written after 42s
- `03:42:26` ✅ stage 1 justhodl-forward-orders: data/forward-orders.json written after 66s
- `03:42:26` ✅ stage 1 justhodl-catalyst-calendar: data/catalyst-calendar.json written after 6s
- `03:42:33` ✅ stage 1 justhodl-sovereign-fiscal: data/sovereign-fiscal.json written after 18s
- `03:42:33` ✅ stage 1 justhodl-foreign-flows: data/foreign-flows.json written after 54s
- `03:42:33` ✅ stage 1 justhodl-auction-crisis-detector: data/auction-crisis.json written after 18s
- `03:46:35` ✅ stage 1 justhodl-buy-check: data/buy-check.json written after 501s
- `03:47:53` ✅ stage 2 justhodl-engine-leaderboard: data/engine-leaderboard.json written after 78s
- `03:47:53` ✅ stage 2 justhodl-alpha-council: data/alpha-council.json written after 78s
- `03:47:54` ✅ stage 2 justhodl-signal-optimizer: data/learned-weights.json written after 78s
- `03:48:00` ✅ stage 2 justhodl-sizing-engine: data/sizing.json written after 84s
- `03:48:42` ✅ stage 2 justhodl-magnitude-distributions: data/magnitude-distributions.json written after 126s
- `03:48:42` ✅ stage 2 justhodl-regime-conditional-trust: data/regime-conditional-trust.json written after 72s
- `03:48:42` ✅ stage 2 justhodl-signal-halflife: data/signal-halflife.json written after 84s
- `03:49:36` ✅ stage 2 justhodl-proven-alpha: data/proven-alpha.json written after 181s
- `03:49:36` ✅ stage 2 justhodl-backtest-engine: backtest/summary.json written after 48s
- `03:49:36` ✅ stage 2 justhodl-reports-builder: reports/scorecard.json written after 48s
- `03:49:36` ✅ stage 2 justhodl-chokepoint: data/chokepoint.json written after 48s
- `03:49:36` ✅ stage 2 justhodl-stock-buying: data/stock-buying.json written after 36s
- `03:50:43` ✅ stage 3 justhodl-strategy-portfolio: data/strategy-portfolio.json written after 66s
- `03:50:43` ✅ stage 3 justhodl-tool-verdicts: data/tool-verdicts.json written after 6s
- `03:50:43` ✅ stage 3 justhodl-firm-stress: data/firm-stress.json written after 6s
- `03:50:43` leaderboard: 98127 graded of 215959; largest average moves [90.14, -48.73, -35.42, 31.75, -27.63, -23.48]
- `03:50:43` council: [('macro_composite_z', 138, 79.7, 'SPY'), ('squeeze_risk', 364, 75.3, 'RIVN'), ('carry_risk', 489, 74.6, 'SPY'), ('crisis_dfii10_vs_gld', 289, 73.0, 'GLD'), ('carry-surface', 76, 77.6, 'AVGO'), ('gold-equity-rotation', 13, 92.3, 'SPY'), ('inventory-drawdown', 148, 74.3, 'ZIM'), ('capital-return', 155, 73.5, 'INTU'), ('sec-filing-diff', 161, 71.4, 'AMZN'), ('intraday-pulse', 213, 69.5, 'ARHS'), ('attention_distribution', 1610, 65.2, 'AEHR'), ('ml_risk', 183, 68.9, 'SPY')]; consensus [('PLAB', 'DOWN', 2), ('CF', 'DOWN', 2), ('PINS', 'DOWN', 2)]
- `03:50:43` proven alpha: {'n_families': 601, 'n_proven': 39, 'n_evaluating': 370, 'n_pending': 184, 'n_suppressed': 8, 'n_graded_signals': 98127, 'n_pending_signals': 46035}
- `03:50:43` proven: [('attention_distribution', 61.7, 277.7), ('attention_crowded', 61.7, 268.0), ('cycle_top', 63.8, 321.7), ('squeeze_risk', 75.3, 387.8), ('crisis_dfii10_vs_gld', 74.0, 241.4), ('eng:beta-laggards', 64.4, 198.2), ('eng:opportunities', 60.6, 154.1), ('hot_money_inflow', 67.0, 87.7), ('eng:best-ideas', 62.6, 154.5), ('eng:chart-vision', 62.1, 90.1), ('eng:intraday-pulse', 60.6, 216.5), ('eng:analyst-consensus', 64.9, 222.7), ('eng:smart-money-clusters', 62.8, 279.1), ('eng:stealth-accumulation', 62.8, 279.1), ('eng:asymmetric-scorer', 60.4, 20.4), ('eng:capital-return', 63.2, 299.5), ('jh_fusion', 67.7, 327.3), ('eng:buyback-yield-ranking', 68.0, 197.3), ('eng:inventory-drawdown', 64.2, 189.9), ('eng:earnings-quality', 61.6, 121.0), ('eng:deep-value-names', 63.3, 146.9), ('eng:dealer-gex', 64.5, 169.2), ('puell_multiple', 80.2, 579.7), ('eng:13f-positions', 62.9, 281.3), ('eng:smart-money-names', 63.1, 165.9)]
- `03:50:43` sizing, largest and smallest: [('hp_score', 30.0), ('eng:crypto-emergence', 30.0), ('crypto_etf_flow', 30.0), ('eng:intraday-pulse', 30.0), ('eng:scarcity-radar', 30.0), ('eng:concentration-liquidity', 30.0)]
- `03:50:44` backtest total -37.5321, realistic -40.8777
- `03:50:44` post-earnings drift: 1475 names, from -27.86 to 71.37
- `03:50:44` industry shares over 100%: 0 of 1558; Schwab [13.197]
- `03:50:44` auction calendar: 14 rows, {'response_complete': True, 'records_received': 14, 'selected': 14, 'outside_window': 0, 'invalid_records': 0, 'selected_with_field_issues': 9, 'duplicate_occurrences': 0, 'all_occurrences_retained': True, 'selection_complete': True, 'provider_universe_complete': False}
- `03:50:44` next auction: 52W BILL · DEC 22, written 2026-12-22T03:42:16.240019+00:00
- `03:50:44` foreign flows auctions: {'avg_indirect_pct_60d': 60.53192315792731, 'calls_eligible': False, 'complete_auction_universe_verified': False, 'eligible_returned_auctions': 13, 'history': {'bytes': 18235, 'key': 'data/foreign-research/histories/e78f4566afadddb5b6d5a020af67fe1bb29f983ddeed4dec43d741f70b4b7c09.json', 'kind': 'auctions', 'sha256': 'e78f4566afadddb5b6d5a020af67fe1bb29f983ddeed4dec43d741f70b4b7c09'}, 'n_auctions_6
- `03:50:44` catalyst calendar: {'FOMC': 1, 'AUCTION': 14, 'WITCHING': 0, 'REBALANCE': 0, 'BANK_EARNINGS': 1, 'EARNINGS': 38, 'EARNINGS_ACTUAL': 13, 'FDA': 0, 'GOV_CONTRACT': 10, 'ECON': 78, 'IPO': 0, 'LOCKUP': 0, 'QUARTER_END': 1, 'TAIWAN_SALES': 3, 'MARKET_HOLIDAY': 0, 'OPEX': 2, 'VIX_EXPIRY': 2}
- `03:50:44` proven tools: ['garch', 'cvar', 'corr', 'carry', 'bond', 'theme', 'rb_assets', 'rb_etfs', 'score', 'rv_infl', 'bc_asset', 'industry', 'pm_bond_mom', 'volfc', 'sprfc', 'run', 'pve', 'yoyf', 'c3y', 'ba_base', 'ba_ath']
- `03:50:44` weak: [('netliq', 'inst 0.37 before. Its lead after 2010 is thin (t 1.6; proven needs 2).'), ('vmq', '49% against -52%. Its lead after 2010 is thin (t 1.6; proven needs 2).'), ('best', ' 14.5% a year against 6.5% just holding, worst fall -27% against -51%.'), ('rb_ind', ' 9.7% a year against 9.2% for the group), not enough to lean on alone.'), ('rv_growth', ' for always guessing the usual side, and 86% against 51% in 1996-2010.'), ('brain', '11 of 482 rules from your notes held up in both halves of their test.'), ('betalead', ' a small sample). Its lead after 2010 is thin (t 1.1; proven needs 2).'), ('trendturns', '09 and 0.28 in 2010-2025, on data as revised later, which flatters it.'), ('pm_annprem', '49% against -54%. Its lead after 2010 is thin (t 1.6; proven needs 2).'), ('dd_gold', 'of the time after 2010 against 54% for always guessing the usual side.'), ('dd_btc', 'of the time after 2010 against 56% for always guessing the usual side.')]
