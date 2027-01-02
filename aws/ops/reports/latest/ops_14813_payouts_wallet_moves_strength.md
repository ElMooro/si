# ops 14813 - payouts, wallet moves, strength

**Status:** success  
**Duration:** 263.8s  
**Finished:** 2026-12-22T03:55:57+00:00  

## Log
- `03:51:40` ✅ stage 1 justhodl-crypto-exchange-flows: data/crypto-exchange-flows.json written after 6s
- `03:51:40` ✅ stage 1 justhodl-coinbase-premium: data/coinbase-premium.json written after 6s
- `03:52:16` ✅ stage 1 justhodl-altseason: data/altseason.json written after 42s
- `03:52:16` ✅ stage 1 justhodl-strength: data/strength.json written after 36s
- `03:54:12` ✅ stage 2 justhodl-top-signals: data/top-signals.json written after 115s
- `03:54:12` ✅ stage 2 justhodl-bottom-signals: data/bottom-signals.json written after 109s
- `03:54:24` ✅ stage 2 justhodl-dxy-predict: data/dxy-predict.json written after 127s
- `03:54:24` ✅ stage 2 justhodl-blackswan-watch: data/blackswan-watch.json written after 109s
- `03:55:38` ✅ stage 3 justhodl-liq-indicators: data/liq-indicators.json written after 72s
- `03:55:38` ✅ stage 3 justhodl-macro-predict: data/macro-predict.json written after 6s
- `03:55:43` ✅ stage 3 justhodl-liquidity-reversal: data/liquidity-reversal.json written after 78s
- `03:55:50` ✅ stage 4 justhodl-crypto-confluence: data/crypto-confluence.json written after 6s
- `03:55:56` ✅ stage 4 justhodl-allocator: data/allocator.json written after 12s
- `03:55:56` ✅ stage 4 justhodl-canary-warroom: data/canary-warroom.json written after 6s
- `03:55:56` ✅ stage 4 justhodl-regime-conditional-router: data/regime-conditional-router.json written after 6s
- `03:55:56` ✅ stage 4 justhodl-domain-barometers: data/domain-barometers.json written after 6s
- `03:55:56` btc: {'cum_30d': -3195.2, 'cum_30d_pctile': None, 'regime': 'NOT READABLE (exchanges moved their own wallets on 7 of 30 days)', 'own_wallet_moves_30d': [{'date': '2026-12-04', 'coins': 27521.5}, {'date': '2026-12-10', 'coins': -206131.0}, {'date': '2026-12-11', 'coins': -180202.6}, {'date': '2026-12-12', 'coins': 87868.4}, {'date': '2026-12-16', 'coins': -60172.6}, {'date': '2026-12-17', 'coins': -98338.7}, {'date': '2026-12-18', 'coins': -85601.8}], 'own_wallet_moves_total': 17}
- `03:55:56` eth: {'cum_30d': 907879.6, 'cum_30d_pctile': 100, 'regime': 'HEAVY DISTRIBUTION (inflow)', 'own_wallet_moves_30d': [], 'own_wallet_moves_total': 7}
- `03:55:56` coinbase premium, CryptoQuant leg: {'marker': 'ops4222', 'premium': None, 'slug': None, 'note': 'CQ cross-check leg; null-honest until slug proves'}
- `03:55:56` top-signals: {'alarm': 'RED', 'n_red': 2, 'n_amber': 10, 'n_range_extreme': 75, 'top_movers': [{'symbol': 'NYSE:JOF', 'z': 4.54, 'dod_pct': -7.2}, {'symbol': 'FRED:SOFR30DAYAVG', 'z': 3.24, 'dod_pct': 0.68}, {'symbol': 'NASDAQ:PIZ', 'z': 2.75, 'dod_pct': -4.53}, {'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'CAPITALCOM:COPPER/TVC:GOLD', 'z': 2.36, 'dod_pct': 3.55}]}
- `03:55:56` bottom-signals: {'alarm': 'RED', 'n_red': 1, 'n_amber': 10, 'n_range_extreme': 60, 'top_movers': [{'symbol': 'NYSE:JOF', 'z': 4.54, 'dod_pct': -7.2}, {'symbol': 'NASDAQ:PIZ', 'z': 2.75, 'dod_pct': -4.53}, {'symbol': 'NYSE:NKE', 'z': 2.72, 'dod_pct': -6.65}, {'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'CAPITALCOM:COPPER/TVC:GOLD', 'z': 2.36, 'dod_pct': 3.55}]}
- `03:55:56` dxy-predict: {'alarm': 'AMBER', 'n_red': 0, 'n_amber': 4, 'n_range_extreme': 40, 'top_movers': [{'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'FRED:PCOPPUSDM', 'z': 2.22, 'dod_pct': -9.65}, {'symbol': 'AMEX:USDU', 'z': 1.81, 'dod_pct': 0.6}, {'symbol': '1/FRED:WFCDA', 'z': 1.72, 'dod_pct': 1.85}, {'symbol': 'FRED:WFCDA', 'z': 1.45, 'dod_pct': -1.41}]}
- `03:55:56` blackswan-watch: {'alarm': 'RED', 'n_red': 1, 'n_amber': 5, 'n_range_extreme': 45, 'top_movers': [{'symbol': 'FRED:CC4WSA', 'z': 3.26, 'dod_pct': -1.59}, {'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'FRED:PCOPPUSDM', 'z': 2.22, 'dod_pct': -9.65}, {'symbol': 'SGX:SGP2!', 'z': 2.12, 'dod_pct': 1.59}, {'symbol': 'OANDA:SG30SGD', 'z': 2.12, 'dod_pct': 1.59}]}
- `03:55:56` liq-indicators: {'alarm': 'RED', 'n_red': 2, 'n_amber': 1, 'n_range_extreme': 26, 'top_movers': [{'symbol': 'NYSE:JOF', 'z': 4.54, 'dod_pct': -7.2}, {'symbol': 'FRED:SOFR30DAYAVG', 'z': 3.24, 'dod_pct': 0.68}, {'symbol': 'NASDAQ:PIZ', 'z': 2.75, 'dod_pct': -4.53}, {'symbol': 'FRED:RIFSPPNA2P2D90NB', 'z': 1.95, 'dod_pct': 4.65}, {'symbol': '1-FRED:RIFSPPNA2P2D90NB', 'z': 1.92, 'dod_pct': 5.97}]}
- `03:55:57` macro-predict: {'alarm': 'AMBER', 'n_red': 0, 'n_amber': 0, 'n_range_extreme': 11, 'top_movers': [{'symbol': 'FRED:BAMLC0A4CBBB', 'z': 1.71, 'dod_pct': -2.4}, {'symbol': 'AMEX:BDRY', 'z': 1.19, 'dod_pct': 3.16}, {'symbol': 'FRED:WEI', 'z': 1.08, 'dod_pct': -12.75}, {'symbol': 'FRED:NFCILEVERAGE', 'z': 1.05, 'dod_pct': None}, {'symbol': 'FRED:RMFSL', 'z': 1.05, 'dod_pct': -0.43}]}
- `03:55:57` liquidity-reversal: {'alarm': 'ABSTAIN', 'top_movers': []}
- `03:55:57` strength, BKNG: [{'ticker': 'BKNG', 'ret_pct': 1.74, 'strength': 9.2, 'asset_class': 'stock'}, {'ticker': 'BKNG', 'ret_pct': 1.74, 'strength': 9.9, 'asset_class': 'stock'}]
