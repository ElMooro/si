# ops 14818 - leaderboard, risk sizes, back test, best ideas

**Status:** success  
**Duration:** 296.2s  
**Finished:** 2026-12-22T04:38:02+00:00  

## Log
- `04:34:27` ✅ stage 1 justhodl-engine-leaderboard: data/engine-leaderboard.json written after 80s
- `04:34:27` ✅ stage 1 justhodl-risk-sizer: risk/recommendations.json written after 6s
- `04:34:27` ✅ stage 1 justhodl-backtest-engine: backtest/summary.json written after 49s
- `04:34:27` ✅ stage 1 justhodl-best-ideas: data/best-ideas.json written after 18s
- `04:34:27` ✅ stage 1 justhodl-corp-calendar: data/corp-calendar/payouts.json written after 6s
- `04:38:01` ✅ stage 2 justhodl-top-signals: data/top-signals.json written after 112s
- `04:38:01` ✅ stage 2 justhodl-bottom-signals: data/bottom-signals.json written after 121s
- `04:38:01` ✅ stage 2 justhodl-liq-indicators: data/liq-indicators.json written after 61s
- `04:38:01` ✅ stage 2 justhodl-dxy-predict: data/dxy-predict.json written after 127s
- `04:38:01` ✅ stage 2 justhodl-blackswan-watch: data/blackswan-watch.json written after 110s
- `04:38:01` leaderboard: 98127 graded of 215962; largest average moves [90.14, -48.73, -35.42, 31.75, -27.63, -23.48]
- `04:38:02` backtest 2026-12-22T04:33:08.441193+00:00: total -37.5321, realistic -40.8777
- `04:38:02` ideas: 10 of 109; scorer from August: {'label': 'Asymmetric Scorer', 'family': 'VALUE', 'status': 'stopped, last written 2026-08-04', 'n': 0}
- `04:38:02` top: [('INTU', None, 276.47), ('CRM', None, 155.35), ('ADBE', None, 202.61), ('DECK', None, 75.7), ('OSCR', None, None), ('TK', None, None), ('WSM', None, 182.15), ('PICS', None, None), ('ELV', None, 378.87), ('MSFT', None, 458.76), ('AII', None, None), ('AVGO', None, 391.05)]
- `04:38:02` payouts kept: 7793; [['ECON', '2026-12-18', 2.7647], ['JOF', '2026-12-15', 0.0956], ['JOF', '2026-12-21', 0.8649], ['PIZ', '2026-12-21', 2.71111]]
- `04:38:02` top-signals: {'alarm': 'RED', 'n_red': 1, 'n_amber': 8, 'n_range_extreme': 69, 'top_movers': [{'symbol': 'FRED:SOFR30DAYAVG', 'z': 3.24, 'dod_pct': 0.68}, {'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'CAPITALCOM:COPPER/TVC:GOLD', 'z': 2.36, 'dod_pct': 3.55}, {'symbol': 'FRED:PCOPPUSDM', 'z': 2.22, 'dod_pct': -9.65}, {'symbol': 'SGX:SGP2!', 'z': 2.12, 'dod_pct': 1.59}]}
- `04:38:02` bottom-signals: {'alarm': 'AMBER', 'n_red': 0, 'n_amber': 8, 'n_range_extreme': 54, 'top_movers': [{'symbol': 'NYSE:NKE', 'z': 2.74, 'dod_pct': -6.65}, {'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'CAPITALCOM:COPPER/TVC:GOLD', 'z': 2.36, 'dod_pct': 3.55}, {'symbol': 'FRED:PCOPPUSDM', 'z': 2.22, 'dod_pct': -9.65}, {'symbol': 'SGX:SGP2!', 'z': 2.12, 'dod_pct': 1.59}]}
- `04:38:02` liq-indicators: {'alarm': 'AMBER', 'n_red': 1, 'n_amber': 0, 'n_range_extreme': 23, 'top_movers': [{'symbol': 'FRED:SOFR30DAYAVG', 'z': 3.24, 'dod_pct': 0.68}, {'symbol': 'FRED:RIFSPPNA2P2D90NB', 'z': 1.95, 'dod_pct': 4.65}, {'symbol': '1-FRED:RIFSPPNA2P2D90NB', 'z': 1.92, 'dod_pct': 5.97}, {'symbol': 'NASDAQ:SOCL', 'z': 1.89, 'dod_pct': 2.73}, {'symbol': 'TSE:TOPIX', 'z': 1.8, 'dod_pct': 2.54}]}
- `04:38:02` dxy-predict: {'alarm': 'AMBER', 'n_red': 0, 'n_amber': 4, 'n_range_extreme': 38, 'top_movers': [{'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'FRED:PCOPPUSDM', 'z': 2.22, 'dod_pct': -9.65}, {'symbol': 'AMEX:USDU', 'z': 1.81, 'dod_pct': 0.6}, {'symbol': '1/FRED:WFCDA', 'z': 1.72, 'dod_pct': 1.85}, {'symbol': 'FRED:WFCDA', 'z': 1.45, 'dod_pct': -1.41}]}
- `04:38:02` blackswan-watch: {'alarm': 'RED', 'n_red': 1, 'n_amber': 5, 'n_range_extreme': 42, 'top_movers': [{'symbol': 'FRED:CC4WSA', 'z': 3.26, 'dod_pct': -1.59}, {'symbol': 'AMEX:PGHY', 'z': 2.5, 'dod_pct': 0.92}, {'symbol': 'FRED:PCOPPUSDM', 'z': 2.22, 'dod_pct': -9.65}, {'symbol': 'SGX:SGP2!', 'z': 2.12, 'dod_pct': 1.59}, {'symbol': 'OANDA:SG30SGD', 'z': 2.12, 'dod_pct': 1.59}]}
