# ops 14801 - corrected pickers, first run

**Status:** success  
**Duration:** 1549.2s  
**Finished:** 2026-12-22T01:23:14+00:00  

## Log
- `01:11:19` ✅ stage 1 justhodl-asset-picker: data/asset-picker.json written after 109s
- `01:12:19` ✅ stage 1 justhodl-opportunity-finder: data/opportunity-finder.json written after 108s
- `01:12:23` ✅ stage 1 justhodl-risk-engine: data/risk-engine.json written after 72s
- `01:20:47` ✅ stage 2 justhodl-risk-reward: data/risk-reward.json written after 504s
- `01:23:13` ✅ stage 3 justhodl-sell-rules: data/sell-signals.json written after 146s
- `01:23:14` finder cheap_opt passed False edge 0.019 / 0.119 t -0.82 / 0.93 now 2
- `01:23:14` finder analog passed False edge 0.025 / 0.01 t 0.64 / 1.29 now 23
- `01:23:14` finder washout passed False edge -0.069 / 0.021 t -0.31 / -0.19 now 5
- `01:23:14` finder drawdown passed False edge -0.068 / 0.051 t -0.75 / -0.56 now 14
- `01:23:14` finder cot_short passed False edge -0.13 / -0.013 t -1.62 / -1.38 now 7
- `01:23:14` finder fear passed False edge -0.111 / -0.112 t -1.93 / -1.31 now 0
- `01:23:14` finder vol_spike passed False edge -0.233 / 0.165 t 0.13 / -0.18 now 0
- `01:23:14` finder trend passed False edge 0.058 / 0.067 t 2.04 / 1.46 now 35
- `01:23:14` finder carry passed False edge 0.097 / -0.22 t -0.98 / -0.72 now 0
- `01:23:14` finder value passed False edge 0.053 / -0.307 t -0.65 / -0.35 now 0
- `01:23:14` finder ml passed False edge 0.062 / 0.048 t -1.07 / 1.44 now 35
- `01:23:14` finder currencies: [('FX:JPY', 0.006189, []), ('GBPUSD', 1.27649, []), ('AUDUSD', 0.64944, []), ('FX:KRW', 0.00075, []), ('FX:CAD', 0.696088, []), ('FX:CHF', 1.155936, []), ('EURUSD', 1.0704, []), ('FX:INR', 0.010827, []), ('FX:MXN', 0.050182, []), ('FX:BRL', 0.177245, [])]
- `01:23:14` sell rows 678, can_sell {'stock': False, 'fund': False, 'index': False, 'bond': False, 'commodity': True, 'currency': True, 'crypto': False}, worked {'stock': [], 'fund': [], 'index': [], 'bond': [], 'commodity': ['death', 'regime', 'sma10m', 'stop15', 'trail20'], 'currency': ['dist', 'ma200', 'regime', 'trail20', 'tsmom'], 'crypto': ['regime']}
- `01:23:14` sell verdicts: {'Sell': 16, 'Watch': 477, 'Hold': 185}
- `01:23:14` sell checks: [('SPY', 'fund', 731.48, 'Watch', ['ma50', 'ma200', 'chand3']), ('GLD', 'commodity', 331.29, 'Sell', ['ma50', 'ma200', 'sma10m', 'tsmom', 'rs3m', 'dist', 'chand3', 'trail20', 'stack_trend']), ('FXF', 'currency', 101.5, 'Sell', ['ma50', 'ma200', 'sma10m', 'tsmom', 'dist', 'chand3', 'stack_trend']), ('FXY', 'currency', 56.65, 'Sell', ['ma50', 'ma200', 'sma10m', 'tsmom', 'chand3', 'stack_trend']), ('BTCUSD', 'crypto', 45008.3, 'Watch', ['ma50', 'ma200', 'sma10m', 'tsmom', 'rs3m', 'volshock', 'dist', 'chand3', 'trail20', 'stack_trend']), ('CLUSD', 'commodity', 81.67, 'Sell', ['ma50', 'ma200', 'sma10m', 'dist', 'chand3', 'trail20', 'stack_trend']), ('EURUSD', 'currency', 1.07, 'Sell', ['ma50', 'ma200', 'sma10m', 'tsmom', 'dist', 'chand3', 'stack_trend']), ('GCUSD', 'commodity', 3635.9, 'Sell', ['ma50', 'ma200', 'sma10m', 'tsmom', 'rs3m', 'dist', 'chand3', 'trail20', 'stack_trend']), ('USDCHF', 'currency', 0.8662, 'Hold', []), ('USDJPY', 'currency', 161.75, 'Hold', [])]
- `01:23:14` picker ideas: [('SPY', 0.1291, -0.064, 0.3176), ('QUS', 0.1494, None, None), ('DBEF', 0.1319, None, None), ('QUAL', 0.1565, -0.0627, 0.3288), ('EQWL', 0.152, None, None), ('DGRO', 0.148, None, None), ('USMV', 0.1378, 0.0194, 0.2272), ('RWL', 0.1524, None, None), ('SPGP', 0.1736, None, None), ('SCHX', 0.1578, None, None), ('IWL', 0.1625, None, None), ('TILT', 0.1537, None, None)]
- `01:23:14` risk meter keys: ['engine', 'version', 'generated_at', 'as_of', 'bench', 'since', 'months', 'head_months', 'plans', 'head_plan', 'paths', 'key', 'columns', 'rows', 'spx', 'picks_found', 'coverage', 'source', 'method', 'options', 'calibration', 'elapsed_seconds']
