# ops 14824 - insiders, options and the ticker index again

**Status:** failure  
**Duration:** 32.5s  
**Finished:** 2026-12-22T06:37:41+00:00  

## Log
- `06:37:22` ✅ stage 1 justhodl-insider-radar: data/insider-radar.json written after 12s
- `06:37:22` ✅ stage 1 justhodl-insider-sell-cluster: data/insider-sell-cluster.json written after 6s
- `06:37:28` ✅ stage 1 justhodl-options-flow: flow-data.json written after 18s
- `06:37:28` ✅ stage 1 justhodl-options-gamma: data/options-gamma.json written after 6s
- `06:37:41` ✅ stage 2 justhodl-insider-buyback-confluence: data/insider-buyback-confluence.json written after 12s
- `06:37:41` insider buys: version 1.4.0, 2383 in 30 days; same line twice 1; largest [('KYMR', '2026-11-25', 425.6), ('DAL', '2026-12-18', 160.1), ('KYMR', '2026-11-25', 125.0), ('NNI', '2026-12-17', 85.8), ('DAL', '2026-12-16', 58.8), ('KNOP', '2026-12-21', 50.5), ('KYMR', '2026-11-25', 50.0), ('RBCAA', '2026-12-14', 46.3), ('MNK', '2026-12-02', 46.2), ('FLG', '2026-12-15', 31.8), ('DAL', '2026-12-17', 30.2), ('PROK', '2026-12-11', 28.7), ('KYMR', '2026-11-25', 24.4), ('DAL', '2026-12-17', 22.9)]
- `06:37:41` clusters [('MNK', 2, 71.4), ('PROK', 2, 38.7), ('LRN', 2, 10.3), ('JBS', 2, 9.5), ('GLXY', 2, 7.2), ('ABTC', 2, 6.4), ('SIF', 2, 4.2), ('LARS', 2, 3.6), ('LOOP', 2, 3.4), ('LOGC', 2, 3.3), ('AVTR', 2, 3.0), ('FBLL', 3, 2.9)]
- `06:37:41` repeats: ['bank/insider-trading-latest: 16478 of 25717 lines were repeats of a filing already read']
- `06:37:41` options gamma: {"regime": "no_options_feed", "last_valid_regime": null, "last_valid_at": null, "interpretation": "No option contract could be read, so there is no dealer gamma reading. The options feed is off."}
- `06:37:41` options flow: {"gamma_exposure": {"total_gex": null, "call_gex": null, "put_gex": null, "spy_price": 731.48, "strike_levels": [], "max_gamma_strike": null, "regime": "NO_DATA", "description": "No option contracts could be read, so there is no gamma reading", "color": "#64748b"}, "sentiment": {"vix_sentiment": {"score": 53.6, "label": "Neutral", "vix": 17.39}, "credit_sentiment": {"score": 80, "ted_spread": 0.03, "label": "Greed"}, "curve_sentiment": {"score": 40, "spread": 0.16, "label": "Normal"}, "hy_sentiment": {"score": 55, "spread": 3.65, "label": "Watchful"}, "breadth_sentiment": {"score": 50.3, "label": "Neutral"}, "momentum_sentiment": {"score": 46.4, "rsi": 46.4, "label": "Neutral"}, "composite": {"score": 55.2, "label": "MILD_GREED", "color": "#84cc16", "components": 6}}}
- `06:37:41` ✗ not finished: insider lines listed twice
