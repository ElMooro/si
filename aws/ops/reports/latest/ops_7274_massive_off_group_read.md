# 7274 - the engines running with Massive off (read only), 2026-12-07 22:31 UTC

**Status:** success  
**Duration:** 12.5s  
**Finished:** 2026-12-07T22:31:26+00:00  

## Data

| changed_shape | off | ran_off | refused_kinds | waiting |
|---|---|---|---|---|
| 1 | 8 | 6 | 2 | 1 |

## Log
- `22:31:14` the switch: massive=first, 8 engine(s) off, set 12-07 00:20 UTC by ops_7272_massive_off_first_group (22.2 h ago)
## breadth-thrust

- `22:31:15`    1 run(s) since the switch, 0 failure line(s); seconds [2.1]; first 12-07 21:47 UTC, last 12-07 21:47 UTC
- `22:31:15`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): nothing
- `22:31:15`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `22:31:15`    same shape     data/breadth-thrust.json: before 12-06 21:47 (9645 bytes, 352 values, 4 empty) | after 12-07 21:47 (9680 bytes, 353 values, 4 empty)
- `22:31:15`         its tables now: ['mcclellan.series 60', 'trigger_history 5', 'sources 5', 'historical_episodes 5'] | before: ['mcclellan.series 60', 'trigger_history 5', 'sources 5', 'historical_episodes 5']
- `22:31:15`         its own top-level figures, before -> after: {"engine": ["breadth-thrust", "breadth-thrust"], "price_source_note": ["forward returns use SPY where available, FRED SP500 index as vendor-independent fallback; triggers predating the price window are excluded, not zero-filled", "forward returns use SPY where available, FRED SP500 index as vendor-independent fallback; triggers predating the price window are excluded, not zero-filled"], "version": ["1.1", "1.1"], "breadth_basis": ["The state follows an OPEN-TO-CLOSE ratio: an issue counts as rising when it closes above its own open that session (volume of 100,000 shares or more; every US-listed stock and fund in the session file). Zweig's measure is day-over-day: NYSE issues closing above the PRIOR close. The thresholds 0.40 and 0.615 are his. From v1.1 the day-over-day reading, the counts, the share of volume in rising issues and a McClellan oscillator are kept beside it as information;
## corporate-actions

- `22:31:17`    1 run(s) since the switch, 0 failure line(s); seconds [835.8]; first 12-07 06:44 UTC, last 12-07 06:44 UTC
- `22:31:17`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): nothing
- `22:31:17`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `22:31:18`    same shape     data/corporate-actions-index.json: before 12-06 06:44 (1124461 bytes, 45092 values, 3632 empty) | after 12-07 06:44 (1125510 bytes, 45108 values, 3584 empty)
- `22:31:18`         its tables now: ['tickers{} 5638'] | before: ['tickers{} 5636']
- `22:31:18`         its own top-level figures, before -> after: {"schema_version": ["1.0", "1.0"], "universe": [11799, 11789], "covered": [5636, 5638]}
## crypto-ma200

- `22:31:19`    1 run(s) since the switch, 0 failure line(s); seconds [0.7]; first 12-07 00:45 UTC, last 12-07 00:45 UTC
- `22:31:19`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): ['/v2/aggs/grouped/locale/global/market/crypto/<day>']
- `22:31:19`    the engine's own lines naming an HTTP status: {'403': 3, '404': 0, '429': 0}
- `22:31:19`    same shape     data/crypto-ma200.json: before 12-06 00:45 (2442 bytes, 96 values, 0 empty) | after 12-07 00:45 (2442 bytes, 96 values, 0 empty)
- `22:31:19`         its tables now: ['retest_failed 5', 'retesting_now 1', 'fresh_breakouts_above 1', 'fresh_breakdowns_below 1'] | before: ['retest_failed 5', 'retesting_now 1', 'fresh_breakouts_above 1', 'fresh_breakdowns_below 1']
- `22:31:19`         its own top-level figures, before -> after: {"engine": ["crypto-ma200", "crypto-ma200"], "version": ["1.0.0", "1.0.0"], "buffer_sessions": [235, 235], "universe": [49, 49], "fetched_this_run": [4, 4], "thesis": ["Crypto 200-DMA reclaim & retest. The retest-held book is the polarity flip (resistance\u2192support) confirmed; raw crosses are noise, doubly so in crypto. Quality rises with a turning-up MA slope and 50>200 alignment.", "Crypto 200-DMA reclaim & retest. The retest-held book is the polarity flip (resistance\u2192support) confirmed; raw crosses are noise, doubly so in crypto. Quality rises with a turning-up MA slope and 50>200 alignment."], "signals_logged": [0, 0]}
## deal-scanner

- `22:31:20`    1 run(s) since the switch, 0 failure line(s); seconds [12.9]; first 12-07 22:05 UTC, last 12-07 22:05 UTC
- `22:31:20`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): ['/v2/aggs/ticker/<name>/range/1/day/<day>/<day>']
- `22:31:20`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `22:31:21`    same shape     data/deal-scanner.json: before 12-06 22:05 (50403 bytes, 1518 values, 301 empty) | after 12-07 22:05 (112505 bytes, 3262 values, 586 empty)
- `22:31:21`         its tables now: ['sources 16', 'summary.top_deals 13', 'deals 13', 'by_sector{} 12'] | before: ['sources 16', 'summary.top_deals 6', 'deals 6', 'by_sector{} 12']
- `22:31:21`         its own top-level figures, before -> after: {"engine": ["deal-scanner", "deal-scanner"], "version": ["3.2.1", "3.2.1"], "window": ["rolling PR + news tape (~last 24-72h), rescanned every 3h", "rolling PR + news tape (~last 24-72h), rescanned every 3h"], "disclaimer": ["Announcement-driven forward-revenue signal. Real data, research only \u2014 not advice.", "Announcement-driven forward-revenue signal. Real data, research only \u2014 not advice."]}
## factor-risk

- `22:31:22`    1 run(s) since the switch, 0 failure line(s); seconds [2.9]; first 12-07 02:30 UTC, last 12-07 02:30 UTC
- `22:31:22`    the stand-in: NO off line (0 stand-in lines) - the run may have started before the switch was read; refused (the warehouse does not hold it): nothing
- `22:31:22`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `22:31:22`    same shape     data/factor-risk.json: before 12-06 02:30 (409900 bytes, 12958 values, 440 empty) | after 12-07 02:30 (411276 bytes, 12994 values, 440 empty)
- `22:31:22`         its tables now: ['proposed_book_model.loadings{} 944', 'risk_contributors 222', 'top_risk_contributors 15', 'scenarios 7'] | before: ['proposed_book_model.loadings{} 940', 'risk_contributors 224', 'top_risk_contributors 15', 'scenarios 7']
## liquidity-profile

- `22:31:23`    has not run since the switch
## ma200-reclaim

- `22:31:24`    1 run(s) since the switch, 0 failure line(s); seconds [1.6]; first 12-07 21:30 UTC, last 12-07 21:30 UTC
- `22:31:24`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): nothing
- `22:31:24`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `22:31:24`    CHANGED SHAPE  data/ma200-reclaim.json: before 12-04 21:30 (41294 bytes, 1945 values, 0 empty) | after 12-07 21:30 (39550 bytes, 1860 values, 0 empty)
- `22:31:24`         retesting_now: 39 rows -> 22
- `22:31:24`         its tables now: ['fresh_breakouts_above 57', 'retest_failed 50', 'fresh_breakdowns_below 46', 'retest_held 40'] | before: ['fresh_breakouts_above 70', 'retest_failed 50', 'fresh_breakdowns_below 28', 'retest_held 35']
- `22:31:24`         its own top-level figures, before -> after: {"engine": ["ma200-reclaim", "ma200-reclaim"], "version": ["1.0.0", "1.0.0"], "buffer_sessions": [235, 235], "universe": [1200, 1200], "fetched_this_run": [10, 10], "thesis": ["The retest is the edge, not the cross. A reclaim that pulls back to the 200-DMA and holds confirms the polarity flip (resistance\u2192support); a close back below is a bull trap. Quality rises with a turning-up MA slope and 50>200 alignment.", "The retest is the edge, not the cross. A reclaim that pulls back to the 200-DMA and holds confirms the polarity flip (resistance\u2192support); a close back below is a bull trap. Quality rises with a turning-up MA slope and 50>200 alignment."], "signals_logged": [25, 25]}
## supply-chain-graph

- `22:31:25`    1 run(s) since the switch, 0 failure line(s); seconds [8.4]; first 12-07 22:06 UTC, last 12-07 22:06 UTC
- `22:31:25`    the stand-in: Massive is OFF; refused (the warehouse does not hold it): nothing
- `22:31:25`    the engine's own lines naming an HTTP status: {'403': 0, '404': 0, '429': 0}
- `22:31:26`    same shape     data/supply-chain-graph.json: before 12-06 22:06 (72633 bytes, 3431 values, 12 empty) | after 12-07 22:06 (73629 bytes, 3475 values, 12 empty)
- `22:31:26`         its tables now: ['edges 303', 'nodes 183', 'themes 19', 'booming_hubs 7'] | before: ['edges 303', 'nodes 183', 'themes 19', 'booming_hubs 8']
- `22:31:26`         its own top-level figures, before -> after: {"engine": ["justhodl-supply-chain-graph", "justhodl-supply-chain-graph"], "version": ["2.2.0", "2.2.0"], "ok": [true, true], "thesis": ["Named supplier\u2194customer graph across semis/tech/datacenter/aero-defense/industrial/auto/energy/biopharma. When a hub booms, its suppliers that haven't moved are the lead-lag candidates (supply-chain return predictability).", "Named supplier\u2194customer graph across semis/tech/datacenter/aero-defense/industrial/auto/energy/biopharma. When a hub booms, its suppliers that haven't moved are the lead-lag candidates (supply-chain return predictability)."], "n_nodes": [183, 183], "n_edges": [303, 303], "n_themes": [19, 19], "data_source": ["Curated supplier\u2194customer edge map + Polygon grouped-daily perf + boom-radar flags", "Curated supplier\u2194customer edge map + Polygon grouped-daily perf + boom-radar flags"]}
- `22:31:26`    data/polygon-related-graph.json: not written since the switch (newest 12-02 22:06)
## together

- `22:31:26` ran with Massive off: ['breadth-thrust', 'corporate-actions', 'crypto-ma200', 'deal-scanner', 'ma200-reclaim', 'supply-chain-graph']; not run yet: ['liquidity-profile']
- `22:31:26`    refused (the warehouse does not hold it): /v2/aggs/grouped/locale/global/market/crypto/<day>  <- crypto-ma200
- `22:31:26`    refused (the warehouse does not hold it): /v2/aggs/ticker/<name>/range/1/day/<day>/<day>  <- deal-scanner
- `22:31:26` ⚠ read each: ['data/ma200-reclaim.json']
