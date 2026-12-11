# ops 7381 - crisis engines probe (read-only)

**Status:** success  
**Duration:** 189.6s  
**Finished:** 2026-12-11T03:44:55+00:00  

## Log
## justhodl-crisis-composite

- `03:41:45` timeout=60 mem=512 modified=2026-09-20T10:35:05 runtime=python3.12 env_keys=['FRED_API_KEY', 'TELEGRAM_CHAT_ID', 'TELEGRAM_TOKEN']
- `03:41:47` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:41:47` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:41:47` dur max ms  [('11-27', 24595.1), ('11-28', 25320.1), ('11-29', 25149.8), ('11-30', 25646.3), ('12-01', 25061.1), ('12-02', 25263.9), ('12-03', 25150.3), ('12-04', 24042.5), ('12-05', 24945.2), ('12-06', 25038.8), ('12-07', 26008.5), ('12-08', 24680.4), ('12-09', 24312.5), ('12-10', 25534.2)]
- `03:41:48`   report: REPORT RequestId: 11034522-748f-4ed4-ba0c-bfd6108e891a	Duration: 24680.40 ms	Billed Duration: 25183 ms	Memory Size: 512 MB	Max Memory Used: 298 MB	Init Duration: 501.79 ms	
XRAY TraceId: 1-6b182675-1a
- `03:41:49`   data/crisis-composite.json age=11.9h size=6027262 keys=['call', 'calls_eligible', 'channels', 'ciss', 'comparisons', 'components', 'components_available', 'composite_score', 'context', 'contract', 'decision', 'defcon_color', 'defcon_level', 'defcon_name', 'dependency_graph', 'engine', 'execution_eligible', 'forecast_eligible', 'generated_at', 'master_crisis_score', 'measurements', 'methodology', 'playbook', 'portfolio_consequences', 'primary_drivers', 'quality', 'replay', 'score', 'sizing_eligible', 'source_generated_at']
- `03:41:49`      head={"composite_score": null, "score": null, "contract": "crisis-research.v1", "generated_at": "2026-12-10T15:47:06.215773+00:00"} nested={}
- `03:41:49`   data/crisis-composite-history.json age=11.9h size=539 keys=['calls_eligible', 'contract', 'execution_eligible', 'forecast_eligible', 'generated_at', 'native_history_run', 'note', 'sizing_eligible', 'snapshots']
- `03:41:49`      head={"contract": "crisis-history.v2", "generated_at": "2026-12-10T15:47:06.215773+00:00"} nested={}
- `03:41:49`   data/defcon.json age=11.9h size=6027262 keys=['call', 'calls_eligible', 'channels', 'ciss', 'comparisons', 'components', 'components_available', 'composite_score', 'context', 'contract', 'decision', 'defcon_color', 'defcon_level', 'defcon_name', 'dependency_graph', 'engine', 'execution_eligible', 'forecast_eligible', 'generated_at', 'master_crisis_score', 'measurements', 'methodology', 'playbook', 'portfolio_consequences', 'primary_drivers', 'quality', 'replay', 'score', 'sizing_eligible', 'source_generated_at']
- `03:41:49`      head={"composite_score": null, "score": null, "contract": "crisis-research.v1", "generated_at": "2026-12-10T15:47:06.215773+00:00"} nested={}
## justhodl-global-stress

- `03:41:50` timeout=240 mem=512 modified=2026-09-20T10:36:56 runtime=python3.12 env_keys=['FMP_KEY', 'FRED_API_KEY', 'FRED_KEY', 'TELEGRAM_CHAT_ID', 'TELEGRAM_TOKEN']
- `03:41:51` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:41:51` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:41:51` dur max ms  [('11-27', 23926.9), ('11-28', 24403.7), ('11-29', 22406.8), ('11-30', 29816.1), ('12-01', 26197.2), ('12-02', 27360.7), ('12-03', 25425.4), ('12-04', 24606.8), ('12-05', 32509.5), ('12-06', 22631.9), ('12-07', 25975.8), ('12-08', 25896.5), ('12-09', 24510.0), ('12-10', 24100.5)]
- `03:41:52`   report: REPORT RequestId: d66b185b-e478-4cf8-b4ec-db5b893d8908	Duration: 25896.55 ms	Billed Duration: 26534 ms	Memory Size: 512 MB	Max Memory Used: 175 MB	Init Duration: 636.52 ms	
XRAY TraceId: 1-6b185bec-26
- `03:41:53`   data/global-stress.json age=8.1h size=2805187 keys=['bond_stress', 'bonds', 'breadth', 'call', 'calls_eligible', 'ciss_systemic', 'contagion', 'context', 'contract', 'correlations', 'credit_dispersion', 'credit_spreads', 'decision', 'decision_qualification', 'dimension_scores', 'engine', 'equities', 'equity_stress', 'escalation', 'execution_eligible', 'flashing_red', 'funding', 'generated_at', 'global_stress_index', 'global_stress_index_ciss_adj', 'global_stress_level', 'gsi_by_horizon', 'headline', 'hot_signals', 'how_to_read']
- `03:41:53`      head={"contract": "global-stress-research.v1", "generated_at": "2026-12-10T19:35:24.623770+00:00", "ok": true, "headline": "Original-source cross-market measurements; no qualified Global Stress score or portfolio instruction."} nested={}
- `03:41:53`   data/global-stress-history.json age=8.1h size=589 keys=['calls_eligible', 'contract', 'execution_eligible', 'generated_at', 'native_history_run', 'note', 'sizing_eligible', 'snapshots', 'source_packet']
- `03:41:53`      head={"contract": "global-stress-history-pointer.v1", "generated_at": "2026-12-10T19:35:24.623770+00:00"} nested={}
- `03:41:53`   data/gsi-dim-history.json age=1964.1h size=78030 keys=['snapshots']
- `03:41:53`      head={} nested={}
## justhodl-systemic-stress

- `03:41:53` timeout=150 mem=256 modified=2026-09-09T03:35:53 runtime=python3.12 env_keys=['FRED_API_KEY']
- `03:41:54` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 3.0), ('12-04', 3.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 3.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 3.0)]
- `03:41:54` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 3.0), ('12-04', 3.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 3.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 3.0)]
- `03:41:54` dur max ms  [('11-27', 72820.5), ('11-28', 38509.1), ('11-29', 33304.8), ('11-30', 31611.6), ('12-01', 122410.7), ('12-02', 72712.2), ('12-03', 150000.0), ('12-04', 150000.0), ('12-05', 113735.4), ('12-06', 101811.4), ('12-07', 150000.0), ('12-08', 139120.5), ('12-09', 44464.1), ('12-10', 150000.0)]
- `03:41:55`   log: [systemic-stress] composite 76.3/100 (STRESSED) | euro CISS pct 42.3 | frag 93.4 (ACUTE FRAGMENTATION) | ciss=8 sov=11 errors=0
- `03:41:55`   report: REPORT RequestId: a16b727f-e5c2-420d-a503-2b2c971836d4	Duration: 139120.51 ms	Billed Duration: 139648 ms	Memory Size: 256 MB	Max Memory Used: 103 MB	Init Duration: 526.93 ms	
XRAY TraceId: 1-6b17f324-
- `03:41:55`   data/systemic-stress.json age=39.5h size=6489 keys=['schema_version', 'method', 'generated_at', 'elapsed_s', 'ok', 'headline', 'composite', 'systemic_stress', 'sovereign_stress', 'cross_reference', 'sources', 'errors']
- `03:41:55`      head={"generated_at": "2026-12-09T12:08:04.837915+00:00", "ok": true, "headline": "Systemic stress STRESSED. Composite 75/100 \u2014 euro-area CISS calm (38th pct); euro sovereign fragmentation acute fragmentation."} nested={}
## justhodl-eurodollar-stress

- `03:41:56` timeout=120 mem=512 modified=2026-09-20T17:13:10 runtime=python3.12 env_keys=['FRED_API_KEY']
- `03:41:57` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:41:57` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:41:57` dur max ms  [('11-27', 7773.2), ('11-28', 8125.8), ('11-29', 7678.5), ('11-30', 7671.5), ('12-01', 7526.9), ('12-02', 7735.1), ('12-03', 7682.8), ('12-04', 7414.8), ('12-05', 7356.4), ('12-06', 7699.3), ('12-07', 7779.2), ('12-08', 7796.6), ('12-09', 7756.4), ('12-10', 7442.3)]
- `03:41:58`   report: REPORT RequestId: a4be4cbf-a531-427f-9ec5-797866e6434e	Duration: 7796.65 ms	Billed Duration: 8092 ms	Memory Size: 512 MB	Max Memory Used: 162 MB	Init Duration: 294.67 ms	
XRAY TraceId: 1-6b187b26-7db5
- `03:41:58`   data/eurodollar-stress.json age=5.9h size=56243 keys=['as_of', 'call', 'calls_eligible', 'cold_signals', 'compatibility', 'composite_score', 'composite_stress_score', 'contract', 'dependency_graph', 'duration_s', 'engine', 'execution_eligible', 'failures', 'forecast_qualified', 'freshness', 'fx_context', 'generated_at', 'hot_signals', 'measurements', 'methodology', 'n_failures', 'n_signals_total', 'n_signals_used', 'portfolio_action', 'portfolio_consequences', 'quality', 'regime', 'replay', 'repo_comparison', 'severity']
- `03:41:58`      head={"composite_score": null, "regime": null, "contract": "eurodollar-native-research.v1", "generated_at": "2026-12-10T21:48:24.481218+00:00", "as_of": "2026-12-10T21:48:24.481218+00:00"} nested={}
## justhodl-dollar-radar

- `03:41:58` timeout=180 mem=256 modified=2026-09-21T22:59:40 runtime=python3.12 env_keys=['FRED_API_KEY', 'FRED_KEY', 'TELEGRAM_CHAT_ID', 'TELEGRAM_TOKEN']
- `03:41:59` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:41:59` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:41:59` dur max ms  [('11-27', 46958.1), ('11-28', 47718.7), ('11-29', 47371.3), ('11-30', 46900.5), ('12-01', 46336.5), ('12-02', 49342.4), ('12-03', 47353.9), ('12-04', 46967.9), ('12-05', 45510.3), ('12-06', 47691.5), ('12-07', 46835.3), ('12-08', 47411.6), ('12-09', 45212.4), ('12-10', 45782.1)]
- `03:42:01`   report: REPORT RequestId: a26b1857-3460-4b33-b4ff-22da365e9e36	Duration: 47411.55 ms	Billed Duration: 47778 ms	Memory Size: 256 MB	Max Memory Used: 220 MB	Init Duration: 365.89 ms	
XRAY TraceId: 1-6b185753-4f
- `03:42:01`   data/dollar-radar.json age=8.4h size=1043622 keys=['benchmark_identity', 'bilaterals', 'call', 'calls_eligible', 'canaries_dump', 'canaries_pump', 'context_series', 'contract', 'dependency_graph', 'derived', 'dollar_pressure', 'engine', 'execution_eligible', 'forecast_qualified', 'generated_at', 'independent_investment_votes', 'indices', 'methodology', 'portfolio_action', 'quality', 'regime', 'replay', 'retained_contexts', 'retained_predecessors', 'risk_transmission', 'score', 'series', 'sizing_eligible', 'source_generated_at', 'source_replay']
- `03:42:01`      head={"score": null, "regime": null, "contract": "dollar-original-research.v1", "generated_at": "2026-12-10T19:15:38.445034+00:00"} nested={}
## justhodl-credit-stress

- `03:42:01` timeout=300 mem=512 modified=2026-09-28T17:59:10 runtime=python3.12 env_keys=['FRED_API_KEY', 'FRED_KEY', 'TELEGRAM_CHAT_ID', 'TELEGRAM_TOKEN']
- `03:42:02` invocations [('11-27', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:02` errors      [('11-27', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:02` dur max ms  [('11-27', 47764.0), ('11-30', 50915.6), ('12-01', 51353.1), ('12-02', 49795.2), ('12-03', 53366.3), ('12-04', 57268.8), ('12-07', 53346.9), ('12-08', 57341.8), ('12-09', 52948.9), ('12-10', 66088.5)]
- `03:42:03`   report: REPORT RequestId: 946b1861-c09a-409e-95ff-b42992a60a23	Duration: 57341.80 ms	Billed Duration: 57699 ms	Memory Size: 512 MB	Max Memory Used: 127 MB	Init Duration: 356.31 ms	
XRAY TraceId: 1-6b1861d0-37
- `03:42:03`   data/credit-stress.json age=7.7h size=171541 keys=['as_of', 'call', 'calls_eligible', 'collection', 'comparisons', 'compatibility', 'composite_regime', 'composite_signal', 'contract', 'current_bps', 'current_pct', 'current_yields_pct', 'data_date', 'data_rights', 'dealer_context', 'dealer_positioning', 'definitions', 'derived_spreads', 'elapsed_seconds', 'europe_sovereign', 'execution_eligible', 'forecast_qualified', 'freshness', 'generated_at', 'generated_at_unix', 'history_reference', 'ig_yield_curve_pct', 'measurements', 'metrics', 'portfolio_action']
- `03:42:03`      head={"contract": "credit-native-research.v1", "generated_at": "2026-12-10T20:01:15.738585+00:00", "as_of": "2026-12-09"} nested={}
- `03:42:03`   data/credit-stress-history.json age=1997.5h size=57213 keys=['generated_at', 'n_days', 'first_date', 'last_date', 'dates', 'series']
- `03:42:03`      head={"generated_at": "2026-09-18T22:10:34.895787+00:00"} nested={}
## justhodl-stress-index

- `03:42:04` timeout=300 mem=512 modified=2026-10-02T13:23:16 runtime=python3.12 env_keys=['FRED_KEY']
- `03:42:05` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:05` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:05` dur max ms  [('11-27', 21593.0), ('11-28', 19890.1), ('11-29', 20436.8), ('11-30', 22535.9), ('12-01', 24715.6), ('12-02', 20574.4), ('12-03', 25916.0), ('12-04', 20420.9), ('12-05', 20456.0), ('12-06', 19624.0), ('12-07', 23123.3), ('12-08', 23838.5), ('12-09', 22621.6), ('12-10', 26670.3)]
- `03:42:06`   report: REPORT RequestId: eca97e07-ab62-427e-bd95-5a9ce492c570	Duration: 23838.47 ms	Billed Duration: 24449 ms	Memory Size: 512 MB	Max Memory Used: 175 MB	Init Duration: 610.50 ms	
XRAY TraceId: 1-6b181cbb-69
- `03:42:06`   data/jsi.json age=12.6h size=3495028 keys=['calls_eligible', 'context', 'contract', 'crisis_markers', 'decision', 'decision_qualification', 'dependency_note', 'execution_eligible', 'generated_at', 'historical_extremes', 'history_span', 'jsi', 'jsi_spine', 'measurements', 'methodology', 'n_overlay_live', 'ok', 'overlay_components', 'overlay_score', 'percentile_since_1990', 'quality', 'regime', 'replay', 'series_weekly', 'sizing_eligible', 'source_failures', 'spine_components', 'spine_meta', 'spine_sparks', 'spine_weight_mode']
- `03:42:06`      head={"regime": null, "contract": "stress-research.v1", "jsi": null, "generated_at": "2026-12-10T15:05:51.226440+00:00", "ok": true} nested={}
- `03:42:07`   data/jsi-history.json age=12.6h size=562 keys=['calls_eligible', 'contract', 'execution_eligible', 'generated_at', 'native_history_run', 'note', 'series', 'sizing_eligible', 'source_packet']
- `03:42:07`      head={"contract": "stress-history-pointer.v1", "generated_at": "2026-12-10T15:05:51.226440+00:00"} nested={}
## justhodl-canary-warroom

- `03:42:07` timeout=120 mem=512 modified=2026-11-27T17:10:24 runtime=python3.12 env_keys=[]
- `03:42:08` invocations [('11-27', 2.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:08` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:08` dur max ms  [('11-27', 6363.1), ('11-28', 6419.4), ('11-29', 5143.1), ('11-30', 6360.2), ('12-01', 6290.0), ('12-02', 5612.7), ('12-03', 6152.0), ('12-04', 6323.2), ('12-05', 6223.4), ('12-06', 6214.2), ('12-07', 6404.7), ('12-08', 6277.8), ('12-09', 6216.2), ('12-10', 6181.3)]
- `03:42:09`   report: REPORT RequestId: 827d3aa1-5ba2-4abb-90eb-e5cf727cd944	Duration: 6277.83 ms	Billed Duration: 6854 ms	Memory Size: 512 MB	Max Memory Used: 136 MB	Init Duration: 575.22 ms	
XRAY TraceId: 1-6b186d83-510c
- `03:42:09`   data/canary-warroom.json age=6.9h size=185451 keys=['engine', 'version', 'generated_at', 'calibrated', 'top_picks', 'barometer', 'master', 'mechanisms', 'firing', 'all_canaries', 'divergences', 'brain_playbook', 'note', 'bus_canaries']
- `03:42:09`      head={"generated_at": "2026-12-10T20:50:12.170343+00:00"} nested={}
- `03:42:09`   data/canary-record.json age=236.5h size=422382 keys=['version', 'cut_day', 'method', 'market', 'canaries', 'verdicts', 'weights', 'barometer', 'live_check', 'tested', 'defined', 'engine', 'document', 'generated_at', 'inputs', 'duration_s', 'note']
- `03:42:09`      head={"generated_at": "2026-12-01T07:13:16.645538+00:00"} nested={}
## justhodl-usd-funding

- `03:42:09` timeout=420 mem=1024 modified=2026-08-20T16:13:05 runtime=python3.12 env_keys=['FRED_API_KEY', 'S3_BUCKET']
- `03:42:11` invocations [('11-27', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:11` errors      [('11-27', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:11` dur max ms  [('11-27', 29174.5), ('11-30', 33372.4), ('12-01', 27520.7), ('12-02', 26404.4), ('12-03', 26741.5), ('12-04', 28302.6), ('12-07', 30138.3), ('12-08', 32195.6), ('12-09', 25991.8), ('12-10', 29247.7)]
- `03:42:11`   log: [usd-funding] 1.1.0 status=GREEN errors=0 sum_z=6.65
- `03:42:12`   report: REPORT RequestId: 9a08dd36-1277-40fe-b448-d8b71eb91da8	Duration: 32195.56 ms	Billed Duration: 32685 ms	Memory Size: 1024 MB	Max Memory Used: 97 MB	Init Duration: 489.16 ms	
XRAY TraceId: 1-6b1882be-0a
- `03:42:12`   data/usd-funding.json age=5.3h size=10301 keys=['version', 'engine', 'generated', 'reference_rates', 'spreads_vs_iorb', 'bank_wholesale_funding', 'commercial_paper', 'sofr_term_structure', 'bis_lbs_usd', 'not_entitled', 'stress_z', 'errors', 'status']
- `03:42:12`      head={"status": "GREEN"} nested={}
## justhodl-funding-plumbing

- `03:42:12` timeout=60 mem=256 modified=2026-09-09T01:57:38 runtime=python3.12 env_keys=['FRED_API_KEY', 'TELEGRAM_BOT_TOKEN']
- `03:42:13` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:13` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:13` dur max ms  [('11-27', 4923.4), ('11-28', 3733.9), ('11-29', 4143.3), ('11-30', 6943.9), ('12-01', 2535.4), ('12-02', 2593.6), ('12-03', 2410.8), ('12-04', 5653.2), ('12-05', 2486.7), ('12-06', 2188.5), ('12-07', 5114.4), ('12-08', 2820.3), ('12-09', 4529.4), ('12-10', 2393.4)]
- `03:42:14`   report: REPORT RequestId: 36406eff-3939-42e3-943b-f2b6ebc3a6b8	Duration: 2820.32 ms	Billed Duration: 3333 ms	Memory Size: 256 MB	Max Memory Used: 93 MB	Init Duration: 511.79 ms	
XRAY TraceId: 1-6b1802f8-26e34
- `03:42:14`   data/funding-plumbing.json age=14.4h size=2931 keys=['engine', 'version', 'generated_at', 'duration_s', 'plumbing_stress_score', 'regime', 'action', 'balance_sheet_direction', 'qt_ended_not_qe', 'signals', 'top_drivers', 'methodology', 'lesson', 'source']
- `03:42:14`      head={"regime": "FRAGILE", "generated_at": "2026-12-10T13:15:39.032665+00:00"} nested={}
## justhodl-bank-stress

- `03:42:15` timeout=120 mem=256 modified=2026-09-09T03:29:42 runtime=python3.12 env_keys=['FRED_API_KEY', 'TELEGRAM_CHAT_ID', 'TELEGRAM_TOKEN']
- `03:42:16` invocations [('11-27', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:16` errors      [('11-27', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:16` dur max ms  [('11-27', 14862.2), ('11-30', 15224.8), ('12-01', 19533.6), ('12-02', 6548.0), ('12-03', 15943.3), ('12-04', 14079.1), ('12-07', 15003.7), ('12-08', 15645.6), ('12-09', 9883.3), ('12-10', 17421.6)]
- `03:42:17`   report: REPORT RequestId: 34837852-b128-40b3-9637-d7008f0a8534	Duration: 15645.56 ms	Billed Duration: 16197 ms	Memory Size: 256 MB	Max Memory Used: 94 MB	Init Duration: 550.92 ms	
XRAY TraceId: 1-6b181b9e-148
- `03:42:17`   data/bank-stress.json age=12.7h size=1590 keys=['schema_version', 'method', 'generated_at', 'elapsed_s', 'fred_failed', 'series_resolved', 'bank_stress_score', 'regime', 'regime_read', 'emergency_draw', 'emergency_notes', 'emergency_liquidity', 'reserve_adequacy', 'components', 'methodology']
- `03:42:17`      head={"regime": "TIGHTENING", "generated_at": "2026-12-10T15:01:04.461681+00:00"} nested={}
- `03:42:17`   data/bank-stress-history.json age=12.7h size=21451 keys=['snapshots', 'updated_at']
- `03:42:17`      head={"updated_at": "2026-12-10T15:01:04.461681+00:00"} nested={}
## justhodl-ciss-stress

- `03:42:17` timeout=900 mem=1024 modified=2026-11-22T22:07:26 runtime=python3.12 env_keys=[]
- `03:42:18` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:18` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:18` dur max ms  [('11-27', 263191.2), ('11-28', 234092.5), ('11-29', 212634.7), ('11-30', 270806.6), ('12-01', 245089.0), ('12-02', 333251.1), ('12-03', 377754.9), ('12-04', 460753.7), ('12-05', 265455.9), ('12-06', 322385.0), ('12-07', 450765.0), ('12-08', 591244.1), ('12-09', 558401.8), ('12-10', 323991.3)]
- `03:42:20`   report: REPORT RequestId: 822545a3-40c2-458d-9e34-715f00d175c1	Duration: 591244.08 ms	Billed Duration: 591791 ms	Memory Size: 1024 MB	Max Memory Used: 458 MB	Init Duration: 546.51 ms	
XRAY TraceId: 1-6b17ad73
- `03:42:20`   data/ciss-stress.json age=20.5h size=4622284 keys=['call', 'calls_eligible', 'canonical_warehouse', 'catalog', 'categories', 'collection_started_at', 'contract', 'coverage', 'decision', 'discovered_series', 'ea_composite', 'ea_composite_date', 'ea_regime', 'engine', 'errors', 'field_units', 'frequency_note', 'generated_at', 'headline_reconciliation', 'n_series', 'provenance', 'quality', 'replay', 'series', 'sizing_eligible', 'version']
- `03:42:20`      head={"contract": "ciss-research.v1", "generated_at": "2026-12-10T07:13:28.540578+00:00"} nested={"errors": []}
- `03:42:20`      series: n=88 first={'acquired_at': '2026-12-10T07:11:32.568 last={'acquired_at': '2026-12-10T07:13:28.223 sample={"acquired_at": "2026-12-10T07:13:28.223607+00:00", "annual_comparison": {"baseline_period": "2025-10", "baseline_source_row": 357, "baseline_value": 0.0585, "target_date": "2025-10-31", "unit": "index_points", "value": 0.0433}, "area": "SK", "call": null, "calls_eligible": false, "category": "clifs
- `03:42:20`   data/ciss-sovereign.json age=20.4h size=820923 keys=['auxiliaries', 'calls_eligible', 'contract', 'contributions', 'countries', 'coverage', 'cross_section', 'decision', 'definitions', 'document', 'ended_at_source', 'engine', 'episodes', 'errors', 'euro_area', 'generated_at', 'history', 'measures', 'replay', 'sizing_eligible', 'sources', 'units', 'version', 'warehouse', 'world_ciss']
- `03:42:20`      head={"contract": "ciss-sovereign.v1", "generated_at": "2026-12-10T07:15:06.960640+00:00"} nested={"errors": []}
- `03:42:21`   data/ciss-sovereign-history.json age=20.4h size=2336791 keys=['aggregation', 'contract', 'document', 'engine', 'generated_at', 'series', 'version']
- `03:42:21`      head={"contract": "ciss-sovereign-history.v1", "generated_at": "2026-12-10T07:15:06.960640+00:00"} nested={}
- `03:42:21`   data/ciss-dollar-shortage.json age=20.4h size=1022144 keys=['aggregation', 'calls_eligible', 'contract', 'coverage', 'decision', 'definitions', 'desk', 'document', 'ecb', 'engine', 'episodes', 'errors', 'generated_at', 'measures', 'order', 'parts', 'series', 'sha256', 'sizing_eligible', 'sources', 'units', 'version']
- `03:42:21`      head={"contract": "ciss-dollar-shortage.v1", "generated_at": "2026-12-10T07:15:43.883038+00:00"} nested={"errors": []}
- `03:42:21`   data/ecb-hist/ciss_ea.json age=21.7h size=284861 keys=['id', 'label', 'methodology_version', 'flow_key', 'source_url', 'generated_at', 'freq', 'unit', 'source_metadata', 'quality', 'latest', 'last_observed_value', 'latest_date', 'first_date', 'n_points', 'min', 'max', 'points', 'percentile', 'z_score', 'z_window_observations', 'stale_days', 'discontinued', 'call', 'execution_eligible', 'revision_basis', 'interpretation']
- `03:42:21`      head={"generated_at": "2026-12-10T06:00:34.433772+00:00"} nested={}
- `03:42:21`      points: n=7818 first=1997-01-01 last=2026-12-08 sample=["2026-12-08", 0.02524474551467803]
## justhodl-plumbing-gauges

- `03:42:21` timeout=300 mem=512 modified=2026-12-06T20:18:28 runtime=python3.12 env_keys=['S3_BUCKET']
- `03:42:22` invocations [('12-06', 2.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:22` errors      [('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:22` dur max ms  [('12-06', 45759.3), ('12-07', 88708.5), ('12-08', 89628.3), ('12-09', 79759.9), ('12-10', 107249.2)]
- `03:42:23`   report: REPORT RequestId: 4e6b180b-08b1-4dcf-a85b-fd1841b92641	Duration: 89628.27 ms	Billed Duration: 89786 ms	Memory Size: 512 MB	Max Memory Used: 163 MB	Init Duration: 156.95 ms	
XRAY TraceId: 1-6b180b2d-2a
- `03:42:23`   data/plumbing-gauges.json age=13.8h size=2428891 keys=['contract', 'generated_at', 'math', 'n', 'groups', 'headline', 'levels', 'left_out', 'combined', 'episodes', 'gauges', 'notes', 'calls_eligible', 'execution_eligible', 'engine', 'version', 'inputs_missing', 'kept_by']
- `03:42:23`      head={"contract": "plumbing-gauges.v2", "generated_at": "2026-12-10T13:50:38Z"} nested={"headline": ["counts", "worst", "above_normal", "late", "newest"]}
## justhodl-eurodollar-plumbing

- `03:42:24` timeout=300 mem=512 modified=2026-12-07T21:30:51 runtime=python3.12 env_keys=['FMP_API_KEY', 'FRED_API_KEY', 'S3_BUCKET']
- `03:42:25` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:25` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:25` dur max ms  [('11-27', 43803.3), ('11-28', 39529.8), ('11-29', 44762.9), ('11-30', 44250.5), ('12-01', 62104.8), ('12-02', 40202.0), ('12-03', 44390.0), ('12-04', 45337.5), ('12-05', 41516.8), ('12-06', 48847.1), ('12-07', 47347.8), ('12-08', 44286.1), ('12-09', 39609.2), ('12-10', 50806.9)]
- `03:42:26`   report: REPORT RequestId: 0ddb68dc-ef2a-49c7-b422-b4085a767364	Duration: 44286.09 ms	Billed Duration: 44871 ms	Memory Size: 512 MB	Max Memory Used: 282 MB	Init Duration: 584.07 ms	
XRAY TraceId: 1-6b17f1d6-3a
- `03:42:26`   data/eurodollar-plumbing.json age=15.6h size=254842 keys=['ai', 'allocation_pct', 'call', 'calls_eligible', 'comparisons', 'composite_score', 'context_snapshots', 'contract', 'engine', 'errors', 'execution_eligible', 'forecast_eligible', 'generated_at', 'layers', 'legacy_inventory', 'legacy_retention', 'measurements', 'methodology', 'missing_capabilities', 'ofr_vintage_comparisons', 'pd_settlement_fails', 'plumbing_health', 'portfolio_action', 'portfolio_consequences', 'quality', 'red_flags', 'replay', 'score', 'settlement_fails', 'severity']
- `03:42:26`      head={"composite_score": null, "score": null, "contract": "funding-original-research.v1", "generated_at": "2026-12-10T12:02:49.081767+00:00", "verdict": "UNQUALIFIED", "stress_score": null} nested={"errors": []}
## justhodl-crisis-plumbing

- `03:42:26` timeout=240 mem=768 modified=2026-11-03T05:47:46 runtime=python3.12 env_keys=['FRED_API_KEY']
- `03:42:27` invocations [('11-27', 1.0), ('11-28', 1.0), ('11-29', 1.0), ('11-30', 1.0), ('12-01', 1.0), ('12-02', 1.0), ('12-03', 1.0), ('12-04', 1.0), ('12-05', 1.0), ('12-06', 1.0), ('12-07', 1.0), ('12-08', 1.0), ('12-09', 1.0), ('12-10', 1.0)]
- `03:42:27` errors      [('11-27', 0.0), ('11-28', 0.0), ('11-29', 0.0), ('11-30', 0.0), ('12-01', 0.0), ('12-02', 0.0), ('12-03', 0.0), ('12-04', 0.0), ('12-05', 0.0), ('12-06', 0.0), ('12-07', 0.0), ('12-08', 0.0), ('12-09', 0.0), ('12-10', 0.0)]
- `03:42:27` dur max ms  [('11-27', 27167.6), ('11-28', 22709.0), ('11-29', 26426.8), ('11-30', 26086.7), ('12-01', 27062.3), ('12-02', 22908.3), ('12-03', 27814.0), ('12-04', 24717.0), ('12-05', 26260.7), ('12-06', 25809.3), ('12-07', 28042.5), ('12-08', 23708.5), ('12-09', 26734.9), ('12-10', 22299.1)]
- `03:42:28`   report: REPORT RequestId: 2d0bf337-adad-4c66-8def-5d67148022b4	Duration: 23708.46 ms	Billed Duration: 24001 ms	Memory Size: 768 MB	Max Memory Used: 259 MB	Init Duration: 292.40 ms	
XRAY TraceId: 1-6b18254e-17
- `03:42:29`   data/crisis-plumbing.json age=12.0h size=364901 keys=['call', 'calls_eligible', 'comparisons', 'composite', 'context', 'contract', 'crisis_indices', 'decision', 'dependency_graph', 'engine', 'enrichment', 'execution_eligible', 'forecast_eligible', 'funding_credit_signals', 'generated_at', 'groups', 'measurements', 'methodology', 'mmf_composition', 'official_historical_ranks', 'plumbing_tier2', 'portfolio_consequences', 'quality', 'replay', 'sizing_eligible', 'source_clocks', 'source_generated_at', 'unavailable_claims', 'version', 'xcc_basis_proxy']
- `03:42:29`      head={"contract": "plumbing-research.v1", "generated_at": "2026-12-10T15:42:07.820468+00:00"} nested={}
## warehouse resolver (fred)

- `03:42:54` STLFSI4          n= 1719 first=1993-12-31 last=['2026-12-04', -0.4519] via=warehouse:fred-scoped/Financial_Indicators
- `03:42:56` STLFSI           n= 1368 first=1993-12-31 last=['2020-03-13', -0.07] via=fred-api (banked on demand → warehouse)
- `03:42:57` NFCI             n= 2918 first=1971-01-08 last=['2026-12-04', -0.422] via=warehouse:fred-scoped/Financial_Indicators
- `03:42:59` ANFCI            n= 2918 first=1971-01-08 last=['2026-12-04', -0.455] via=warehouse:fred-scoped/Financial_Indicators
- `03:43:00` KCFSI            n=  442 first=1990-02-01 last=['2026-11-01', -0.6238993799] via=warehouse:fred-scoped/Financial_Indicators
- `03:43:02` SWPT             n= 1251 first=2002-12-18 last=['2026-12-02', 118.0] via=warehouse:fred-scoped/Monetary_Data
- `03:43:04` TEDRATE          n= 8853 first=1986-01-02 last=['2022-01-21', 0.09] via=warehouse:fred-scoped/On_Demand
- `03:43:05` SOFR             n= 2167 first=2018-04-03 last=['2026-12-07', 3.91] via=warehouse:fred-scoped/Interest_Rates
- `03:43:06` IORB             n= 1958 first=2021-07-29 last=['2026-12-07', 3.9] via=warehouse:fred-scoped/Interest_Rates
- `03:43:08` IOER             n= 4676 first=2008-10-09 last=['2021-07-28', 0.15] via=warehouse:fred-scoped/On_Demand
- `03:43:10` DFF              n=26458 first=1954-07-01 last=['2026-12-07', 3.89] via=warehouse:fred-scoped/Interest_Rates
- `03:43:11` DCPF3M           n= 6777 first=1997-01-02 last=['2026-12-07', 4.24] via=warehouse:fred-scoped/Interest_Rates
- `03:43:13` DCPN3M           n= 5312 first=1997-01-02 last=['2026-11-24', 4.29] via=warehouse:fred-scoped/Interest_Rates
- `03:43:15` DTB3             n=18224 first=1954-01-04 last=['2026-12-08', 4.26] via=warehouse:fred-scoped/Interest_Rates
- `03:43:17` BAMLH0A0HYM2     n= 7817 first=1996-12-31 last=['2026-12-08', 3.6] via=warehouse:fred-scoped/Interest_Rates
- `03:43:18` BAMLC0A0CM       n= 7815 first=1996-12-31 last=['2026-12-07', 0.96] via=warehouse:fred-scoped/Interest_Rates
- `03:43:19` BAMLEMCBPIOAS    n= 7297 first=1998-12-31 last=['2026-12-07', 1.91] via=warehouse:fred-scoped/Interest_Rates
- `03:43:21` VIXCLS           n= 9333 first=1990-01-02 last=['2026-12-07', 23.26] via=warehouse:fred-scoped/Financial_Indicators
- `03:43:22` VXVCLS           n= 4782 first=2007-12-04 last=['2026-12-07', 23.8] via=warehouse:fred-scoped/Financial_Indicators
- `03:43:23` DTWEXBGS         n= 5264 first=2006-01-02 last=['2026-12-04', 124.5892] via=warehouse:fred-scoped/Exchange_Rates
- `03:43:25` DTWEXB           n= 6328 first=1995-01-04 last=['2019-12-31', 128.0097] via=warehouse:fred-scoped/Dollar_TradeWeighted
- `03:43:26` WRESBAL          n= 2240 first=1984-01-04 last=['2026-12-02', 2905422.0] via=warehouse:fred-scoped/Monetary_Data
- `03:43:27` RRPONTSYD        n= 3384 first=2003-02-07 last=['2026-12-09', 0.281] via=warehouse:fred-scoped/Monetary_Data
- `03:43:28` WALCL            n= 1251 first=2002-12-18 last=['2026-12-02', 6737773.0] via=warehouse:fred-scoped/Monetary_Data
- `03:43:29` WTREGEN          n= 1251 first=2002-12-18 last=['2026-12-02', 962700.0] via=warehouse:fred-scoped/Monetary_Data
- `03:43:31` DGS2             n=12626 first=1976-06-01 last=['2026-12-08', 4.83] via=warehouse:fred-scoped/Interest_Rates
- `03:43:33` DGS10            n=16218 first=1962-01-02 last=['2026-12-08', 5.01] via=warehouse:fred-scoped/Interest_Rates
- `03:43:34` T10Y2Y           n=12626 first=1976-06-01 last=['2026-12-08', 0.18] via=warehouse:fred-scoped/Interest_Rates
- `03:43:35` USD3MTD156N      FAILED HTTPError HTTP Error 500: Internal Server Error
- `03:43:37` BAMLH0A1HYBB     n= 7816 first=1996-12-31 last=['2026-12-07', 2.17] via=warehouse:fred-scoped/Interest_Rates
- `03:43:39` BAMLH0A3HYC      n= 7816 first=1996-12-31 last=['2026-12-07', 13.64] via=warehouse:fred-scoped/Interest_Rates
- `03:43:39` DEXUSEU          n= 7002 first=1999-01-04 last=['2026-12-04', 1.0841] via=warehouse:fred-scoped/Exchange_Rates
- `03:43:41` DEXJPUS          n=14017 first=1971-01-04 last=['2026-12-04', 160.55] via=warehouse:fred-scoped/Exchange_Rates
- `03:43:42` SP500            n= 2598 first=2016-08-08 last=['2026-12-07', 7222.54] via=warehouse:fred-scoped/Financial_Indicators
- `03:43:43` CPFF             n= 6776 first=1997-01-02 last=['2026-12-07', 0.35] via=warehouse:fred-scoped/Interest_Rates
- `03:43:44` WLCFLPCL         n= 1251 first=2002-12-18 last=['2026-12-02', 9125.0] via=warehouse:fred-scoped/Monetary_Data
- `03:43:46` H41RESPPALDKNWW  n= 1221 first=2002-12-18 last=['2026-05-06', 0.0] via=warehouse:fred-scoped/On_Demand
## other free sources from the runner

- `03:43:46` OFR FSI csv: 519255 bytes 6820 lines 0.3s head=Date,OFR FSI,Credit,Equity valuation,Safe assets,Funding,Volatility,United States,Other advanced economies,Emerging markets second=2000-01-03,2.14,0.54,-0.051,0.67,0.472,0.509,1.769,0.521,-0.15 last=2026-12-08,-1.558,-0.786,-0.36,-0.303,-0.148,0.038,-0.826,-0.288,-0.445
- `03:43:49` ECB CISS EA: 1464658 bytes 5212 lines 3.1s head=KEY,FREQ,REF_AREA,CURRENCY,PROVIDER_FM,INSTRUMENT_FM,PROVIDER_FM_ID,DATA_TYPE_FM,TIME_PERIOD,OBS_VALUE,OBS_STATUS,OBS_CONF,OBS_PRE_BREAK,OBS_COM,TIME_FORMAT,BRE second=CISS.D.U2.Z0Z.4F.EC.SS_CIN.IDX,D,U2,Z0Z,4F,EC,SS_CIN,IDX,2007-01-01,0.0019558719221038617,A,F,,,P1D,,V,,,,,,,,,,,,,,,,,4 last=CISS.D.U2.Z0Z.4F.EC.SS_CIN.IDX,D,U2,Z0Z,4F,EC,SS_CIN,IDX,2026-12-09,0.023051546154822595,A,F,,,P1D,,V,,,,,,,,,,,,,,,,,4,
- `03:44:50` FRED graph csv STLFSI4 FAILED TimeoutError The read operation timed out
## schedules (EventBridge rules naming the engines)

- `03:44:50` justhodl-crisis-composite: ['crisis-composite-hourly cron(47 15 * * ? *) ENABLED']
- `03:44:50` justhodl-global-stress: no rule
- `03:44:51` justhodl-systemic-stress: ['systemic-stress-daily cron(8 12 * * ? *) ENABLED']
- `03:44:51` justhodl-eurodollar-stress: ['justhodl-eurodollar-stress-2h cron(48 21 * * ? *) ENABLED']
- `03:44:51` justhodl-dollar-radar: no rule
- `03:44:52` justhodl-credit-stress: ['justhodl-credit-stress-cadence cron(10 22 ? * MON-FRI *) DISABLED']
- `03:44:52` justhodl-stress-index: ['jsi-6h cron(5 15 * * ? *) ENABLED']
- `03:44:52` justhodl-canary-warroom: ['justhodl-canary-warroom-hourly cron(50 20 * * ? *) ENABLED']
- `03:44:53` justhodl-usd-funding: ['justhodl-usd-funding-daily cron(20 22 ? * MON-FRI *) ENABLED']
- `03:44:53` justhodl-funding-plumbing: ['justhodl-funding-plumbing-daily cron(15 13 * * ? *) ENABLED']
- `03:44:53` justhodl-bank-stress: ['bank-stress-daily cron(0 15 ? * MON-FRI *) ENABLED']
- `03:44:54` justhodl-ciss-stress: ['ciss-stress-daily cron(10 7 * * ? *) ENABLED']
- `03:44:54` justhodl-plumbing-gauges: no rule
- `03:44:54` justhodl-eurodollar-plumbing: ['eurodollar-plumbing-daily cron(2 12 * * ? *) ENABLED']
- `03:44:55` justhodl-crisis-plumbing: ['justhodl-crisis-plumbing-refresh cron(42 15 * * ? *) ENABLED']
- `03:44:55` ✅ probe done
