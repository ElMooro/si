# 7189 - three lanes that still need Massive: how large is each (read-only), 2026-12-03T02:31+00:00

**Status:** success  
**Duration:** 1.1s  
**Finished:** 2026-12-03T02:31:24+00:00  

## Log
## 1. the price engine, data/tradingview.json

- `02:31:23` generated 2026-12-02T12:06:02.379762+00:00; rows with a source: 11097; by source: {'unresolved_tv_only': 2332, 'fmp': 2198, 'yahoo': 1050, 'fred': 958, 'wb': 925, 'fleet': 835, 'te': 753, 'unresolved_economics': 698, 'imf': 393, 'oecd': 272, 'cftc': 261, 'unresolved_futures': 170, 'polygon': 168, 'fred_yoy': 21, 'bis': 19, 'fred_alias': 16, 'mof-japan': 6, 'bank-of-japan': 5, 'ecb': 4, 'norges-bank': 3, 'bcb-brazil': 2, 'cryptoquant': 2, 'fleetsum': 2, 'bcrp-peru': 2, 'eurostat': 1, 'treasury.gov': 1}
- `02:31:23` by status: {'LIVE': 2937, 'None': 614, 'META': 1, 'MAPPING_REVIEW': 1, 'PENDING_RESOLUTION': 1610, 'DISCONTINUED': 2, 'STALE': 2706, 'NO_FREE_SOURCE': 3226}
- `02:31:23` resolved through Polygon (168): ['polygon:ADRX', 'polygon:AEMB', 'polygon:AGOV', 'polygon:ALFI', 'polygon:AMRK', 'polygon:ASET', 'polygon:ASI', 'polygon:AVRN', 'polygon:BJK', 'polygon:BKSB', 'polygon:BNP', 'polygon:BSBE', 'polygon:BSCE', 'polygon:BSDE', 'polygon:BTOP', 'polygon:BUND', 'polygon:CACG', 'polygon:CACS', 'polygon:CANO', 'polygon:CEIX', 'polygon:CHII', 'polygon:CIL', 'polygon:CLTL', 'polygon:CN', 'polygon:CNIC', 'polygon:CNLG', 'polygon:COOP', 'polygon:CPC', 'polygon:CPCI', 'polygon:CPH', 'polygon:CRU', 'polygon:DFM', 'polygon:EFS', 'polygon:EGPT', 'polygon:EMFM', 'polygon:ESHY', 'polygon:ESIC', 'polygon:ETHM', 'polygon:EURX', 'polygon:EWGS', 'polygon:FCSE', 'polygon:FILL', 'polygon:FRLG', 'polygon:GAC', 'polygon:GENY', 'polygon:GLCN', 'polygon:GNAT', 'polygon:GREI', 'polygon:GRNO', 'polygon:GXTG', 'polygon:HDAW', 'polygon:HEAT', 'polygon:IBC', 'polygon:IMV', 'polygon:INFI', 'polygon:IPG', 'polygon:ISDX', 'polygon:ISZE', 'polygon:IUTBF', 'polygon:KW']
## 2. the prospective evaluator, data/prospective-outcomes.json

- `02:31:23` top fields: ['archive_checks', 'batch', 'compiler', 'coverage', 'evidence_errors', 'forecasts_checked', 'generated_at', 'identity_policy', 'net_return_pct', 'portfolio_pnl', 'promotion_eligible', 'research_network', 'results', 'schema_version', 'scope', 'selection_handler_sha256']; size 23881 bytes; generated 2026-12-02T06:45:16.362620+00:00
- `02:31:23` references to retained originals: polygon 0, warehouse 0; distinct polygon originals 0
- `02:31:23` coverage: {"continued_from": "data/research-forecasts/records/e9d0171628ff41af96f5bfc3151f8b2c9178f95785e0fe8da0f5d353df37fa2a.json", "max_forecasts_per_run": 100, "provider_requests": 30, "reached_end": false, "request_budget": 30, "scan_complete_in_this_run": false}
## 3. the buy desk, data/katlin.json

- `02:31:23` versions kept: 13; newest written ['12-02 23:51', '12-02 04:13', '12-01 23:51', '12-01 04:13']
- `02:31:23` top fields: ['as_of', 'barbell_base_rate', 'base_rates', 'basket', 'bottom_context_health', 'changes', 'definitions', 'degraded', 'elapsed_s', 'engine', 'expires_at', 'feeds_asof', 'gates', 'generated_at', 'history', 'log', 'market', 'panels', 'params', 'permission_refreshed_at', 'picks', 'research_age_h', 'research_generated_at', 'research_max_age_h', 'research_status', 'schema', 'session', 'shipping_research_context', 'tiers', 'top_picks', 'universe', 'validation', 'version', 'war_room', 'watch', 'weights']
- `02:31:23` rows 0; a row's fields: -
- `02:31:23` names carrying a 4-hour read today: 0; by tier {}; by asset class {}; by state {}
- `02:31:23` every row by tier: {}
- `02:31:24` against the document of 12-02 04:13: 0 of today's 0 were on its 4-hour list, 0 were in its three tiers (that list held 0, the tiers 0)
- `02:31:24` against the document of 12-01 23:51: 0 of today's 0 were on its 4-hour list, 0 were in its three tiers (that list held 0, the tiers 0)
- `02:31:24` against the document of 12-01 04:13: 0 of today's 0 were on its 4-hour list, 0 were in its three tiers (that list held 0, the tiers 0)
- `02:31:24` degraded: ["crypto lane: 88/93 Polygon errors"]
- `02:31:24` the buy desk banks daily bars for 93 coins; the warehouse's exchange-bars folder keeps 267 documents (263 coins by name); the buy desk's coins it keeps: 69; not kept: ['AAVE', 'ADA', 'AERO', 'AKT', 'ALGO', 'APE', 'APT', 'AR', 'ARB', 'ASTR', 'ATOM', 'AVAX', 'AXS', 'BCH', 'CFX', 'EOS', 'IOTA', 'MATIC', 'MKR', 'RENDER', 'RNDR', 'THETA', 'VIRTUAL', 'WLD']
- `02:31:24` a few of the folder's names: ['AUDJPY', 'BLURUSD', 'BLZUSD', 'BNBUSD', 'BNTUSD', 'BOBAUSD', 'BONKUSD', 'BTCUSD']
- `02:31:24` ✅ read
