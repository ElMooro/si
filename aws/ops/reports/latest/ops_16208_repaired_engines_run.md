- `23:20:42` ✅ signal-halflife: commit b940448f, 80 s, new document: {"version": "2.0.0", "not_judged": null, "scan": {"items_read": 363065, "pages": 510, "segments": 4, "complete": true, "not_judged": 492, "groups": 1314}}
- `23:20:42` ✅ earnings-quality: commit e19906ca, 50 s, new document: {"version": "1.1.1", "coverage": null, "counts": null, "n_measured": null, "summary": null, "quality": {"status": "partial", "original_provider_bytes_replayed": false, "original_sec_filings_replayed": false, "point_in_time_availability_verified": false, "accounting_audit": false}}
**Status:** success  
**Duration:** 210.8s  
**Finished:** 2026-12-23T23:22:52+00:00  

## Data

| engines | failed |
|---|---|
| 21 | [] |

## Log
- `23:20:42` ✅ inventory-drawdown: commit e19906ca, 9 s, new document: {"version": "1.1.1", "coverage": null, "counts": {"sectors_drawing": null, "names_scanned": 130, "names_with_inventory": 130, "boom_setups": 0, "building_inventory": null, "names_not_attempted": 5, "stock_records": 130}, "n_measured": null, "summary": null, "quality": {"status": "partial", "provider_originals_replayed": false, "point_in_time_availability_verified": false, "universe_complete": false}}
- `23:21:57` ✅ buyback-engine: commit e19906ca, 154 s, new document: {"version": "1.3.1", "coverage": null, "counts": {"RESEARCH_ONLY": 172, "\ud83d\ude80 FRESH_LARGE_AUTH": 0, "\ud83d\udcaa NET_SHRINKER": 0, "\ud83d\udcb0 HIGH_SHAREHOLDER_YIELD": 0, "\ud83c\udfaf CHEAP_REPURCHASER": 0, "\u26a0\ufe0f DILUTION_OFFSET": 0, "ACTIVE": 0, "NEUTRAL": 0}, "summary": null, "quality": {"status": "partial", "provider_originals_replayed": false, "point_in_time_availability_verified": false}}
- `23:21:57` ✅ capex-pulse: commit e19906ca, 24 s, new document: {"version": "1.2.1", "coverage": null, "counts": null, "summary": null, "quality": {"status": "partial", "annual_comparability_verified": false, "provider_originals_replayed": false, "point_in_time_availability_verified": false, "reason": "Explicit reported currency and calendar windows only; original SEC replay and forecast qualification remain open."}}
- `23:21:57` ✅ revenue-acceleration: commit e19906ca, 2 s, new document: {"version": "1.2.2", "coverage": null, "counts": null, "summary": {"top_25_overall": [], "tier_s": [], "microcap_picks": []}, "quality": null, "n_measured": null}
- `23:21:57` ✅ activist-13d: commit e19906ca, 2 s, new document: {"version": "2.0.1", "stats": {"n_total_setups": 1, "n_stakes_cut": 3, "n_not_scored": 4, "n_fresh_tier_a": 1, "n_multi_activist": 0, "activists_tracked": 17}, "not_scored": 4}
- `23:21:57` ✅ bottleneck-boom: commit e19906ca, 56 s, new document: {"version": "2.17.1", "top": []}
- `23:21:57` ✅ event-study: commit e19906ca, 1 s, new document: {"version": "1.0.1", "from": "2016-12-23", "events": {"fed_first_cut": 6, "fed_first_hike": 7, "yield_curve_inverts": 5, "yield_curve_steepens": 3, "vix_spike": 32, "vix_normalize": 39, "credit_blowout": 0, "credit_recover": 0}}
- `23:21:57` ✅ live-pulse: commit e19906ca, 2 s, new document: {"version": "1.0.1", "parts": [{"name": "spy", "score": 28.769762048984987, "weight": 0.35, "detail": {"ret_pct": 0.788, "price": 734.44, "prev_close": 728.7, "day_low": 726.95, "day_high": 734.8}}, {"name": "vix", "score": 33.31999999999999, "weight": 0.3, "detail": {"vix": 15.68, "delta": -1.67, "level_score": 40, "delta_score": -6.7, "source": "live quote"}}, {"name": "dxy", "score": 45.53901804890909, "weight": 0.15, "detail": {"dxy": 106.352, "ret_pct": 0.185, "source": "live quote"}}, {"name": "move", "score": 30, "weight": 0.2, "detail": {"move": 85.0891, "source": "data/bond-warroom.json", "as_of": "2026-12-23"}}]}
- `23:21:57` ✅ commodity-curves: commit e19906ca, 1 s, new document: {"version": "1.0.1", "gold_ytd": []}
- `23:21:57` ✅ global-tide: commit e19906ca, 5 s, new document: {"version": "1.2.1", "vix": []}
- `23:22:04` ✅ etf-census: commit e19906ca, 139 s, new document: {"version": "1.2.1", "splits": []}
- `23:22:04` ✅ crypto-etf-arb: commit 3879c14e, 5 s, new document: {"version": "1.1.0", "state": "QUIET", "strength": 0, "withheld": 6}
- `23:22:04` ✅ forward-orders: commit 3879c14e, 79 s, new document: {"n_with_rpo": 71, "n_scored": 43, "n_not_scored": 28, "contracts_left_out": {"n_companies": 43, "reasons": ["HTTP Error 429: Too Many Requests"]}}
- `23:22:04` ✅ merger-arb: commit 3879c14e, 59 s, new document: {"version": "1.1.0", "deals": []}
- `23:22:04` ✅ theme-tier-classifier: commit 3879c14e, 2 s, new document: {"excluded": {"ANSS": "the ticker now belongs to a fund: Leverage Shares 1x Short Anthropic Daily ETF", "BITO": "the ticker now belongs to a fund: ProShares Bitcoin ETF", "USO": "the ticker now belongs to a fund: United States Oil Fund, LP"}}
- `23:22:04` ✅ ka-metrics: commit e19906ca, 80 s, new document: {"names": [["WSHOSHO", "Fed Securities Held Outright (Total)"], ["WDTGAL", "Treasury General Account at the Fed"], ["TOTCI", "Commercial & Industrial Loans All Banks (Weekly)"]]}
- `23:22:04` ✅ margin-lending: commit e19906ca, 5 s, new document: {"credit": {"total_outstanding_b": 5224.4, "yoy_pct": 2.85, "revolving_outstanding_b": 1361.3, "revolving_yoy_pct": 3.36, "momentum": "NORMAL", "interpretation": "Total $5224B (YoY +2.9%). Revolving $1361B (YoY +3.4%). Momentum: NORMAL."}}
- `23:22:04` ✅ magic-formula: commit 3879c14e, 26 s, new document: {"version": "1.1.1", "converted": 84, "left_out": 5, "top": [["GRVY", 130.7, "KRW"], ["UROY", 81.3, "CAD"], ["YALA", 74.3, "USD"], ["RRR", 21.6, "USD"], ["PGY", 24.8, "USD"], ["PXED", 23.3, "USD"], ["INMD", 55.2, "USD"], ["HMY", 29.2, "ZAR"], ["SBSW", 29.3, "ZAR"], ["DECK", 14.8, "USD"]]}
- `23:22:52` ✅ starmine: commit 3879c14e, 100 s, new document: {"version": "1.1.2", "rows": []}
