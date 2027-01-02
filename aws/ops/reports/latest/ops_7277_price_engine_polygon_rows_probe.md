# ops 7277 - the price engine's rows through Massive (read only), 2026-12-06 23:26 UTC

**Status:** success  
**Duration:** 2.2s  
**Finished:** 2026-12-06T23:26:40+00:00  

## Data

| far | fmp_quotes | near | polygon_rows | rows |
|---|---|---|---|---|
| 9 | 65 | 56 | 95 | 10483 |

## Log
- `23:26:38` data/tradingview.json written 12-06 22:08 UTC: 10483 rows under symbols; top-level fields ['brain_constitution', 'by_category_counts', 'cadence_model', 'coverage_pct', 'debug_mof', 'elapsed_s', 'engine', 'fred_calls_this_run', 'fred_level_refresh', 'generated_at', 'marker', 'n_cached_this_run', 'n_from_watchlist', 'n_live', 'n_pending', 'n_symbols', 'n_tv_notes', 'n_unresolved', 'price_observation_refresh', 'started_at', 'status_counts', 'symbols', 'version']
- `23:26:38` how the rows are resolved: {'unresolved_tv_only': 2333, 'fmp': 1906, 'fred': 966, 'wb': 925, 'fleet': 835, 'yahoo': 801, 'te': 753, 'unresolved_economics': 698, 'imf': 393, 'oecd': 272, 'cftc': 261, 'unresolved_futures': 170, 'poly': 95, 'yoy': 21, 'bis': 19, 'fred_alias': 8, 'mofjp': 6, 'boj': 4, 'ecb': 4, 'norges': 3, 'bcb': 2, 'fleetsum': 2, 'bcrp': 2, 'eurostat': 1}
- `23:26:38` their status: {'NO_FREE_SOURCE': 3227, 'LIVE': 2933, 'STALE': 2709, 'PENDING_RESOLUTION': 1610, 'DISCONTINUED': 2, 'META': 1, 'MAPPING_REVIEW': 1}
## the rows through Polygon: 95

- `23:26:38`    by category: {'equity': 81, 'macro': 14}
- `23:26:38`    by cadence: {'daily': 81, 'monthly': 14}
- `23:26:38`    by origin: {'None': 94, 'tv_tag': 1}
- `23:26:38`    by status: {'STALE': 95}
- `23:26:38`    by unit: {'USD_per_share': 73, 'None': 22}
- `23:26:38`    by the shape of the symbol: {'1-5 letters': 95}; with an alias of its own (resolved symbol differs): 0
- `23:26:38`    the exchanges their watchlist tags name: {'AMEX': 30, 'NASDAQ': 18, 'ECONOMICS': 14, 'INDEX': 6, 'NYSE': 4, 'PEPPERSTONE': 2, 'OTC': 2, 'USI': 2, 'CBOE': 1, 'CSELK': 1, 'GETTEX': 1, 'FX': 1, 'VIE': 1, 'DFM': 1}
- `23:26:38`    fields of a row: ['adjustment', 'age_basis', 'age_reference_at', 'asof', 'cached', 'cadence', 'calculated_at', 'calls_eligible', 'category', 'change', 'change_unit', 'chg_pct', 'comparison_basis', 'comparison_eligible', 'contract_version', 'currency', 'definition', 'evidence', 'exact', 'exchange', 'exchanges', 'execution_eligible', 'expected_price_identity', 'fetched_at', 'frequency', 'identity_conflict', 'identity_scope', 'instrument_id', 'instrument_type', 'mapping', 'n_notes', 'native_price_attempted_at', 'note_ids', 'note_text_private', 'observation_date', 'observation_period_start', 'observed_at', 'origin', 'period_completed_verified', 'prev']
## FMP's quote for the same symbols

- `23:26:40` asked FMP 3 time(s) for 95 symbols: it quotes 65 of them; of those, 56 within 3% of the row's value, 9 further away, 0 rows without a comparable value
- `23:26:40` FMP's exchanges for the ones it quotes: {'AMEX': 28, 'NASDAQ': 21, 'CBOE': 7, 'NYSE': 5, 'OTC': 4}
