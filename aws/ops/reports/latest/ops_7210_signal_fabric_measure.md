# ops 7210 - the signal fabric's documents against their 16 MiB bound (dry run, nothing written)

**Status:** success  
**Duration:** 6.9s  
**Finished:** 2026-12-03T15:21:09+00:00  

## Data

| 20261203_bytes | fabric_events_bytes | feature_bus_bytes | over_the_bound | signal_fabric_bytes |
|---|---|---|---|---|
| 16460363 | 743 | 16460363 | 1 | 16895913 |

## Log
## A. the last documents it published

- `15:21:03` data/signal-fabric.json: written 2026-12-01T00:10:56, 16,561,338 B
- `15:21:03` data/feature-bus.json: written 2026-12-01T00:10:55, 16,152,325 B
- `15:21:03` data/fabric-events.json: written 2026-12-01T00:10:56, 743 B
## B. what it would write today (its own code, bound lifted, writes caught)

- `15:21:08` ran 5 s; returned {"ok": true}
- `15:21:08`   engine: {"ok": true, "bus": 269, "events": 0, "tickers": 269, "conflicts": 2, "sources": {"trend-reversal": 255, "compound-aggregator": 0, "ai-rerating": 8, "magic-formula": 0, "opportunities": 0, "insider-clusters": 0, "squeeze-fuel": 0, "congress-direct": 11, "short-interest": 0, "13f-flows": 0}}
- `15:21:08` data/feature-bus.json: 16,460,363 B (98.1% of the bound), 23 top-level fields
- `15:21:09`     source_context                  8,129,804 B | 8 entries, 1,016,225 B each on average | largest inside: opportunities 3,246,162, insider-clusters 2,149,454, trend-reversal 1,157,232, ai-rerating 999,954, magic-formula 484,306
- `15:21:09`     short_interest_context          5,013,643 B | 2 entries, 2,506,821 B each on average | largest inside: packet 5,013,602, current_vote_eligible 5
- `15:21:09`     compound_context                1,735,183 B | 17 entries, 102,069 B each on average | largest inside: packet 1,709,877, occurrences 24,524, receipt 241, reason 97, basis 39
- `15:21:09`     tickers                         1,419,087 B | 269 entries, 5,275 B each on average
- `15:21:09`     weight_inputs                     116,610 B | 3 entries, 38,870 B each on average | largest inside: leaderboard 52,253, learned 39,251, cycle 25,070
- `15:21:09`     congress_context                   34,915 B | 7 entries, 4,987 B each on average | largest inside: house 17,990, senate 16,746, source 54, generated_at 34, version 7
- `15:21:09`     news_context                       19,856 B | 9 entries, 2,206 B each on average | largest inside: by_ticker 19,646, generated_at 34, source 24, engine 22, version 5
- `15:21:09`     weight_context                      2,123 B | 7 entries, 303 B each on average | largest inside: trend-reversal 314, insider-clusters 314, squeeze-fuel 312, opportunities 312, magic-formula 312
- `15:21:09`     holdings_context                      637 B | 15 entries, 42 B each on average | largest inside: reason 108, qualification_scope 105, source_generated_at 34, source_key 31, contract 31
- `15:21:09` data/archive/feature-bus/20261203.json: 16,460,363 B (98.1% of the bound), 23 top-level fields
- `15:21:09`     source_context                  8,129,804 B | 8 entries, 1,016,225 B each on average | largest inside: opportunities 3,246,162, insider-clusters 2,149,454, trend-reversal 1,157,232, ai-rerating 999,954, magic-formula 484,306
- `15:21:09`     short_interest_context          5,013,643 B | 2 entries, 2,506,821 B each on average | largest inside: packet 5,013,602, current_vote_eligible 5
- `15:21:09`     compound_context                1,735,183 B | 17 entries, 102,069 B each on average | largest inside: packet 1,709,877, occurrences 24,524, receipt 241, reason 97, basis 39
- `15:21:09`     tickers                         1,419,087 B | 269 entries, 5,275 B each on average
- `15:21:09`     weight_inputs                     116,610 B | 3 entries, 38,870 B each on average | largest inside: leaderboard 52,253, learned 39,251, cycle 25,070
- `15:21:09`     congress_context                   34,915 B | 7 entries, 4,987 B each on average | largest inside: house 17,990, senate 16,746, source 54, generated_at 34, version 7
- `15:21:09`     news_context                       19,856 B | 9 entries, 2,206 B each on average | largest inside: by_ticker 19,646, generated_at 34, source 24, engine 22, version 5
- `15:21:09`     weight_context                      2,123 B | 7 entries, 303 B each on average | largest inside: trend-reversal 314, insider-clusters 314, squeeze-fuel 312, opportunities 312, magic-formula 312
- `15:21:09`     holdings_context                      637 B | 15 entries, 42 B each on average | largest inside: reason 108, qualification_scope 105, source_generated_at 34, source_key 31, contract 31
- `15:21:09` data/fabric-events.json: 743 B (0.0% of the bound), 17 top-level fields
- `15:21:09`     comparison_note                       103 B
- `15:21:09`     population_note                        99 B
- `15:21:09`     compound_research_boundary             39 B
- `15:21:09`     generated_at                           34 B
- `15:21:09`     prior_contract                         31 B
- `15:21:09`     measurement_contract                   31 B
- `15:21:09`     source_replay_performed                 5 B
- `15:21:09`     source_freshness_qualified              5 B
- `15:21:09`     sizing_eligible                         5 B
- `15:21:09` data/signal-fabric.json: 16,895,913 B (100.7% of the bound), 31 top-level fields
- `15:21:09`     source_context                  8,129,804 B | 8 entries, 1,016,225 B each on average | largest inside: opportunities 3,246,162, insider-clusters 2,149,454, trend-reversal 1,157,232, ai-rerating 999,954, magic-formula 484,306
- `15:21:09`     short_interest_context          5,013,643 B | 2 entries, 2,506,821 B each on average | largest inside: packet 5,013,602, current_vote_eligible 5
- `15:21:09`     compound_context                1,735,183 B | 17 entries, 102,069 B each on average | largest inside: packet 1,709,877, occurrences 24,524, receipt 241, reason 97, basis 39
- `15:21:09`     tickers                         1,284,868 B | 269 entries, 4,776 B each on average
- `15:21:09`     by_ticker                         569,043 B | 269 entries, 2,115 B each on average
- `15:21:09`     weight_inputs                     116,610 B | 3 entries, 38,870 B each on average | largest inside: leaderboard 52,253, learned 39,251, cycle 25,070
- `15:21:09`     congress_context                   34,915 B | 7 entries, 4,987 B each on average | largest inside: house 17,990, senate 16,746, source 54, generated_at 34, version 7
- `15:21:09`     news_context                       19,856 B | 9 entries, 2,206 B each on average | largest inside: by_ticker 19,646, generated_at 34, source 24, engine 22, version 5
- `15:21:09`     weight_context                      2,123 B | 7 entries, 303 B each on average | largest inside: trend-reversal 314, insider-clusters 314, squeeze-fuel 312, opportunities 312, magic-formula 312
- `15:21:09` over the bound: ['data/signal-fabric.json']
## C. the sources it read

- `15:21:09`     data/feature-bus.json                                        16,152,325 B
- `15:21:09`     data/squeeze-fuel.json                                        6,465,281 B
- `15:21:09`     data/short-interest.json                                      5,013,602 B
- `15:21:09`     data/opportunities.json                                       3,519,014 B
- `15:21:09`     data/compound-signals.json                                    1,883,384 B
- `15:21:09`     data/insider-clusters.json                                    1,244,648 B
- `15:21:09`     data/magic-formula.json                                         653,999 B
- `15:21:09`     data/trend-reversal.json                                        605,030 B
- `15:21:09`     data/ai-rerating-radar.json                                     552,510 B
- `15:21:09`     data/13f-flows-by-ticker.json                                    57,126 B
- `15:21:09`     data/engine-leaderboard.json                                     55,753 B
- `15:21:09`     data/learned-weights.json                                        44,214 B
- `15:21:09`     data/congress-direct.json                                        34,915 B
- `15:21:09`     data/us-cycle.json                                               27,256 B
- `15:21:09`     data/tiingo-news.json                                            21,432 B
- `15:21:09` 15 sources, 36,330,489 B in all
## D. where a ticker row's bytes go

- `15:21:09` signal-fabric: 269 ticker rows; the largest is 9,740 B; its fields: all_occurrences 4,385, engines 4,385, family_projection 279, peer_calculation 269, direction_semantics 48, peer_group 20, calls_eligible 5, current_vote_eligible 5
- `15:21:09` by_ticker repeats each row's engines: 569,043 B (the rows' own engines: 567,081 B)
- `15:21:09` feature-bus: 269 tickers; the largest row is 10,272 B; its fields: research_evidence 9,740, reversal 21, peer_group 20, calls_eligible 5, conflict 5, current_vote_eligible 5, forecast_qualified 5, learning_weight_eligible 5
- `15:21:09` research_evidence inside the bus rows: 1,284,598 B in all
- `15:21:09` large fields carried in BOTH documents: compound_context 1,735,183, short_interest_context 5,013,643, source_context 8,129,804, tickers 1,284,868, weight_inputs 116,610
- `15:21:09` ✅ measured
