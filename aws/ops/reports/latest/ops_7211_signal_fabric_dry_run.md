# ops 7211 - signal fabric 2.3 against 2.2 on today's sources (dry run, nothing written)

**Status:** success  
**Duration:** 7.4s  
**Finished:** 2026-12-03T15:32:15+00:00  

## Data

| bus_bytes_22 | bus_bytes_23 | fabric_bytes_22 | fabric_bytes_23 | problems | references | references_with_version | tickers | writes_23 |
|---|---|---|---|---|---|---|---|---|
| 16467482 | 3796843 | 16903032 | 4232393 | 0 | 10 | 9 | 269 | 4 |

## Log
- `15:32:08` 2.2 from commit aca6ff8f (388 lines); 2.3 from the repository (456 lines, VERSION 2.3)
## A. the two runs

- `15:32:15` 2.2 (bound lifted): ran 5 s; 4 writes
- `15:32:15` 2.3 (real bound):   ran 2 s; 4 writes
- `15:32:15`   2.3 says: {"ok": true, "version": "2.3", "bus": 269, "events": 0, "tickers": 269, "conflicts": 2, "sources": {"trend-reversal": 255, "compound-aggregator": 0, "ai-rerating": 8, "magic-formula": 0, "opportunities": 0, "insider-clusters": 0, "squeeze-fuel": 0, "congress-direct": 11, "short-interest": 0, "13f-flows": 0}, "bytes": {"data/feature-bus.json": 3796843, "data/archive/feature-bus/20261203.json": 3796843, "data/fabric-events.json": 775, "data/signal-fabric.json": 4232393}, "share_of_bound": 0.252}
## B. sizes against the 16 MiB bound

- `15:32:15` data/archive/feature-bus/20261203.json   2.2   16,467,482 B ( 98.2%)   2.3    3,796,843 B ( 22.6%)
- `15:32:15` data/fabric-events.json                  2.2          743 B (  0.0%)   2.3          775 B (  0.0%)
- `15:32:15` data/feature-bus.json                    2.2   16,467,482 B ( 98.2%)   2.3    3,796,843 B ( 22.6%)
- `15:32:15` data/signal-fabric.json                  2.2   16,903,032 B (100.7%)   2.3    4,232,393 B ( 25.2%)
- `15:32:15` signal-fabric 2.3, largest fields: source_context 2,174,931, tickers 1,284,873, by_ticker 569,043, weight_inputs 116,610, congress_context 36,963, compound_context 26,299
- `15:32:15` feature-bus 2.3, largest fields: source_context 2,174,931, tickers 1,419,092, weight_inputs 116,610, congress_context 36,963, compound_context 26,299, news_context 19,856
## C. what a reader uses is identical between the two versions

- `15:32:15` signal-fabric tickers (rows, engines, occurrences)   identical
- `15:32:15` signal-fabric by_ticker                              identical
- `15:32:15` signal-fabric conflicts                              identical
- `15:32:15` signal-fabric source_stats                           identical
- `15:32:15` signal-fabric n_tickers / n_conflicts                identical
- `15:32:15` signal-fabric weights + their inputs                 identical
- `15:32:15` signal-fabric news / congress / holdings context     identical
- `15:32:15` feature-bus tickers (per-ticker rows)                identical
- `15:32:15` feature-bus integration note                         identical
- `15:32:15` fabric-events                                        identical
- `15:32:15` every source's occurrences, status, counts           identical (8 sources, 1,633 row occurrences)
- `15:32:15` compound context beyond its packet                   identical (4 occurrences)
- `15:32:15` boundary flags                                       identical
- `15:32:15` top-level fields 2.2 had that 2.3 lacks: none; new in 2.3: ['source_packets']
## D. what the references carry

- `15:32:15` 10 references: 10 received, 9 carry the stored version, 10 carry a SHA-256 of the bytes read
- `15:32:15`     ai-rerating            data/ai-rerating-radar.json             552,510 B  received  matches the bytes read
- `15:32:15`     compound               data/compound-signals.json            1,883,384 B  received  matches the bytes read
- `15:32:15`     congress-direct/house  data/congress-direct.json                36,963 B  received  matches the bytes read
- `15:32:15`     congress-direct/senate data/congress-direct.json                36,963 B  received  matches the bytes read
- `15:32:15`     insider-clusters       data/insider-clusters.json            1,244,648 B  received  matches the bytes read
- `15:32:15`     magic-formula          data/magic-formula.json                 653,999 B  received  matches the bytes read
- `15:32:15`     opportunities          data/opportunities.json               3,519,014 B  received  matches the bytes read
- `15:32:15`     short-interest         data/short-interest.json              5,013,602 B  received  matches the bytes read
- `15:32:15`     squeeze-fuel           data/squeeze-fuel.json                6,465,281 B  received  matches the bytes read
- `15:32:15`     trend-reversal         data/trend-reversal.json                605,030 B  received  matches the bytes read
- `15:32:15` whole copies of a source left in 2.3: none
- `15:32:15` largest reference label (top-level scalars): 614 B
## E. the readers' own code on the new documents

- `15:32:15` best-setups' reader (fabric_numeric.consumer_context): 269 ticker rows; learning_weight_eligible False
- `15:32:15` tiingo-news / shadow-lab reader (first 120 tickers in order): identical (120)
- `15:32:15` methodology-scout reader: 22 bus fields on a row, engine kinds ['CONGRESS', 'RERATING', 'REVERSAL']
- `15:32:15` data/best-setups.json today: 17,801,614 B, written 2026-12-02T23:43:01 (it embeds the bus it read; its next run will carry the smaller one)
- `15:32:15` ✅ 2.3 publishes all four documents under the bound; everything a reader uses is identical to 2.2
