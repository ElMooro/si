# ops 7216 - signal fabric 2.4 against 2.3 on today's sources (dry run, nothing written)

**Status:** success  
**Duration:** 6.8s  
**Finished:** 2026-12-03T16:16:26+00:00  

## Data

| bus_bytes_24 | fabric_bytes_24 | problems | share_of_bound | tickers_23 | tickers_24 | two_or_more_23 | two_or_more_24 |
|---|---|---|---|---|---|---|---|
| 8050825 | 8616313 | 0 | 0.514 | 269 | 626 | 6 | 89 |

## Log
- `16:16:24` 2.3 from commit e844b947 with its own rule module; 2.4 from the repository (VERSION 2.4; rule module has ordinals: True)
## A. the two runs

- `16:16:25` 2.3: ran 4 s; 4 writes
- `16:16:25` 2.4: ran 1 s; 4 writes
- `16:16:25`   2.4 says: {"ok": true, "version": "2.4", "bus": 626, "events": 0, "tickers": 626, "conflicts": 36, "sources": {"trend-reversal": 255, "compound-aggregator": 0, "ai-rerating": 8, "magic-formula": 30, "opportunities": 181, "insider-clusters": 235, "squeeze-fuel": 0, "congress-direct": 11, "short-interest": 0, "13f-flows": 0}, "bytes": {"data/feature-bus.json": 8050825, "data/archive/feature-bus/20261203.json": 8050825, "data/fabric-events.json": 775, "data/signal-fabric.json": 8616313}, "share_of_bound": 0.514}
## B. what each engine contributes

- `16:16:25`     13f-flows            2.3:    0   2.4:    0   
- `16:16:25`     ai-rerating          2.3:    8   2.4:    8   reads 'all_ranked': 400 rows, 8 became a stance
- `16:16:25`     compound-aggregator  2.3:    0   2.4:    0   
- `16:16:25`     congress-direct      2.3:   11   2.4:   11   
- `16:16:25`     insider-clusters     2.3:    0   2.4:  235   reads 'clusters': 402 rows, 235 became a stance
- `16:16:25`     magic-formula        2.3:    0   2.4:   30   reads 'top_30': 30 rows, 30 became a stance; position in the published list (its order checked against magic_rank)
- `16:16:25`     opportunities        2.3:    0   2.4:  181   reads 'all': 1240 rows, 181 became a stance
- `16:16:25`     short-interest       2.3:    0   2.4:    0   
- `16:16:25`     squeeze-fuel         2.3:    0   2.4:    0   reads 'rows': 0 rows, 0 became a stance
- `16:16:25`     trend-reversal       2.3:  255   2.4:  255   reads 'rows': 651 rows, 255 became a stance
- `16:16:25` tickers: 2.3 269 -> 2.4 626 (new 357, gone 0)
- `16:16:25` tickers by number of engines: 2.3 {0: 1, 1: 262, 2: 6} -> 2.4 {0: 1, 1: 536, 2: 83, 3: 6}
- `16:16:25` conflicts (engines pulling opposite ways): 2.3 2 -> 2.4 36
## C. nothing 2.3 said is changed for the adapters left alone

- `16:16:25` stances of trend-reversal, AI re-rating and Congress, ticker by ticker: identical on all 269 tickers
- `16:16:25` the row behind each of those stances, found where 2.4 says it is kept: the same row 2.3 carried, on every one
- `16:16:25` their source contexts (references, occurrences, counts): identical
- `16:16:25` boundary flags, weights' inputs and the other contexts: identical
- `16:16:25` top-level fields gone: none; new: none
## D. the strongest agreement, and a few new rows

- `16:16:25`     DECK   3 engines  UP   score 1.24   agreement 100%  | magic-formula: MF #7; opportunities: score 76.8; trend-reversal: BOTTOM_FORMING 19.2
- `16:16:25`     SNDK   3 engines  UP   score 1.15   agreement 100%  | magic-formula: MF #18; opportunities: score 78.2; trend-reversal: BOTTOM_FORMING 29.7
- `16:16:25`     LULU   3 engines  UP   score 1.12   agreement 100%  | magic-formula: MF #20; opportunities: score 73.6; trend-reversal: BOTTOM_FORMING 41.2
- `16:16:25`     ZTS    3 engines  UP   score 0.48   agreement 67%  | congress-direct: Sale (Full); opportunities: score 74.2; trend-reversal: BOTTOM_FORMING 33.8
- `16:16:25`     MSFT   3 engines  UP   score 0.28   agreement 67%  | congress-direct: Sale (Partial); opportunities: score 72.5; trend-reversal: TOP_FORMING 15.0
- `16:16:25`     META   3 engines  UP   score 0.24   agreement 67%  | congress-direct: Sale (Partial); opportunities: score 74.6; trend-reversal: TOP_FORMING 31.2
- `16:16:25`     COHR   2 engines  UP   score 1.17   agreement 100%  | insider-clusters: 3 insiders; opportunities: score 76.0
- `16:16:25`     ITG    2 engines  UP   score 1.08   agreement 100%  | ai-rerating: composite 57.2; insider-clusters: 5 insiders
- `16:16:25`     MU     2 engines  UP   score 1.05   agreement 100%  | magic-formula: MF #16; opportunities: score 75.9
- `16:16:25`     DTI    2 engines  UP   score 0.87   agreement 100%  | insider-clusters: 8 insiders; trend-reversal: BOTTOM_FORMING 36.2
- `16:16:25`     BKNG   2 engines  UP   score 0.86   agreement 100%  | opportunities: score 83.6; trend-reversal: BOTTOM_FORMING 15.0
- `16:16:25`     CPRT   2 engines  UP   score 0.86   agreement 100%  | opportunities: score 66.2; trend-reversal: BOTTOM_FORMING 70.5
- `16:16:25`     LDOS   2 engines  UP   score 0.86   agreement 100%  | opportunities: score 77.5; trend-reversal: BOTTOM_FORMING 31.2
- `16:16:25`     LRMR   2 engines  UP   score 0.86   agreement 100%  | insider-clusters: 9 insiders; trend-reversal: BOTTOM_FORMING 33.8
- `16:16:25` magic-formula positions read: MF #1 YALA, MF #2 VRRM, MF #3 PGY, MF #4 PXED, MF #5 SBSW, MF #6 INMD, MF #7 DECK, MF #8 NUTX, MF #9 KARO, MF #10 CMCL
- `16:16:25` insider clusters: 402 rows list their people; n_insiders equals the list's length on 402 of them (the rest list fewer or more people than they count)
## E. sizes against the 16 MiB bound

- `16:16:25` data/archive/feature-bus/20261203.json   2.3    3,796,843 B ( 22.6%)   2.4    8,050,825 B ( 48.0%)
- `16:16:25` data/fabric-events.json                  2.3          775 B (  0.0%)   2.4          775 B (  0.0%)
- `16:16:25` data/feature-bus.json                    2.3    3,796,843 B ( 22.6%)   2.4    8,050,825 B ( 48.0%)
- `16:16:25` data/signal-fabric.json                  2.3    4,232,393 B ( 25.2%)   2.4    8,616,313 B ( 51.4%)
- `16:16:25` signal-fabric 2.4, largest fields: source_context 5,469,130, tickers 2,084,217, by_ticker 862,288, weight_inputs 116,610, congress_context 36,963
- `16:16:25` feature-bus 2.4, largest fields: source_context 5,469,130, tickers 2,387,445, weight_inputs 116,610, congress_context 36,963, compound_context 26,299
- `16:16:25` source_context by source: opportunities 3,269,841, insider-clusters 1,012,092, trend-reversal 620,701, ai-rerating 487,531, congress-direct/house 30,798, congress-direct/senate 28,733, magic-formula 18,371, squeeze-fuel 908
- `16:16:25` copies of source rows left inside the ticker entries: 0; by_ticker 862,288 B
## F. the readers' own code on the new documents

- `16:16:26` best-setups' reader: 626 ticker rows; ranking multiplier 1.0; learning_weight_eligible False
- `16:16:26` tiingo-news / shadow-lab reader: first 120 tickers, 20 of them also in 2.3's first 120
- `16:16:26` methodology-scout reader: engine kinds ['INSIDER-CLUSTER', 'OPPORTUNITY', 'RERATING', 'REVERSAL', 'VALUE-RANK']
- `16:16:26` ✅ 2.4 adds the three engines' stances; nothing 2.3 published is lost or changed; documents under 60% of the bound
