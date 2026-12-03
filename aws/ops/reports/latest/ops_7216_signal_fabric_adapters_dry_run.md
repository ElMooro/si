# ops 7216 - signal fabric 2.4 against 2.3 on today's sources (dry run, nothing written)

**Status:** failure  
**Duration:** 5.1s  
**Finished:** 2026-12-03T16:10:17+00:00  

## Data

| bus_bytes_24 | fabric_bytes_24 | problems | share_of_bound | tickers_23 | tickers_24 | two_or_more_23 | two_or_more_24 |
|---|---|---|---|---|---|---|---|
| 10702193 | 12593072 | 2 | 0.751 | 269 | 626 | 6 | 89 |

## Log
- `16:10:14` 2.3 from commit e844b947 with its own rule module; 2.4 from the repository (VERSION 2.4; rule module has ordinals: True)
## A. the two runs

- `16:10:16` 2.3: ran 2 s; 4 writes
- `16:10:16` 2.4: ran 1 s; 4 writes
- `16:10:16`   2.4 says: {"ok": true, "version": "2.4", "bus": 626, "events": 0, "tickers": 626, "conflicts": 36, "sources": {"trend-reversal": 255, "compound-aggregator": 0, "ai-rerating": 8, "magic-formula": 30, "opportunities": 181, "insider-clusters": 235, "squeeze-fuel": 0, "congress-direct": 11, "short-interest": 0, "13f-flows": 0}, "bytes": {"data/feature-bus.json": 10702193, "data/archive/feature-bus/20261203.json": 10702193, "data/fabric-events.json": 775, "data/signal-fabric.json": 12593072}, "share_of_bound": 0.751}
- `16:10:16`   2.4 says: WARN signal-fabric: largest document at 75% of the 16777216-byte bound
## B. what each engine contributes

- `16:10:16`     13f-flows            2.3:    0   2.4:    0   
- `16:10:16`     ai-rerating          2.3:    8   2.4:    8   reads 'all_ranked': 400 rows, 8 became a stance
- `16:10:16`     compound-aggregator  2.3:    0   2.4:    0   
- `16:10:16`     congress-direct      2.3:   11   2.4:   11   
- `16:10:16`     insider-clusters     2.3:    0   2.4:  235   reads 'clusters': 402 rows, 235 became a stance
- `16:10:16`     magic-formula        2.3:    0   2.4:   30   reads 'top_30': 30 rows, 30 became a stance; position in the published list (its order checked against magic_rank)
- `16:10:16`     opportunities        2.3:    0   2.4:  181   reads 'all': 1240 rows, 181 became a stance
- `16:10:16`     short-interest       2.3:    0   2.4:    0   
- `16:10:16`     squeeze-fuel         2.3:    0   2.4:    0   reads 'rows': 0 rows, 0 became a stance
- `16:10:16`     trend-reversal       2.3:  255   2.4:  255   reads 'rows': 651 rows, 255 became a stance
- `16:10:16` tickers: 2.3 269 -> 2.4 626 (new 357, gone 0)
- `16:10:16` tickers by number of engines: 2.3 {0: 1, 1: 262, 2: 6} -> 2.4 {0: 1, 1: 536, 2: 83, 3: 6}
- `16:10:16` conflicts (engines pulling opposite ways): 2.3 2 -> 2.4 36
## C. nothing 2.3 said is changed for the adapters left alone

- `16:10:16` stances of trend-reversal, AI re-rating and Congress, ticker by ticker: identical on all 269 tickers
- `16:10:16` their source contexts (references, occurrences, counts): identical
- `16:10:16` boundary flags, weights' inputs and the other contexts: DIFFERENT
- `16:10:16` top-level fields gone: none; new: none
## D. the strongest agreement, and a few new rows

- `16:10:16`     DECK   3 engines  UP   score 1.24   agreement 100%  | magic-formula: MF #7; opportunities: score 76.8; trend-reversal: BOTTOM_FORMING 19.2
- `16:10:16`     SNDK   3 engines  UP   score 1.15   agreement 100%  | magic-formula: MF #18; opportunities: score 78.2; trend-reversal: BOTTOM_FORMING 29.7
- `16:10:16`     LULU   3 engines  UP   score 1.12   agreement 100%  | magic-formula: MF #20; opportunities: score 73.6; trend-reversal: BOTTOM_FORMING 41.2
- `16:10:16`     ZTS    3 engines  UP   score 0.48   agreement 67%  | congress-direct: Sale (Full); opportunities: score 74.2; trend-reversal: BOTTOM_FORMING 33.8
- `16:10:16`     MSFT   3 engines  UP   score 0.28   agreement 67%  | congress-direct: Sale (Partial); opportunities: score 72.5; trend-reversal: TOP_FORMING 15.0
- `16:10:16`     META   3 engines  UP   score 0.24   agreement 67%  | congress-direct: Sale (Partial); opportunities: score 74.6; trend-reversal: TOP_FORMING 31.2
- `16:10:16`     COHR   2 engines  UP   score 1.17   agreement 100%  | insider-clusters: 3 insiders; opportunities: score 76.0
- `16:10:16`     ITG    2 engines  UP   score 1.08   agreement 100%  | ai-rerating: composite 57.2; insider-clusters: 5 insiders
- `16:10:16`     MU     2 engines  UP   score 1.05   agreement 100%  | magic-formula: MF #16; opportunities: score 75.9
- `16:10:16`     DTI    2 engines  UP   score 0.87   agreement 100%  | insider-clusters: 8 insiders; trend-reversal: BOTTOM_FORMING 36.2
- `16:10:16`     BKNG   2 engines  UP   score 0.86   agreement 100%  | opportunities: score 83.6; trend-reversal: BOTTOM_FORMING 15.0
- `16:10:16`     CPRT   2 engines  UP   score 0.86   agreement 100%  | opportunities: score 66.2; trend-reversal: BOTTOM_FORMING 70.5
- `16:10:16`     LDOS   2 engines  UP   score 0.86   agreement 100%  | opportunities: score 77.5; trend-reversal: BOTTOM_FORMING 31.2
- `16:10:16`     LRMR   2 engines  UP   score 0.86   agreement 100%  | insider-clusters: 9 insiders; trend-reversal: BOTTOM_FORMING 33.8
- `16:10:16` magic-formula positions read: MF #1 YALA, MF #2 VRRM, MF #3 PGY, MF #4 PXED, MF #5 SBSW, MF #6 INMD, MF #7 DECK, MF #8 NUTX, MF #9 KARO, MF #10 CMCL
- `16:10:16` insider clusters: 402 rows list their people; n_insiders equals the list's length on 402 of them (the rest list fewer or more people than they count)
## E. sizes against the 16 MiB bound

- `16:10:16` data/archive/feature-bus/20261203.json   2.3    3,796,843 B ( 22.6%)   2.4   10,702,193 B ( 63.8%)
- `16:10:16` data/fabric-events.json                  2.3          775 B (  0.0%)   2.4          775 B (  0.0%)
- `16:10:16` data/feature-bus.json                    2.3    3,796,843 B ( 22.6%)   2.4   10,702,193 B ( 63.8%)
- `16:10:16` data/signal-fabric.json                  2.3    4,232,393 B ( 25.2%)   2.4   12,593,072 B ( 75.1%)
- `16:10:16` signal-fabric 2.4, largest fields: source_context 5,469,130, tickers 4,739,303, by_ticker 2,189,538, weight_inputs 116,610, congress_context 36,963
- `16:10:16` feature-bus 2.4, largest fields: source_context 5,469,130, tickers 5,042,531, weight_inputs 116,610, congress_context 36,963, compound_context 26,299
- `16:10:16` source_context by source: opportunities 3,269,841, insider-clusters 1,012,092, trend-reversal 620,701, ai-rerating 487,531, congress-direct/house 30,798, congress-direct/senate 28,733, magic-formula 18,371, squeeze-fuel 908
- `16:10:16` copies of source rows inside the ticker entries: engines 1,363,181 B + all_occurrences 1,364,052 B; by_ticker repeats the engines (2,189,538 B)
## F. the readers' own code on the new documents

- `16:10:17` best-setups' reader: 626 ticker rows; ranking multiplier 1.0; learning_weight_eligible False
- `16:10:17` tiingo-news / shadow-lab reader: first 120 tickers, 20 of them also in 2.3's first 120
- `16:10:17` methodology-scout reader: engine kinds ['INSIDER-CLUSTER', 'OPPORTUNITY', 'RERATING', 'REVERSAL', 'VALUE-RANK']
- `16:10:17` ✗ a flag or context changed
- `16:10:17` ✗ a document is past 60% of the bound (75.1%)
