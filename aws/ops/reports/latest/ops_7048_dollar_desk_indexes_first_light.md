# 7048 - the Dollar desk's engine 1.1.0: first light of the indexes and the shortage, 2026-11-29T17:01+00:00

**Status:** success  
**Duration:** 79.3s  
**Finished:** 2026-11-29T17:02:49+00:00  

## Data

| asked | cards | failed_checks | ran | ran_at | version |
|---|---|---|---|---|---|
| 94 | 103 | 0 | True | 2026-11-29T17:01:31+00:00 | 1.1.0 |

## Log
## 1. The function and the code it holds

- `17:01:30` justhodl-dollar-desk: python3.12, 1024 MB, 300 s, state Active, last update Successful, code changed 2026-11-29T17:00:32
- `17:01:31` ✅ the function holds the repo's seven modules, byte for byte: ['lambda_function.py', 'dw_catalog.py', 'dw_desk.py', 'dw_dollar.py', 'dw_universe.py', 'dw_warehouse.py', 'gm_math.py']
- `17:01:31` ✅ a failed run does not retry itself (retries: 0)
- `17:01:31` the document in the bucket before: version 1.0.0, generated 2026-11-29T14:39:29+00:00, blocks []
## 2. First light of 1.1.0: one run

- `17:02:44` ✅ ONE run by hand at 17:01:31 UTC, 72.0 s: 122 currencies; the new part asked the resolver for 94 series in 47.0 s, 0 of 103 cards without a reading, 11 central banks, 24 holders
- `17:02:44` the run's own summary: {"version": "1.1.0", "as_of": {"currencies": "2026-11-27", "gold": "2026-11-27"}, "currencies": 122, "countries_with_a_quote": 167, "countries": 184, "blank": 17, "left_out": 1, "against_dollar": {"pumping": 4, "rising": 0, "steady": 54, "mixed": 8, "falling": 16, "dumping": 39}, "against_gold": {"pumping": 122, "rising": 0, "steady": 0, "mixed": 0, "falling": 0, "dumping": 0}, "gold": 3652.325, "dxy": 104.037, "dollar": {"asked": 94, "errors": 0, "cards": 103, "cards_missing": 0, "swap_banks": 11, "swaps_now": 118000000.0, "holders": 24, "seconds": 47.0}, "desk_bytes": 457631, "currency_documents": 122, "currency_documents_written": 122, "elapsed_seconds": 72.0}
## 3. What the bucket holds

- `17:02:44` ✅ the desk: version 1.1.0, generated 2026-11-29T17:01:32+00:00, 447 KB; 122 currencies for 167 of 184 countries; 103 cards in 9 families
- `17:02:44` ✅ every card has a reading; refused by the resolver: {}; without a reading: []
- `17:02:44` ✅ the shortage: 15 measures of 2026-11-29T07:13, 11 central banks with $118.0 m drawn now (operations to 2026-11-25), 24 holders for 2026-09
- `17:02:45` ✅ the series it read are kept for tomorrow: 94 of 94, 212 KB, written 17:02:45
- `17:02:45` ✅ no block was left out this run: []
- `17:02:45` ✅ nothing in it that should not be published
- `17:02:45` ✅ the site hands out the same document (1.1.0, 2026-11-29T17:01:32+00:00)
## 4. A second reading, on the runner, nothing written

- `17:02:49` ✅ the 103 cards read a second time from what the engine kept: the same last value, day and changes on every one (different: [])
- `17:02:49` ✅ the swap lines, the holders and the baskets come out the same
- `17:02:49`   calc:dxy: 103.7476 on 2026-11-20, W 0.3772 M 1.9803 Q 4.9721 Y 3.5668
- `17:02:49`   DTWEXBGS: 123.5978 on 2026-11-20, W 0.7725 M 2.0491 Q 4.5182 Y 1.5687
- `17:02:49`   DTWEXAFEGS: 116.7217 on 2026-11-20, W 0.4179 M 2.0395 Q 4.7502 Y 2.8782
- `17:02:49`   DTWEXEMEGS: 132.3508 on 2026-11-20, W 1.1178 M 2.0584 Q 4.2936 Y 0.3138
- `17:02:49`   flows:ecb-dollar/FED_SWAPS: 0.145 on 2026-11-25, W -0.6849 M -14.7059 Q 17.8862 Y 208.5106
- `17:02:49` ✅ the Dollar desk's document is 1.1.0: the indexes and the shortage are in it (one run by hand, disclosed)
