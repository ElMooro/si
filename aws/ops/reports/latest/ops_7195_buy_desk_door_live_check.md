# 7195 - the buy desk's entry module, live (read-only), 2026-12-06T15:22+00:00

**Status:** success  
**Duration:** 8.9s  
**Finished:** 2026-12-06T15:22:51+00:00  

## Data

| door_lines | named | runs |
|---|---|---|
| 22 | True | 6 |

## Log
## 1. the function

- `15:22:43` ✅ handler new_sources_door.lambda_handler, state Active, last update Successful at 2026-12-03T05:04 (900 s, 8192 MB)
- `15:22:43` ✅ the alias live points at version 20: handler new_sources_door.lambda_handler, the same code as the newest (True)
- `15:22:44` ✅ its package holds the repo's door, the engine's own file and the repo's stand-in, byte for byte: {'new_sources_door.py': True, 'lambda_function.py': True, 'massive_standin.py': True}
## 2. its runs since the deploy

- `15:22:44`    12-06 09:38 REPORT RequestId: 696b152b-1896-464e-8055-85bbabff7b6b Duration: 525187.00 ms Billed Duration: 525814 ms Memory Size: 8192 MB Max Memory Used: 422 MB Init Duration: 626.8
- `15:22:45`    12-05 23:51 REPORT RequestId: f16b14a3-6470-4266-ab40-75b6b932764c Duration: 3217.64 ms Billed Duration: 3827 ms Memory Size: 8192 MB Max Memory Used: 277 MB Init Duration: 608.65 ms
- `15:22:45`    12-05 04:12 REPORT RequestId: c56b138e-9850-46fe-9ff5-a5dc0fc08b46 Duration: 139823.36 ms Billed Duration: 140309 ms Memory Size: 8192 MB Max Memory Used: 946 MB Init Duration: 484.8
- `15:22:46`    12-04 23:51 REPORT RequestId: f16b1351-e470-4266-ab40-75b6b932764c Duration: 3360.88 ms Billed Duration: 3973 ms Memory Size: 8192 MB Max Memory Used: 276 MB Init Duration: 611.63 ms
- `15:22:47`    12-04 04:13 REPORT RequestId: c56b123d-1850-46fe-9ff5-a5dc0fc08b46 Duration: 186901.42 ms Billed Duration: 187521 ms Memory Size: 8192 MB Max Memory Used: 948 MB Init Duration: 618.9
- `15:22:48`    12-03 23:51 REPORT RequestId: f16b1200-6470-4266-ab40-75b6b932764c Duration: 3284.30 ms Billed Duration: 3924 ms Memory Size: 8192 MB Max Memory Used: 275 MB Init Duration: 639.14 ms
- `15:22:48` ✅ no run failed to start or broke: [] (6 runs so far)
- `15:22:48`    12-05 04:11 [new-sources-door] the splits list is the warehouse's own (367 rows since 2026-08-29)
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3AMATICUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3AMKRUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3ARENDERUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3ARNDRUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3AEOSUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3ACFXUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3AIOTAUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [massive-standin] warehouse first: nothing held for /v2/aggs/ticker/X%3AWUSD/range/1/day/<day>/<day> - Massive asked
- `15:22:48`    12-05 04:12 [new-sources-door] 4-hour bars are FMP's (regular session for a stock)
- `15:22:48`    12-04 04:11 [new-sources-door] the splits list is the warehouse's own (359 rows since 2026-08-29)
- `15:22:48`    12-06 09:30 [katlin] split repair: 10 names rebased for splits since 2026-08-29
- `15:22:48`    12-05 04:11 [katlin] split repair: 32 names rebased for splits since 2026-08-29
- `15:22:48`    12-05 04:12 [katlin] crypto lane: 93 symbols banked, 91 with >=200 days, 6 errors (BTC=ok:+0, ETH=ok:+0, SOL=ok:+0, XRP=ok:+0, BNB=ok:+0)
- `15:22:48`    12-05 04:12 [katlin] sniper: 70/70 shortlist names got 4h bars (0 errors)
- `15:22:48`    12-04 04:11 [katlin] split repair: 30 names rebased for splits since 2026-08-29
- `15:22:48`    12-04 04:13 [katlin] crypto lane: 93 symbols banked, 91 with >=200 days, 6 errors (BTC=ok:+0, ETH=ok:+0, SOL=ok:+0, XRP=ok:+0, BNB=ok:+0)
- `15:22:48`    12-04 04:13 [katlin] sniper: 70/70 shortlist names got 4h bars (0 errors)
- `15:22:49` data/katlin.json: generated 2026-12-05T23:51:12.956564+00:00, session 2026-12-04, degraded []; crypto scored 85; 4-hour reads by state {'SNIPE_PULLBACK': 27, 'WAIT_BREAK': 20, 'WAIT': 20, 'SNIPE_NOW': 2, 'WAIT_TURN': 1}
- `15:22:51` the 40 newest 4-hour documents, by where their bars came from: {'fmp 4h (regular session)': 40} (newest written 12-05 04:12)
## 3. the splits lists

- `15:22:51` the engine's list of the day: banked 2026-12-04, 367 rows, source warehouse: data/warm/massive-standin/splits-recent/latest.json.gz
- `15:22:51` the warehouse's recent-splits list: 1215 rows since 2025-07-24
## 4. the switch

- `15:22:51` the switch says first; it names the buy desk
- `15:22:51` ✅ clean
