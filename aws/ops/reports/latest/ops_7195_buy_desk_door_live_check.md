# 7195 - the buy desk's entry module, live (read-only), 2026-12-03T05:11+00:00

**Status:** success  
**Duration:** 3.3s  
**Finished:** 2026-12-03T05:11:47+00:00  

## Data

| door_lines | named | runs |
|---|---|---|
| 1 | False | 1 |

## Log
## 1. the function

- `05:11:44` ✅ handler new_sources_door.lambda_handler, state Active, last update Successful at 2026-12-03T05:04 (900 s, 8192 MB)
- `05:11:44` ✅ the alias live points at version 20: handler new_sources_door.lambda_handler, the same code as the newest (True)
- `05:11:44` ✅ its package holds the repo's door, the engine's own file and the repo's stand-in, byte for byte: {'new_sources_door.py': True, 'lambda_function.py': True, 'massive_standin.py': True}
## 2. its runs since the deploy

- `05:11:45`    12-03 05:07 REPORT RequestId: 44b34157-f27b-4362-8054-3eeee80abc05 Duration: 183636.22 ms Billed Duration: 184235 ms Memory Size: 8192 MB Max Memory Used: 931 MB Init Duration: 598.1
- `05:11:45` ✅ no run failed to start or broke: [] (1 runs so far)
- `05:11:45`    12-03 05:07 [new-sources-door] 4-hour bars are FMP's where Massive gave none
- `05:11:45`    12-03 05:06 [katlin] split repair: 30 names rebased for splits since 2026-08-29
- `05:11:45`    12-03 05:07 [katlin] crypto lane: 93 symbols banked, 90 with >=200 days, 88 errors (BTC=ok:+0, ETH=ok:+0, SOL=ok:+0, XRP=ok:+0, BNB=err:HTTP Error 429: Too Many Requests)
- `05:11:45`    12-03 05:07 [katlin] sniper: 70/70 shortlist names got 4h bars (0 errors)
- `05:11:45` data/katlin.json: generated 2026-12-03T04:13:14Z, session 2026-12-02, degraded ['crypto lane: 88/93 Polygon errors']; crypto scored 60; 4-hour reads by state {'SNIPE_PULLBACK': 23, 'SNIPE_NOW': 5, 'WAIT': 15, 'WAIT_BREAK': 22, 'None': 5}
- `05:11:47` the 40 newest 4-hour documents, by where their bars came from: {'polygon 4h': 40} (newest written 12-03 04:13)
## 3. the splits lists

- `05:11:47` the engine's list of the day: banked 2026-12-02, 660 rows, source polygon (the engine's own request)
- `05:11:47` the warehouse's recent-splits list: not written yet (justhodl-actions-index 1.1.0 writes it at 03:40 UTC)
## 4. the switch

- `05:11:47` the switch says first; it does not name the buy desk
- `05:11:47` ✅ clean
