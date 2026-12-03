# ops 7217 - first run of the repaired signal fabric and China liquidity engines (apply once)

**Status:** success  
**Duration:** 104.8s  
**Finished:** 2026-12-03T16:09:26+00:00  

## Data

| at | china_rewritten | china_seconds | fabric_rewritten | hand_runs |
|---|---|---|---|---|
| 2026-12-03T16:09:26 | True | 88 | True | 2 |

## Log
## A. the deployed code is the repaired code

- `16:07:42` justhodl-signal-fabric: code of 2026-12-03T16:05:34; 2.3 by reference: True
- `16:07:42` justhodl-china-liquidity: code of 2026-12-03T16:05:03; repaired transport: True; timeout 120s
## B. the signal fabric, run once

- `16:07:57` ran 15 s; status 200; function error None; returned {"ok": true}
- `16:07:57` data/signal-fabric.json      was 2026-12-01 00:10:56, 16,561,338 B  ->  2026-12-03 16:07:58, 4,232,394 B (25.2% of the bound)
- `16:07:57` data/feature-bus.json        was 2026-12-01 00:10:55, 16,152,325 B  ->  2026-12-03 16:07:58, 3,796,843 B (22.6% of the bound)
- `16:07:57` data/fabric-events.json      was 2026-12-01 00:10:56, 743 B  ->  2026-12-03 16:07:58, 775 B (0.0% of the bound)
- `16:07:57` published: version 2.3, generated_at 2026-12-03T16:07:43, tickers 269, conflicts 2, source_packets by_reference; contributions {"ai-rerating": 8, "congress-direct": 11, "trend-reversal": 255}
- `16:07:57` whole source copies in the published document: none
## C. China liquidity, run once

- `16:09:26` ran 88 s; status 200; function error None; returned {"published": true, "contract": "china-liquidity-research.v1", "provider_attempts": 38, "portfolio_action": "WAIT", "multiple_head_atomic": false}
- `16:09:26` data/china-liquidity.json            was 2026-11-12 14:31:29, 4,018,933 B  ->  2026-12-03 16:09:26, 4,029,035 B
- `16:09:26` data/china-liquidity-history.json    was 2026-11-12 14:31:29, 30,469 B  ->  2026-12-03 16:09:26, 30,736 B
- `16:09:26` pboc/afre-flow-cache.json            was 2026-11-12 14:31:29, 226 B  ->  2026-12-03 16:09:26, 226 B
- `16:09:26` published: generated_at 2026-12-03T16:07:59, regime WAIT, series reviewed 11, copper YoY 35.08458150210303
- `16:09:26` PBoC CN release read: 2026年前三季度地区社会融资规模增量统计表 | period None | flow None | note item fetched, flow pattern not found (head recorded)
- `16:09:26` the release page's references, as the walk recorded them (8):
- `16:09:26`     /rmyh/109339/index.html
- `16:09:26`     /publish/main/926/index.html
- `16:09:26`     /rmyh/109342/index.html
- `16:09:26`     /publish/main/933/index.html
- `16:09:26`     https://www.pbc.gov.cn/goutongjiaoliu/113456/2986536/index.html
- `16:09:26`     /AiWza/index.html#/diaochatongjisi/116219/index.html  <- carries a fragment (#): refused by the recording transport before the repair
- `16:09:26`     https://www.pbc.gov.cn/en/3688006/index.html
- `16:09:26`     /goutongjiaoliu/113456/113469/index.html
- `16:09:26` ✅ both engines published again
