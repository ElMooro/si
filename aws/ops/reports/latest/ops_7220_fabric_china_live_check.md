# ops 7220 - the repaired signal fabric and China liquidity engines at their own runs (read only)

**Status:** success  
**Duration:** 4.8s  
**Finished:** 2026-12-06T15:25:30+00:00  

## Data

| china_generated | fabric_bytes | fabric_version | problems | tickers | waiting |
|---|---|---|---|---|---|
| 2026-12-04T14:30:03 | 8788009 | 2.4 | 0 | 656 | 0 |

## Log
## A. signal fabric

- `15:25:27` code of 2026-12-03T16:32:42; document written 2026-12-06T00:10:50, 8,788,009 B (52.4% of the bound); bus 8,209,824 B (48.9%)
- `15:25:27` version 2.4, generated_at 2026-12-06T00:10:37, tickers 656, by number of engines {0: 1, 1: 569, 2: 85, 3: 1}, conflicts 40
- `15:25:27` contributions: {"ai-rerating": 9, "congress-direct": 7, "insider-clusters": 241, "magic-formula": 30, "opportunities": 177, "trend-reversal": 278}
- `15:25:27` ✅ insider-clusters, magic-formula, opportunities and trend-reversal all contribute
- `15:25:27` ✅ no copy of a source row inside a ticker entry (0)
- `15:25:27` ✅ every stance's row is where it says it is kept (0 not found)
- `15:25:27` ✅ no whole copy of a source
- `15:25:27` ✅ both documents under 60% of the bound (52.4%, 48.9%)
- `15:25:27` ✅ still research context only (no call, sizing or forecast flag)
- `15:25:27`     LULU   3 engines UP   agreement 100% | magic-formula: MF #18; opportunities: score 73.6; trend-reversal: BOTTOM_FORMING 31.2
- `15:25:27`     COHR   2 engines UP   agreement 100% | insider-clusters: 3 insiders; opportunities: score 76.0
- `15:25:27`     DECK   2 engines UP   agreement 100% | magic-formula: MF #7; opportunities: score 76.8
- `15:25:27`     MU     2 engines UP   agreement 100% | magic-formula: MF #16; opportunities: score 77.2
- `15:25:27`     BIIB   2 engines UP   agreement 100% | ai-rerating: composite 55.6; opportunities: score 69.3
- `15:25:27`     SNDK   2 engines UP   agreement 100% | magic-formula: MF #22; opportunities: score 75.7
- `15:25:27`     FICO   2 engines UP   agreement 100% | opportunities: score 86.5; trend-reversal: BOTTOM_FORMING 17.5
- `15:25:27`     BSX    2 engines UP   agreement 100% | opportunities: score 78.0; trend-reversal: BOTTOM_FORMING 31.2
- `15:25:29`   12-04 00:10 {"ok": true, "version": "2.4", "bus": 632, "events": 0, "tickers": 632, "conflicts": 40, "sources": {"trend-reversal": 261, "compound-aggregator": 0, "ai-rerating": 8, "magic-formula": 30, "opportunities": 181, "insider-clusters": 235, "squeeze-fuel": 0, "congress-direct": 11, "short-interest": 0, "13f-flows": 0}, "bytes": {"dat
- `15:25:29`   12-04 00:10 REPORT RequestId: <long token>	Duration: 11738.17 ms	Billed Duration: 12254 ms	Memory Size: 512 MB	Max Memory Used: 211 MB	Init Duration: 514.85 ms	 XRAY TraceId: <long token>	SegmentId: 1b95949ae9f74dca	Sampled: true
- `15:25:29`   12-05 00:10 {"ok": true, "version": "2.4", "bus": 655, "events": 0, "tickers": 655, "conflicts": 41, "sources": {"trend-reversal": 278, "compound-aggregator": 0, "ai-rerating": 6, "magic-formula": 30, "opportunities": 179, "insider-clusters": 240, "squeeze-fuel": 0, "congress-direct": 7, "short-interest": 0, "13f-flows": 0}, "bytes": {"data
- `15:25:29`   12-05 00:10 REPORT RequestId: <long token>	Duration: 12935.23 ms	Billed Duration: 13369 ms	Memory Size: 512 MB	Max Memory Used: 232 MB	Init Duration: 432.99 ms	 XRAY TraceId: <long token>	SegmentId: 3ec1c63f871cd3e9	Sampled: true
- `15:25:29`   12-06 00:10 {"ok": true, "version": "2.4", "bus": 656, "events": 0, "tickers": 656, "conflicts": 40, "sources": {"trend-reversal": 278, "compound-aggregator": 0, "ai-rerating": 9, "magic-formula": 30, "opportunities": 177, "insider-clusters": 241, "squeeze-fuel": 0, "congress-direct": 7, "short-interest": 0, "13f-flows": 0}, "bytes": {"data
- `15:25:29`   12-06 00:10 REPORT RequestId: <long token>	Duration: 12895.22 ms	Billed Duration: 13459 ms	Memory Size: 512 MB	Max Memory Used: 248 MB	Init Duration: 562.98 ms	 XRAY TraceId: <long token>	SegmentId: ccb60ecc3080e8f6	Sampled: true
- `15:25:29` data/best-setups.json: written 2026-12-05T23:42:54, 9,340,986 B (was 17,801,614 B on 12-02 with the 16 MB bus inside)
## B. China liquidity

- `15:25:29` code of 2026-12-03T16:32:12; document written 2026-12-04T14:31:26; generated_at 2026-12-04T14:30:03; regime WAIT
- `15:25:30`   12-04 14:31 [china-research] page references not asked: {"gone_at_edge": 4, "no_room": 0, "off_site": 0, "out_of_time": 2}
- `15:25:30`   12-04 14:31 run: 82.6 s, 158 MB
- `15:25:30` ✅ china-liquidity published at its own run
- `15:25:30` ✅ both engines published at their own runs
