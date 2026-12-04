# ops 7220 - the repaired signal fabric and China liquidity engines at their own runs (read only)

**Status:** success  
**Duration:** 2.5s  
**Finished:** 2026-12-04T00:31:28+00:00  

## Data

| china_generated | fabric_bytes | fabric_version | problems | tickers | waiting |
|---|---|---|---|---|---|
| 2026-12-03T16:07:59 | 8652605 | 2.4 | 0 | 632 | 1 |

## Log
## A. signal fabric

- `00:31:26` code of 2026-12-03T16:32:42; document written 2026-12-04T00:10:49, 8,652,605 B (51.6% of the bound); bus 8,081,872 B (48.2%)
- `00:31:26` version 2.4, generated_at 2026-12-04T00:10:36, tickers 632, by number of engines {0: 1, 1: 542, 2: 83, 3: 6}, conflicts 40
- `00:31:26` contributions: {"ai-rerating": 8, "congress-direct": 11, "insider-clusters": 235, "magic-formula": 30, "opportunities": 181, "trend-reversal": 261}
- `00:31:26` ✅ insider-clusters, magic-formula, opportunities and trend-reversal all contribute
- `00:31:26` ✅ no copy of a source row inside a ticker entry (0)
- `00:31:26` ✅ every stance's row is where it says it is kept (0 not found)
- `00:31:26` ✅ no whole copy of a source
- `00:31:26` ✅ both documents under 60% of the bound (51.6%, 48.2%)
- `00:31:26` ✅ still research context only (no call, sizing or forecast flag)
- `00:31:26`     COHR   3 engines UP   agreement 100% | insider-clusters: 3 insiders; opportunities: score 76.0; trend-reversal: BOTTOM_FORMING 17.5
- `00:31:26`     SNDK   3 engines UP   agreement 100% | magic-formula: MF #15; opportunities: score 78.2; trend-reversal: BOTTOM_FORMING 25.8
- `00:31:26`     LULU   3 engines UP   agreement 100% | magic-formula: MF #21; opportunities: score 73.6; trend-reversal: BOTTOM_FORMING 31.2
- `00:31:26`     ZTS    3 engines UP   agreement 67% | congress-direct: Sale (Full); opportunities: score 74.2; trend-reversal: BOTTOM_FORMING 45.0
- `00:31:26`     META   3 engines UP   agreement 67% | congress-direct: Sale (Partial); opportunities: score 74.6; trend-reversal: TOP_FORMING 31.2
- `00:31:26`     MSFT   3 engines UP   agreement 67% | congress-direct: Sale (Partial); opportunities: score 72.5; trend-reversal: TOP_FORMING 32.5
- `00:31:26`     DECK   2 engines UP   agreement 100% | magic-formula: MF #8; opportunities: score 76.8
- `00:31:26`     ITG    2 engines UP   agreement 100% | ai-rerating: composite 57.2; insider-clusters: 5 insiders
- `00:31:27`   12-04 00:10 {"ok": true, "version": "2.4", "bus": 632, "events": 0, "tickers": 632, "conflicts": 40, "sources": {"trend-reversal": 261, "compound-aggregator": 0, "ai-rerating": 8, "magic-formula": 30, "opportunities": 181, "insider-clusters": 235, "squeeze-fuel": 0, "congress-direct": 11, "short-interest": 0, "13f-flows": 0}, "bytes": {"dat
- `00:31:27`   12-04 00:10 REPORT RequestId: <long token>	Duration: 11738.17 ms	Billed Duration: 12254 ms	Memory Size: 512 MB	Max Memory Used: 211 MB	Init Duration: 514.85 ms	 XRAY TraceId: <long token>	SegmentId: 1b95949ae9f74dca	Sampled: true
- `00:31:27` data/best-setups.json: written 2026-12-03T23:42:50, 4,473,633 B (was 17,801,614 B on 12-02 with the 16 MB bus inside)
## B. China liquidity

- `00:31:27` code of 2026-12-03T16:32:12; document written 2026-12-03T16:09:26; generated_at 2026-12-03T16:07:59; regime WAIT
- `00:31:28` ⚠ not yet: china-liquidity has not run on its own since the 70 s change (weekdays 14:30 UTC)
