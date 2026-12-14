# ops 7764 - fortress S&P 500 members read

**Status:** success  
**Duration:** 364.9s  
**Finished:** 2026-12-14T00:53:28+00:00  

## Data

| board | board_sp500 | function_error | generated | inputs_sp500 | last_modified | ledger | ledger_sp500_tag | n_scored | seconds | sp500_as_of | sp500_members | sp500_members_type | tiers | version |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |  |  |  | 2026-12-11T22:03:45.385383+00:00 | 486 | dict |  |  |
| 800 | 0 |  | None |  | 2026-12-12 03:31:45+00:00 | 2175 | 0 |  |  |  |  |  |  | 2.2.2 |
|  |  | None |  |  |  |  |  |  | 80.0 |  |  |  |  |  |
| 800 | 155 |  | None | 2026-12-11T22:03:45.385383+00:00 | 2026-12-14 00:53:29+00:00 | 2500 | 181 | 5139 |  |  |  |  | {"FORTRESS_COIL": 12, "COILED": 52, "ACCUMULATING": 374, "WATCH": 1161, "SCREENED": 3540} | 2.2.4 |

## Log
## errors logged since Dec 12 (scheduled runs)

- `00:47:24` 2026-12-11 03:31:20 REPORT RequestId: 296b1b6e-3821-459f-b5ac-0d2dc0f6562f	Duration: 57272.73 ms	Billed Duration: 57695 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 421.66 ms	
XRAY TraceId: 1-6b1b6e4e-7516872f7f4b81332b202fb3	SegmentId: 913968bc49eab974	Sampled: true
## before (last published)

- `00:52:08` ✅ justhodl-fortress carries 2.2.4
## live run

- `00:53:28` [fortress]   47.2s bars 760/760 sessions, 5689 tickers
- `00:53:28` [fortress]   47.2s market: 8 dump episodes (4 big), 12 worst days, SPY vs EMA250 -2.52%
- `00:53:28` [fortress]   47.2s location gate: under -- adaptive: spec kept -- challenger edge 0.32 pts (needs >= 0.5 with n >= 100 both arms)
- `00:53:28` [fortress]   47.2s weights: {'resilience': 20.08, 'accumulation': 9.21, 'coil': 11.32, 'structure': 7.21, 'location': 3.44, 'valuation': 11.05, 'growth': 9.04, 'flows': 9.04, 'momentum': 5.56, 'backlog_contracts': 5.02, 'safety': 9.04} -- price pillars scaled 0.5-1.5x by walk-forward IC t-stats (2026-12-13), renormalised to 100
- `00:53:28` [fortress]   73.3s stock rows built: 5139 (finviz-matched 5233)
- `00:53:28` [fortress]   74.9s etf rows built: 33
- `00:53:28` [fortress]   79.0s wrote data/fortress.json: scored=5139 tiers={'FORTRESS_COIL': 12, 'COILED': 52, 'ACCUMULATING': 374, 'WATCH': 1161, 'SCREENED': 3540} picks=60 etfs=8 industries=36 79.0s
- `00:53:28` END RequestId: bf429c45-4b26-4654-b528-bdb976be0a7c
- `00:53:28` REPORT RequestId: bf429c45-4b26-4654-b528-bdb976be0a7c	Duration: 79186.99 ms	Billed Duration: 79789 ms	Memory Size: 8192 MB	Max Memory Used: 599 MB	Init Duration: 601.18 ms	
- `00:53:28` XRAY TraceId: 1-6b1f3db8-6128717062ce81753979aafd	SegmentId: a5217a32417d31b4	Sampled: true	
## after

- `00:53:28` O Realty Income Corp tier=FORTRESS_COIL composite=70.1
- `00:53:28` T AT&T Inc tier=FORTRESS_COIL composite=69.8
- `00:53:28` KHC Kraft Heinz Co tier=FORTRESS_COIL composite=68.5
- `00:53:28` REG Regency Centers Corp tier=FORTRESS_COIL composite=64.2
- `00:53:28` FRT Federal Realty Investment Trust tier=FORTRESS_COIL composite=61.3
- `00:53:28` STZ Constellation Brands Inc tier=COILED composite=76.0
- `00:53:28` HSY Hershey Company tier=COILED composite=75.8
- `00:53:28` TXT Textron Inc tier=COILED composite=67.9
- `00:53:28` TMUS T-Mobile US Inc tier=COILED composite=67.5
- `00:53:28` SBAC SBA Communications Corp tier=COILED composite=63.7
- `00:53:28` NFLX Netflix Inc tier=COILED composite=63.6
- `00:53:28` BG Bunge Global SA tier=COILED composite=62.4
- `00:53:28` ✅ fortress.json rewritten by this run
- `00:53:28` ✅ 155 of 800 board rows are S&P 500 members
