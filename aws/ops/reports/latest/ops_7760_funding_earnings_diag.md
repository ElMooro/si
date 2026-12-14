# ops 7760 - bank funding feed and earnings calendar (read only)

**Status:** success  
**Duration:** 25.1s  
**Finished:** 2026-12-14T00:13:03+00:00  

## Data

| bf_as_of | bf_generated | bf_headline | bf_modified | fmp_key_present | generated | modified | version |
|---|---|---|---|---|---|---|---|
|  |  |  |  |  | 2026-12-13T04:30:46Z | 2026-12-13 04:32:01+00:00 | 1.1.1 |
| 2026-Q3 | 2026-12-11T04:30:46Z | US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets) | 2026-12-11 04:31:16+00:00 |  |  |  |  |
|  |  |  |  | True |  |  |  |

## Log
## early-warning overview

- `00:12:38` {"ok": false, "problem": "status 429", "headline": "US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)", "as_of": "2026-Q3", "flags": [{"level": "warn", "text": "7 US bank failures in the last 12 months against 2 the year before"}], "credit": "Federal Reserve Z.1 Financial Accounts (via FRED); FDIC BankFind failures", "kept_from": "2026-12-11T04:30:46Z"}
- `00:12:38` problems: ["bank-funding: status 429"]
## early-warning logs, last 4 days

- `00:12:39` 12-10 21:19:08 [early-warning] bank-funding: US banks owe the FHLBs $516.8bn (2026-Q3, 20.25% on the year); 7 bank failures in the last 12 months ($7.36bn of assets)
- `00:12:39` 12-10 21:21:20 REPORT RequestId: 9ee77ee2-e22e-4439-9327-74592fbc8f59	Duration: 141248.34 ms	Billed Duration: 141422 ms	Memory Size: 1024 MB	Max Memory Used: 234 MB	Init Duration: 172.92 ms	
XRAY TraceId: 1-6b1b1743-2880ae0f637d717c4725ce8e	SegmentId: 0fc4b6bf17b1735a	Sampled: true
## resolver answer for the two FHLB series

- `00:13:01` BOGZ1FL763169330Q: 7452 bytes, keys ['id', 'provider', 'provider_name', 'name', 'unit', 'freq', 'source', 'n', 'first', 'last', 'obs', 'as_of'], 306 rows, last [['2026-04-01', 531639.0], ['2026-07-01', 516825.0]]
- `00:13:01` BOGZ1FL403069330Q: 7443 bytes, keys ['id', 'provider', 'provider_name', 'name', 'unit', 'freq', 'source', 'n', 'first', 'last', 'obs', 'as_of'], 306 rows, last [['2026-04-01', 802424.0], ['2026-07-01', 795530.0]]
- `00:13:02` FDIC: {"meta":{"total":4120,"parameters":{"filters":"","fields":"NAME,FAILDATE","limit":"2"},"index":{"name":"failures_1796671769087","createTimestamp":"2026-12-07T19:29:29Z"}},"data":[{"data":{"FAILDATE":"11/27/2026","NAME":"UNITED FIDELITY BANK FSB","ID":"4120"},"score":1},{"data":{"FAILDATE":"9/25/2026","NAME":"NANO BANC","ID":"4119"},"score":1}],"totals":{"count":4120}}
## earnings documents on hand

- `00:13:02` data/earnings.json modified 2026-12-12 04:20:17+00:00 top keys ['v', 'engine', 'as_of', 'generated_at', 'window_days', 'status', 'method', 'universe_join', 'stats', 'beat_league', 'biggest_misses', 'growth_calls']
- `00:13:02`   {"generated_at": "2026-12-12T04:19:38.968390+00:00", "as_of": "2026-12-12", "updated": null, "window_days": 35, "status": "LIVE", "version": null, "count": null, "n": null}
- `00:13:02`   list beat_league: 250 rows, dates 2026-11-11..2026-12-11, row keys ['t', 'date', 'eps_a', 'eps_e', 'eps_surprise_pct', 'rev_surprise_pct', 'beat_score', 'name', 'sector', 'industry', 'mcap_b', 'bucket', 'rank']
- `00:13:02`   list biggest_misses: 20 rows, dates 2026-11-16..2026-12-09, row keys ['t', 'date', 'eps_a', 'eps_e', 'eps_surprise_pct', 'rev_surprise_pct', 'beat_score', 'name', 'sector', 'industry', 'mcap_b', 'bucket', 'rank']
- `00:13:02` data/benzinga-earnings-calendar.json modified 2026-12-13 11:20:43+00:00 top keys ['generated_at', 'ahead_days', 'entitlement', 'entitlement_ends', 'n_upcoming', 'upcoming', 'status', 'note']
- `00:13:02`   {"generated_at": "2026-12-13T11:20:42.427007+00:00", "as_of": null, "updated": null, "window_days": null, "status": "EXPIRED", "version": null, "count": null, "n": null}
- `00:13:02`   list upcoming: 3281 rows, dates 2026-10-09..2026-11-08, row keys ['ticker', 'company', 'date', 'time', 'fiscal_period', 'fiscal_year', 'estimated_eps', 'estimated_revenue', 'importance', 'date_status']
- `00:13:02` data/finviz-earnings-calendar.json modified 2026-12-13 22:00:35+00:00 top keys ['generated_at', 'horizon_days', 'n_days', 'n_reporters', 'calendar']
- `00:13:02`   {"generated_at": "2026-12-13T22:00:33.412912+00:00", "as_of": null, "updated": null, "window_days": null, "status": null, "version": null, "count": null, "n": null}
- `00:13:02`   list calendar: 10 rows, dates 2026-12-14..2027-01-07, row keys ['date', 'n', 'reporters']
- `00:13:02` data/catalyst-calendar.json modified 2026-12-13 12:00:26+00:00 top keys ['schema_version', 'method', 'version', 'as_of', 'window_days', 'n_events', 'n_ahead', 'n_past', 'events', 'by_type', 'by_type_ahead', 'by_source', 'sources', 'high_impact_next_7d', 'high_impact_next_30d', 'duration_s']
- `00:13:02`   {"generated_at": null, "as_of": "2026-12-13T12:00:22+00:00", "updated": null, "window_days": 60, "status": null, "version": "2.1.0", "count": null, "n": null}
- `00:13:02`   list events: 179 rows, dates 2026-11-09..2027-02-10, row keys ['date', 'time', 'type', 'title', 'subtitle', 'impact', 'source', 'url', 'size_billions', 'ticker', 'period_end', 'eps_actual', 'eps_estimate', 'eps_surprise_pct']
- `00:13:02`   list sources: 19 rows, dates .., row keys ['source', 'events', 'document', 'hours_old', 'note']
## earnings engine runs, last 4 days

- `00:13:03` 12-12 04:14:09 [earnings] window 2026-11-07..2026-11-13 hit the 4000-row cap
- `00:13:03` 12-12 04:14:47 REPORT RequestId: 5964a4e6-de40-4f5d-afb7-4bbeedbb67a1	Duration: 38833.76 ms	Billed Duration: 39344 ms	Memory Size: 512 MB	Max Memory Used: 104 MB	Init Duration: 509.54 ms	
XRAY TraceId: 1-6b1cca10-19e927695ba3455b6046f5fa	SegmentId: 180b1713a6a87950	Sampled: true
- `00:13:03` 12-12 04:19:39 [earnings] window 2026-11-07..2026-11-13 hit the 4000-row cap
- `00:13:03` 12-12 04:20:16 REPORT RequestId: 22b40a64-16db-41b8-aaa3-a16b94d5c2a0	Duration: 37724.91 ms	Billed Duration: 37725 ms	Memory Size: 512 MB	Max Memory Used: 106 MB	
XRAY TraceId: 1-6b1ccb5a-765f344073cbb4f84dead188	SegmentId: 3d4d973376097910	Sampled: true
## FMP stable earnings calendar, coming week

- `00:13:03` 798 rows 2026-12-14..2026-12-27; keys ['symbol', 'date', 'epsActual', 'epsEstimated', 'revenueActual', 'revenueEstimated', 'lastUpdated']
- `00:13:03`   {"symbol": "CCL", "date": "2026-12-18", "epsActual": null, "epsEstimated": 0.2214, "revenueActual": null, "revenueEstimated": 6471441000, "lastUpdated": "2026-12-11"}
- `00:13:03`   {"symbol": "DRI", "date": "2026-12-18", "epsActual": null, "epsEstimated": 2.26, "revenueActual": null, "revenueEstimated": 3272908000, "lastUpdated": "2026-12-12"}
- `00:13:03`   {"symbol": "NKE", "date": "2026-12-17", "epsActual": null, "epsEstimated": 0.3854, "revenueActual": null, "revenueEstimated": 11145200000, "lastUpdated": "2026-12-10"}
- `00:13:03`   {"symbol": "ACN", "date": "2026-12-17", "epsActual": null, "epsEstimated": 3.94, "revenueActual": null, "revenueEstimated": 19348630000, "lastUpdated": "2026-12-11"}
- `00:13:03`   {"symbol": "CTAS", "date": "2026-12-17", "epsActual": null, "epsEstimated": 1.37, "revenueActual": null, "revenueEstimated": 3028400000, "lastUpdated": "2026-12-12"}
- `00:13:03`   {"symbol": "GIS", "date": "2026-12-17", "epsActual": null, "epsEstimated": 0.936, "revenueActual": null, "revenueEstimated": 4711790000, "lastUpdated": "2026-12-11"}
- `00:13:03`   {"symbol": "MU", "date": "2026-12-17", "epsActual": null, "epsEstimated": 38.29, "revenueActual": null, "revenueEstimated": 61831170000, "lastUpdated": "2026-12-13"}
- `00:13:03`   {"symbol": "LEN", "date": "2026-12-16", "epsActual": null, "epsEstimated": 1.42, "revenueActual": null, "revenueEstimated": 8713304000, "lastUpdated": "2026-12-10"}
- `00:13:03`   {"symbol": "ORCL", "date": "2026-12-14", "epsActual": null, "epsEstimated": 1.89, "revenueActual": null, "revenueEstimated": 21318850000, "lastUpdated": "2026-12-11"}
