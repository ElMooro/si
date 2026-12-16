# ops 8312 - miss detector 1.1.0 live proof

**Status:** success  
**Duration:** 13.1s  
**Finished:** 2026-12-16T10:41:23+00:00  

## Data

| attributed | candidates | code_sha | day_file_written | function_error | generated_at | handler | last_modified | misses | seconds | state | status | summary_before | summary_generated_before | summary_written | version |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  | cPYLIs84oK7WcaDnotdomt0BYf3NkY6H1MPXA8v8AcQ= |  |  |  | lambda_function.lambda_handler | 2026-12-16T10:37:54.000+0000 |  |  | Successful |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  |  |  | 2026-12-14T01:00:10+00:00 | 2026-12-14T01:00:08.328243+00:00 |  |  |
|  |  |  |  | None |  |  |  |  | 7.8 |  | 200 |  |  |  |  |
| 0 | 460 |  | 2026-12-16T10:41:16+00:00 |  | 2026-12-16T10:41:11.551176+00:00 |  |  | 200 |  |  |  |  |  |  | 1.1.0 |
|  |  |  |  | None |  |  |  |  | 4.2 |  | 200 |  |  |  |  |
| 0 | 378 |  | 2026-12-16T10:41:22+00:00 |  | 2026-12-16T10:41:18.840505+00:00 |  |  | 200 |  |  |  |  |  |  | 1.1.0 |
|  |  |  |  |  | 2026-12-16T10:41:21.708996+00:00 |  |  |  |  |  |  |  |  | 2026-12-16T10:41:23+00:00 | 1.1.0 |

## Log
## run for 2026-12-14

- `10:41:18` answer: {"statusCode": 200, "body": "{\"ok\": true, \"session_date\": \"2026-12-14\", \"candidates\": 460, \"attributed\": 0, \"misses\": 200, \"sessions_written\": [\"2026-12-14\"], \"source\": \"warehouse\", \"version\": \"1.1.0\"}"}
- `10:41:18` log: START RequestId: f8b05fd0-46b7-4df6-b813-5b08b965caf4 Version: $LATEST
- `10:41:18` log: [miss] universe=4956 tickers, ranker=25 tickers
- `10:41:18` log: [miss] target_date=2026-12-14  prev_date=2026-12-11
- `10:41:18` log: [miss] 12675 daily bars for 2026-12-14 from warehouse: data/warm/polygon-full/grouped (FMP /stable/eod-bulk, the whole-market end-of-day file)
- `10:41:18` log: [miss] 12659 daily bars for 2026-12-11 from warehouse: data/warm/polygon-full/grouped
- `10:41:18` log: [miss] 12675 target bars, 12659 prev_by_ticker
- `10:41:18` log: [miss] 460 candidates moved ≥5.0%
- `10:41:18` log: [miss] telegram fail: HTTPError 401
- `10:41:18` log: [miss] 2026-12-14: 200 misses / 0 attributed from 460 candidates
- `10:41:18` log: END RequestId: f8b05fd0-46b7-4df6-b813-5b08b965caf4
- `10:41:18` log: REPORT RequestId: f8b05fd0-46b7-4df6-b813-5b08b965caf4	Duration: 6894.03 ms	Billed Duration: 7419 ms	Memory Size: 1024 MB	Max Memory Used: 122 MB	Init Duration: 524.77 ms	
- `10:41:18` sources: {"session": {"date": "2026-12-14", "source": "warehouse", "detail": "data/warm/polygon-full/grouped (FMP /stable/eod-bulk, the whole-market end-of-day file)", "names": 12675}, "previous": {"date": "2026-12-11", "source": "warehouse", "detail": "data/warm/polygon-full/grouped", "names": 12659}}
- `10:41:18` by category: {"near_miss": 0, "wrong_signal_type": 153, "out_of_universe": 47, "regime_misfire": 0}
- `10:41:18` top misses: ZCMD +8069.9% out_of_universe, ESYN +217.4% wrong_signal_type, GNLN +80.0% wrong_signal_type, MSAI +79.3% wrong_signal_type, YAAS +43.6% wrong_signal_type, AIOK +38.1% wrong_signal_type, CRIS -35.3% wrong_signal_type, AGXI -33.3% wrong_signal_type
## run for 2026-12-15

- `10:41:23` answer: {"statusCode": 200, "body": "{\"ok\": true, \"session_date\": \"2026-12-15\", \"candidates\": 378, \"attributed\": 0, \"misses\": 200, \"sessions_written\": [\"2026-12-15\"], \"source\": \"warehouse\", \"version\": \"1.1.0\"}"}
- `10:41:23` log: START RequestId: acbf57e5-8666-46da-b920-46373d3ebf85 Version: $LATEST
- `10:41:23` log: [miss] universe=4956 tickers, ranker=25 tickers
- `10:41:23` log: [miss] target_date=2026-12-15  prev_date=2026-12-14
- `10:41:23` log: [miss] 12780 daily bars for 2026-12-15 from warehouse: data/warm/polygon-full/grouped
- `10:41:23` log: [miss] 12675 daily bars for 2026-12-14 from warehouse: data/warm/polygon-full/grouped (FMP /stable/eod-bulk, the whole-market end-of-day file)
- `10:41:23` log: [miss] 12780 target bars, 12675 prev_by_ticker
- `10:41:23` log: [miss] 378 candidates moved ≥5.0%
- `10:41:23` log: [miss] telegram fail: HTTPError 401
- `10:41:23` log: [miss] 2026-12-15: 200 misses / 0 attributed from 378 candidates
- `10:41:23` log: END RequestId: acbf57e5-8666-46da-b920-46373d3ebf85
- `10:41:23` log: REPORT RequestId: acbf57e5-8666-46da-b920-46373d3ebf85	Duration: 4154.22 ms	Billed Duration: 4155 ms	Memory Size: 1024 MB	Max Memory Used: 124 MB	
- `10:41:23` sources: {"session": {"date": "2026-12-15", "source": "warehouse", "detail": "data/warm/polygon-full/grouped", "names": 12780}, "previous": {"date": "2026-12-14", "source": "warehouse", "detail": "data/warm/polygon-full/grouped (FMP /stable/eod-bulk, the whole-market end-of-day file)", "names": 12675}}
- `10:41:23` by category: {"near_miss": 0, "wrong_signal_type": 128, "out_of_universe": 72, "regime_misfire": 0}
- `10:41:23` top misses: NEBX +310.9% out_of_universe, WDCX +293.8% out_of_universe, NWGL +142.1% out_of_universe, PPCB +95.7% wrong_signal_type, SPWH +92.8% wrong_signal_type, YAAS +64.6% wrong_signal_type, KYNB +59.0% wrong_signal_type, COMT -36.5% out_of_universe
## summary

- `10:41:23` latest_session: {"date": "2026-12-15", "source": "warehouse", "candidates": 378, "true_misses": 200}
- `10:41:23` 30d totals: {"out_of_universe": 1452, "wrong_signal_type": 1947}
- `10:41:23` top recurring: {"QBTX": 15, "MSTZ": 13, "SMST": 13, "NEBX": 12, "QPUX": 12, "IONX": 12, "IONL": 12, "MSTU": 12}
- `10:41:23` near-miss monitor: {"as_of": "2026-12-15T22:30:00.940338+00:00", "total_added": 507, "n_signals": 5}
- `10:41:23` ✅ summary rewritten by 1.1.0; no key in any log line
