# ops 7225 - first light of the fails-to-deliver engine (apply once)

**Status:** success  
**Duration:** 20.3s  
**Finished:** 2026-12-03T17:44:45+00:00  

## Data

| hand_runs | problems | rows | seconds | securities | usd_millions |
|---|---|---|---|---|---|
| 1 | 0 | 14058 | 17 | 7583 | 7171.3 |

## Log
## A. what is deployed

- `17:44:25` code of 2026-12-03T17:43:20; 1536 MB, 300 s; state Active
- `17:44:25` ✅ the deployed code is the repository's, byte for byte (ftd_build 1.0.0)
- `17:44:25` ✅ its schedule: cron(10 14 * * ? *) ENABLED (UTC)
## B. one run

- `17:44:42` ran 17 s; status 200; function error None
- `17:44:42` returned: {"ok": true, "version": "1.0.0", "dry_run": false, "as_of": "2026-11-13", "dates": 125, "files_read": 256, "records": 18542, "observations": 720793, "symbols": 18512, "rows": 14058, "read_s": 9.6, "securities": 7583, "usd": 7171339848.31, "desk_bytes": 169775, "table_bytes": 1965237, "history_files": 256, "history_bytes": 11593341, "missing": [], "history_written": 256, "seconds": 15.9}
- `17:44:42` ✅ the run completed
- `17:44:42` ✅ all 256 history files written on the first run (256)
## C. what it published

- `17:44:42` 2026-11-13: 7,583 securities, 488,618,480 shares, $7,171.3M; by class Fund $4,836.7M; Stock $1,985.3M; Not on the exchange list $193.5M; ADR $149.1M; Preferred $4.4M; Other $2.3M
- `17:44:42` ✅ the classes are the six the page draws and add up to the total
- `17:44:42` share counts used for 4832 on the list; set aside as not fitting: 2; volume for 6356
- `17:44:42` largest against shares outstanding: GP 45.73%; POAS 39.99%; VIVK 27.26%; LICN 20.11%; UVXY 14.88%; UVIX 14.12%; AAPD 11.07%; NTCL 10.00%; NVD 9.69%; RETO 9.68%
- `17:44:42` ✅ no balance is measured against a share count it exceeds by half
- `17:44:42` threshold-like (13): WORX 20 days 1.80%; YMT 10 days 7.39%; OPTT 10 days 4.02%; UVIX 7 days 14.12%; NVD 7 days 9.69%; CHSN 7 days 0.77%; OMH 6 days 9.27%; PARA 6 days 2.84%; BBC 6 days 2.16%; MSFL 6 days 0.82%; AMZU 5 days 2.90%; STAK 5 days 1.57%
- `17:44:42` standing 13+ days with size (155): IDEQ 45 days; IREN 28 days; NVDA 16 days; MSTR 15 days; AMDL 16 days; NBIL 16 days; XOM 14 days; MUU 47 days; BMNU 21 days; GDXU 17 days
- `17:44:42` ✅ the table carries every row the desk says (14,058)
- `17:44:42` ✅ NVDA: its series is in data/fails-to-deliver/h/d6.json (108 dates, latest 305,593 shares)
- `17:44:42` ✅ IREN: its series is in data/fails-to-deliver/h/d1.json (102 dates, latest 4,131,717 shares)
- `17:44:42` ✅ SOXL: its series is in data/fails-to-deliver/h/43.json (110 dates, latest 8,207,042 shares)
## D. as a page reads them, from the site

- `17:44:43` ✅ https://justhodl.ai/data/fails-to-deliver.json answers 200 (48,393 B on the wire, gzip)
- `17:44:44` ✅ https://justhodl.ai/data/fails-to-deliver/table.json answers 200 (712,872 B on the wire, gzip)
- `17:44:45` ✅ https://justhodl.ai/data/fails-to-deliver/h/d6.json answers 200 (19,015 B on the wire, gzip)
- `17:44:45` ✅ first light: the desk, the table and 256 history files are published
