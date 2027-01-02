- `01:54:04` justhodl-national-stats not yet: KeyError
- `01:54:25` justhodl-national-stats not yet: KeyError
**Status:** failure  
**Duration:** 1534.9s  
**Finished:** 2026-12-23T02:19:38+00:00  

## Data

| problems |
|---|
| 2 |

## Log
- `01:54:46` justhodl-national-stats not yet: KeyError
- `01:55:07` justhodl-national-stats not yet: KeyError
- `01:55:27` justhodl-national-stats not yet: KeyError
- `01:55:48` justhodl-national-stats not yet: KeyError
- `01:56:09` justhodl-national-stats not yet: KeyError
- `01:56:29` justhodl-national-stats not yet: KeyError
- `01:56:50` justhodl-national-stats not yet: KeyError
- `01:57:11` justhodl-national-stats not yet: KeyError
- `01:57:31` justhodl-national-stats not yet: KeyError
- `01:57:52` justhodl-national-stats not yet: KeyError
- `01:58:13` justhodl-national-stats not yet: KeyError
- `01:58:33` justhodl-national-stats not yet: KeyError
- `01:58:54` justhodl-national-stats not yet: KeyError
- `01:59:15` justhodl-national-stats not yet: KeyError
- `01:59:35` justhodl-national-stats not yet: KeyError
- `01:59:56` justhodl-national-stats not yet: KeyError
- `02:00:16` justhodl-national-stats not yet: KeyError
- `02:00:37` justhodl-national-stats not yet: KeyError
- `02:00:58` justhodl-national-stats not yet: KeyError
- `02:01:18` justhodl-national-stats not yet: KeyError
- `02:01:39` justhodl-national-stats not yet: KeyError
- `02:02:20` ✅ deployed: all three
- `02:05:00` ns-ukraine: 0 series, 0 since 1996, last None, 159s, 68 calls, tables 8 failed 9 left 0 [['inflation', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['key', 'RuntimeError HTTP 502 <![endi'], ['monetary', 'RuntimeError HTTP 502 <![endi'], ['res', 'RuntimeError HTTP 502 <![endi']]
- `02:05:00` ns-russia: 92 series, 29 since 1996, last 2026-11-01, 46s, 26 calls, tables 26 failed 0 left 0 []
- `02:05:00` ns-taiwan: 139 series, 135 since 1996, last 2026-11-01, 34s, 20 calls, tables 20 failed 0 left 0 []
- `02:05:00` ns-taiwan-stats: 24 series, 24 since 1996, last 2026-11-01, 7s, 4 calls, tables 4 failed 0 left 0 []
- `02:05:00` run 1 160s {'version': '1.1.0', 'errorMessage': None}
- `02:07:41` ns-ukraine: 0 series, 0 since 1996, last None, 161s, 70 calls, tables 8 failed 9 left 0 [['inflation', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['key', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['monetary', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['res', 'RuntimeError HTTP 502 <![endi']]
- `02:07:41` run 2 161s {'version': '1.1.0', 'errorMessage': None}
- `02:10:44` ns-ukraine: 0 series, 0 since 1996, last None, 183s, 73 calls, tables 8 failed 9 left 0 [['inflation', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['key', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['monetary', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['res', 'RuntimeError HTTP 502 <![endi']]
- `02:10:44` run 3 183s {'version': '1.1.0', 'errorMessage': None}
- `02:14:22` ns-ukraine: 0 series, 0 since 1996, last None, 218s, 105 calls, tables 8 failed 9 left 0 [['inflation', 'RuntimeError HTTP 502 <![endi'], ['key', 'RuntimeError HTTP 502 <![endi'], ['monetary', 'RuntimeError HTTP 503 {"message":"Maintenance window 4:00-6:00 AM","httpStatus":"503 SERVICE_UNAVAILABLE","times'], ['res', 'RuntimeError HTTP 502 <![endi']]
- `02:14:22` run 4 218s {'version': '1.1.0', 'errorMessage': None}
- `02:14:23` ✗ 41 of 42 publishers live, 34 countries, 22808 series, 6088089 observations; left ['ns-ukraine']
- `02:14:36` provider series 13s: built 3 failed {} pending [] {}
- `02:14:36` {"ns-ukraine": ["empty", null, "the stored files hold no series this reader could open"], "ns-russia": ["built", 92, null], "ns-taiwan": ["built", 139, null], "ns-taiwan-stats": ["built", 24, null]}
- `02:14:36` ✗ 3 of 4 new publishers have their series one by one, 255 series
- `02:15:30` ✅ justhodl-data-library 54s {"engine": "justhodl-data-library", "version": "1.2.1", "generated_at": "2026-12-23T02:14:36+00:00", "providers": 158, "totals": {"providers": 158, "series": 2441579, "datasets": 48318, "symbols": 18063, "series_in_datasets": 576244600, "with_series_pages": 114}, "files": 5725, "written": 22, "seconds": 52.3, "reviewed": {"imf": {"rows": 10113, "total": 10113, "complete": true}, "census": {"rows": 13858, "total": 13858, "complete": true}, "oecd": {"rows": 3849, "total": 3849, "complete": true}, 
- `02:19:38` ✅ justhodl-search-library 249s {"engine": "justhodl-search-library", "version": "1.0.0", "generated_at": "2026-12-23T02:15:30+00:00", "gen": "20261223T021530Z", "docs": 2497385, "categories": {"i": 159, "b": 40143, "e": 2282806, "x": 51502, "u": 52014, "c": 12065, "d": 48318, "s": 7344, "o": 359, "f": 2675}, "files": 25319, "written": 25319, "old_files_deleted": 24648, "headlines": 1055, "headlines_left_out": [], "seconds": 248.3}
