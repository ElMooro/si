# ops 7790 - search library: deployed, first run, files read back

**Status:** success  
**Duration:** 267.7s  
**Finished:** 2026-12-14T02:49:01+00:00  

## Data

| categories | docs | gen | headline_docs | headlines | headlines_left_out | left_out | not_in_library | providers | split | tokens |
|---|---|---|---|---|---|---|---|---|---|---|
| {"s": 7369, "f": 2677, "u": 51590, "x": 16341, "c": 11792, "i": 94, "b": 30908, "e": 1949529, "o": 352, "d": 48184} | 2118836 | 20261214T024435Z | 231 | 233 | [] | {"tv_not_chartable": 7410, "tv_duplicate": 627} | ["ustpar:20Y", "ustpar:2Y"] | 115 | 247 | 1636935 |

## Log
## A. what is deployed

- `02:44:34` justhodl-search-library: code of 2026-12-14T02:42:53; 6144 MB, 900 s
- `02:44:34` ✅ deployed code is the repository's
- `02:44:34` ✅ schedule justhodl-search-library-daily: cron(10 7 * * ? *) ENABLED
## B. one run by hand

- `02:48:36` ran in 242 s
- `02:48:36`   log: START RequestId: 590e51e4-7e71-41ac-8005-ef3224be1963 Version: $LATEST
- `02:48:36`   log: {"engine": "justhodl-search-library", "version": "1.0.0", "generated_at": "2026-12-14T02:44:35+00:00", "gen": "20261214T024435Z", "docs": 2118836, "categories": {"i": 94, "b": 30908, "u": 51590, "c": 11792, "e": 1949529, "x": 16341, "d": 48184, "s": 7369, "o": 352, "f": 2677}, "files": 22643, "writt
- `02:48:36`   log: END RequestId: 590e51e4-7e71-41ac-8005-ef3224be1963
- `02:48:36`   log: REPORT RequestId: 590e51e4-7e71-41ac-8005-ef3224be1963	Duration: 241312.27 ms	Billed Duration: 241482 ms	Memory Size: 6144 MB	Max Memory Used: 2674 MB	Init Duration: 169.23 ms	
- `02:48:36`   log: XRAY TraceId: 1-6b1f5813-1d27188b28266e4f7f05a59f	SegmentId: 14367bab13522238	Sampled: true	
- `02:48:36` answer: {"engine": "justhodl-search-library", "version": "1.0.0", "generated_at": "2026-12-14T02:44:35+00:00", "gen": "20261214T024435Z", "docs": 2118836, "categories": {"i": 94, "b": 30908, "u": 51590, "c": 11792, "e": 1949529, "x": 16341, "d": 48184, "s": 7369, "o": 352, "f": 2677}, "files": 22643, "written": 22643, "old_files_deleted": 0, "headlines": 233, "headlines_left_out": [], "seconds": 241.3}
## C. the files

- `02:48:37` ✅ documents: 2118836
- `02:48:37` ✅ every category but Options has rows: {'s': 7369, 'f': 2677, 'u': 51590, 'x': 16341, 'c': 11792, 'i': 94, 'b': 30908, 'e': 1949529, 'o': 352, 'd': 48184}
- `02:48:37` ✅ well-known names placed first: 231
- `02:48:37` ✅ 'us10y' finds ^TNX (first: ^TNX; 2 hits)
- `02:48:37` ✅ 'spx' finds ^GSPC (first: ^GSPC; 13 hits)
- `02:48:41` ✅ 'unemployment rate' finds fred:UNRATE (first: fred:UNRATE; 2476 hits)
- `02:48:50` ✅ 'eur usd' finds fred:DEXUSEU (first: fred:DEXUSEU; 275 hits)
- `02:48:56` ✅ 'gold' finds GC=F (first: GOLD; 1306 hits)
- `02:48:57` ✅ 'bitcoin' finds BTC-USD (first: BTC-USD; 743 hits)
- `02:48:57` ✅ 'aapl' finds AAPL (first: AAPL; 21 hits)
- `02:48:59` ✅ 'cpi' finds fred:CPIAUCSL (first: fred:CPIAUCSL; 6572 hits)
- `02:48:59` ✅ manifest is public on S3: 200
- `02:49:00` ✅ documents are public on S3: 200
- `02:49:00` ✅ manifest through justhodl.ai: 200
- `02:49:00` ✅ generations kept: ['data/search-lib/g/20261214T024435Z/']
- `02:49:01` ✅ jh-search-lib.js is live: 200
- `02:49:01` ✅ data.html carries the search box: 200
