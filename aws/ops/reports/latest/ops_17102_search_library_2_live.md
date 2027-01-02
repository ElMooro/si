# ops 17102 - the search library writes a quarter of the files, always under the same names

**Status:** success  
**Duration:** 488.7s  
**Finished:** 2026-12-24T02:33:30+00:00  

## Log
- `02:25:37` code in place, 1408343 bytes, 2026-12-24T02:25:32.000+0000
- `02:29:39` first build: 2.0.0 build 20261224T022538Z in place a, 6507 files, 241 s
- `02:29:40` live: data/search-lib/v2/a/, 2,535,625 documents, 6507 files under it, d/0.json gzip 11727 bytes
- `02:33:22` second run: 2.0.0 build 20261224T022538Z in place a, 6507 files, 221 s
- `02:33:30` second run wrote no new build: True; the 1.x build is untouched: True (51453 files)
- `02:33:30` ✅ search library 2.0.0 live
