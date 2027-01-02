# ops 7198 - the freshness notice of 2026-12-03, taken apart (read-only)

**Status:** success  
**Duration:** 10.3s  
**Finished:** 2026-12-03T13:16:55+00:00  

## Data

| left_the_list | new_and_bad | not_fresh | notice | recovered | same_as_before | tracked | turned_bad | turned_bad_with_standin |
|---|---|---|---|---|---|---|---|---|
|  |  | 648 | 648 |  |  | 1583 |  |  |
| 0 | 0 |  |  | 6 | 634 |  | 14 |  |
|  |  |  |  |  |  |  |  | 0 |

## Log
## A. today's report

- `13:16:46` written 2026-12-03T07:59:19 | 1,119,013 B | {"generated_at": "2026-12-03T07:59:17", "version": "3.0.0", "status": "DEGRADED", "tracked": 1583, "not_fresh": 648, "by_state": {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5}, "notice": 648, "held_back": 0, "quiet": false}
- `13:16:46`    300  SOURCE_STALE  /  SOURCE_TIME_STALE
- `13:16:46`    272  UNKNOWN  /  NO_SOURCE_TIMESTAMP
- `13:16:46`     37  UNKNOWN  /  None
- `13:16:46`     34  MISSING  /  EXPECTED_OUTPUT_MISSING
- `13:16:46`      5  INVALID  /  INVALID_JSON
- `13:16:46` coverage: {"keys_enumerated": 1243, "bodies_validated": 1477, "expected_keys_declared": 1398, "expected_keys_checked": 1289, "expected_keys_headed": 381, "private_sources_excluded": 22, "expected_private_sources_excluded": 31, "missing": 34, "declared_absent_never_seen": 0, "results_returned": 1583, "truncated_rules": [], "unresolved_key_families": [], "head_budget_exhausted": false, "results_complete": true, "enumeration_complete": true}
- `13:16:46` rules: [{"prefix": "data/", "recursive": false, "n_objects": 1243, "truncated": false}]
- `13:16:46` where the not-fresh documents sit: {"data/ top level": 474, "data/warm/": 48, "data/history/": 19, "data/a2a/": 10, "data/audit/": 7, "data/backend-agent/": 5, "data/ner/": 4, "data/providers/": 4, "data/ing/": 4, "data/ls/": 3, "data/tics/": 3, "data/eaters/": 3, "data/olio/": 3, "data/symdir/": 3, "data/alpha-research/": 2, "data/ration/": 2, "data/config/": 2, "data/signal-genealogy-research/": 2, "data/symbology/": 2, "data/13f-state/": 1, "data/tunities/": 1, "data/rates/": 1, "data/provider-flow-research/": 1, "data/tic-research/": 1, "data/carry-research/": 1}
## B. the same counts in the report's earlier versions

- `13:16:46` 15 version(s) kept; newest 2026-12-03T07:59:19, oldest 2026-05-23T00:09:14
- `13:16:46`   2026-12-03T07:59:19  v3.0.0  tracked  1583  not fresh  648  notice 648  held back 0  quiet False  {"FRESH": 935, "UNKNOWN": 309, "SOURCE_STALE": 300, "MISSING": 34, "INVALID": 5}
- `13:16:47`   2026-12-02T07:59:18  v3.0.0  tracked  1583  not fresh  640  notice 640  held back 0  quiet False  {"FRESH": 943, "UNKNOWN": 310, "SOURCE_STALE": 291, "MISSING": 34, "INVALID": 5}
- `13:16:47`   2026-12-01T07:59:22  v3.0.0  tracked  1583  not fresh  641  notice 641  held back 0  quiet False  {"FRESH": 942, "UNKNOWN": 310, "SOURCE_STALE": 292, "MISSING": 34, "INVALID": 5}
- `13:16:47`   2026-11-30T07:59:19  v3.0.0  tracked  1580  not fresh  731  notice 731  held back 0  quiet False  {"FRESH": 849, "SOURCE_STALE": 388, "UNKNOWN": 304, "MISSING": 34, "INVALID": 5}
- `13:16:47`   2026-11-29T07:59:17  v3.0.0  tracked  1575  not fresh  671  notice 671  held back 0  quiet False  {"FRESH": 904, "SOURCE_STALE": 321, "UNKNOWN": 311, "MISSING": 34, "INVALID": 5}
- `13:16:47`   2026-11-28T07:59:21  v3.0.0  tracked  1573  not fresh  639  notice 639  held back 0  quiet False  {"FRESH": 934, "UNKNOWN": 310, "SOURCE_STALE": 290, "MISSING": 34, "INVALID": 5}
- `13:16:48`   2026-11-27T07:59:17  v3.0.0  tracked  1569  not fresh  650  notice 650  held back 0  quiet False  {"FRESH": 919, "UNKNOWN": 312, "SOURCE_STALE": 299, "MISSING": 34, "INVALID": 5}
- `13:16:48`   2026-11-26T07:59:18  v3.0.0  tracked  1566  not fresh  644  notice 644  held back 0  quiet False  {"FRESH": 922, "UNKNOWN": 310, "SOURCE_STALE": 295, "MISSING": 34, "INVALID": 5}
- `13:16:48`   2026-11-25T07:59:19  v3.0.0  tracked  1559  not fresh  641  notice 641  held back 0  quiet False  {"FRESH": 918, "UNKNOWN": 311, "SOURCE_STALE": 294, "MISSING": 34, "INVALID": 2}
- `13:16:48`   2026-11-24T07:59:19  v3.0.0  tracked  1559  not fresh  634  notice 634  held back 0  quiet False  {"FRESH": 925, "UNKNOWN": 310, "SOURCE_STALE": 288, "MISSING": 34, "INVALID": 2}
- `13:16:48`   2026-11-23T07:59:14  v3.0.0  tracked  1559  not fresh  717  notice 717  held back 0  quiet False  {"FRESH": 842, "SOURCE_STALE": 377, "UNKNOWN": 304, "MISSING": 34, "INVALID": 2}
- `13:16:48`   2026-11-22T07:59:15  v3.0.0  tracked  1555  not fresh  660  notice 660  held back 0  quiet False  {"FRESH": 895, "UNKNOWN": 313, "SOURCE_STALE": 311, "MISSING": 34, "INVALID": 2}
- `13:16:49`   2026-11-21T07:59:14  v3.0.0  tracked  1555  not fresh  657  notice 657  held back 0  quiet False  {"FRESH": 898, "SOURCE_STALE": 313, "UNKNOWN": 308, "MISSING": 34, "INVALID": 2}
- `13:16:49`   2026-05-23T00:12:43  v1.1.0  tracked     0  not fresh    0  notice 0  held back 0  quiet None  {}
## C. today against the run before

- `13:16:49` switch: massive=first | named 20 | except None
- `13:16:49` engines whose source names the stand-in: 132
- `13:16:49` run before: 2026-12-02T07:59:18 (640 not fresh of 1583)
- `13:16:49` not fresh both days 634 | fine before, not now 14 | first seen today and not fresh 0 | recovered 6 | no longer listed 0
- `13:16:49` FINE BEFORE, NOT NOW:
- `13:16:49`   data/13f-etf-classes-learned.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 39.33 h ago, own time 39.33 h, limit 26.0 h x1.5  <- ?
- `13:16:49`   data/asset-discovery.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 49.45 h ago, own time 49.45 h, limit 26.0 h x1.5  <- justhodl-asset-discovery
- `13:16:49`   data/brain-compiler.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 49.95 h ago, own time 49.95 h, limit 26.0 h x1.5  <- justhodl-brain-compiler
- `13:16:49`   data/canary-record.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 48.74 h ago, own time 48.74 h, limit 26.0 h x1.5  <- ?
- `13:16:49`   data/equity-risk-premium.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 56.67 h ago, own time 56.68 h, limit 26.0 h x1.5  <- ?
- `13:16:49`   data/fabric-events.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 55.78 h ago, own time 55.79 h, limit 26.0 h x1.5  <- justhodl-signal-fabric
- `13:16:49`   data/fund-owners.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 56.06 h ago, own time 56.1 h, limit 26.0 h x1.5  <- ?
- `13:16:49`   data/fundamental-census-matrix.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 49.27 h ago, own time 49.27 h, limit 26.0 h x1.5  <- justhodl-fundamental-census
- `13:16:49`   data/fundamental-census.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 49.27 h ago, own time 49.27 h, limit 26.0 h x1.5  <- justhodl-fundamental-census
- `13:16:49`   data/methodology-gaps.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 53.93 h ago, own time 53.93 h, limit 26.0 h x1.5  <- justhodl-methodology-scout
- `13:16:49`   data/methodology-kb.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 53.93 h ago, own time 53.93 h, limit 26.0 h x1.5  <- justhodl-methodology-scout
- `13:16:49`   data/source-intel.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 53.94 h ago, own time 53.94 h, limit 26.0 h x1.5  <- justhodl-methodology-scout
- `13:16:49`   data/warm/usgov/bea/parameter-map.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 41.97 h ago, own time 41.97 h, limit 26.0 h x1.5  <- justhodl-usgov-direct
- `13:16:49`   data/warroom-weights.json  [SOURCE_STALE / SOURCE_TIME_STALE]  written 48.8 h ago, own time 48.8 h, limit 26.0 h x1.5  <- justhodl-warroom-weights
- `13:16:49` FIRST SEEN TODAY AND NOT FRESH:
- `13:16:49` RECOVERED SINCE THE RUN BEFORE: data/gdelt-news.json, data/momentum-breakout.json, data/sec-cik-ticker-map.json, data/sellside-views.json, data/trade-map.json, data/world-uncertainty-index.json
- `13:16:49` of those not fresh both days, state changed: {}
## D. the documents called not valid / empty

- `13:16:49` 5 document(s)
- `13:16:49`   data/global-flow-map-funds.json [INVALID / INVALID_JSON] <- ?
- `13:16:49`       stored: 483,461 B, type application/json, encoding gzip, written 2026-12-02T23:40:10, first bytes 1f8b
- `13:16:49`       reads as JSON after gzip: dict with 7 top-level entries; strict JSON too
- `13:16:51`       earlier versions, newest first: 2026-12-02T23:40 483,461 B gzip reads | 2026-12-01T23:40 482,271 B gzip reads | 2026-11-30T23:40 484,288 B gzip reads | 2026-11-27T23:39 485,326 B gzip reads | 2026-11-26T23:40 485,232 B gzip reads | 2026-11-26T04:49 485,243 B gzip reads
- `13:16:51`       -> the document is sound; it is stored packed, and the monitor reads the packed bytes as text
- `13:16:51`   data/global-flow-map-history.json [INVALID / INVALID_JSON] <- ?
- `13:16:51`       stored: 77,925 B, type application/json, encoding gzip, written 2026-12-02T23:40:10, first bytes 1f8b
- `13:16:51`       reads as JSON after gzip: dict with 7 top-level entries; strict JSON too
- `13:16:52`       earlier versions, newest first: 2026-12-02T23:40 77,925 B gzip reads | 2026-12-01T23:40 77,915 B gzip reads | 2026-11-30T23:40 77,993 B gzip reads | 2026-11-27T23:39 77,991 B gzip reads | 2026-11-26T23:40 78,000 B gzip reads | 2026-11-26T04:49 78,061 B gzip reads
- `13:16:52`       -> the document is sound; it is stored packed, and the monitor reads the packed bytes as text
- `13:16:52`   data/global-flow-map.json [INVALID / INVALID_JSON] <- ?
- `13:16:52`       stored: 187,613 B, type application/json, encoding gzip, written 2026-12-02T23:40:10, first bytes 1f8b
- `13:16:52`       reads as JSON after gzip: dict with 15 top-level entries; strict JSON too
- `13:16:53`       earlier versions, newest first: 2026-12-02T23:40 187,613 B gzip reads | 2026-12-01T23:40 186,262 B gzip reads | 2026-11-30T23:40 188,739 B gzip reads | 2026-11-27T23:39 187,947 B gzip reads | 2026-11-26T23:40 188,156 B gzip reads | 2026-11-26T04:49 190,542 B gzip reads
- `13:16:53`       -> the document is sound; it is stored packed, and the monitor reads the packed bytes as text
- `13:16:53`   data/industry-case.json [INVALID / INVALID_JSON] <- justhodl-industry-case
- `13:16:53`       stored: 345,721 B, type application/json, encoding gzip, written 2026-08-18T03:56:00, first bytes 1f8b
- `13:16:53`       reads as JSON after gzip: dict with 10 top-level entries; strict JSON too
- `13:16:53`       earlier versions, newest first: 2026-08-18T03:56 345,721 B gzip reads
- `13:16:53`       -> the document is sound; it is stored packed, and the monitor reads the packed bytes as text
- `13:16:54`   data/warm/worldbank-full/_state/state.json [INVALID / INVALID_JSON] <- justhodl-worldbank-full
- `13:16:54`       stored: 620,585 B, type application/json, encoding None, written 2026-12-03T03:20:44, first bytes 1f8b
- `13:16:54`       reads as JSON after gzip: dict with 11 top-level entries; strict JSON too
- `13:16:55`       earlier versions, newest first: 2026-12-03T03:20 620,585 B gzip reads | 2026-12-03T03:20 620,594 B gzip reads | 2026-12-02T06:36 620,584 B gzip reads | 2026-12-02T06:36 620,588 B gzip reads | 2026-12-02T03:55 620,578 B gzip reads | 2026-12-02T03:53 621,705 B gzip reads | 2026-12-02T03:53 621,694 B gzip reads | 2026-12-02T03:52 622,263 B gzip reads
- `13:16:55`       -> the document is sound; it is stored packed, and the monitor reads the packed bytes as text
- `13:16:55` ✅ read complete
