- `09:04:59` natstats b'{"ok": true, "version": "1.2.8", "read": 1, "left": [], "series": 61158, "guard": false, "seconds": 6}' | START RequestId: 9dead7f0-d409-48f0-859a-626e6afbc440 Version: $LATEST | {"slug": "ns-bceao", "series": 0, "fresh": 0, "tables": 1, "tables_failed": 1, "tables_left": 0, "seconds": 6, "calls": 2, "last_error": null} memory now 69 MB, most 94 MB | END RequestId: 9dead7f0-d409-48f0-859a-626e6afbc440 | REPORT RequestId: 9dead7f0-d409-48f0-859a-626e6afbc440	Duration: 6398.54 ms	Billed Duration: 6992 ms	Memory Size: 3008 MB	Max Memory Used: 141 MB	Init Duration: 592.63 ms	 | XRAY TraceId: 1-6b322634-6153933603d0ce162c7bc417	SegmentId: 92f6f83e909f41b4	Sampled: true	 | 
- `09:04:59` STATUS {"series": 0, "fresh": 0, "observations": 0, "first": null, "last": null, "since_1996": 0, "by_category": {}, "places": 1, "slug": "ns-bceao", "name": "Central Bank of West African States (BCEAO)", "country": "West Africa (WAEMU)", "link": "https://www.bceao.int/fr/publications/bulletin-trimestriel-des-statistiques", "terms": "BCEAO public statistics, reuse with the source named", "bank": "data/warm/natstats/ns-bceao/series.json.gz", "read_at": "2026-12-28T09:04:59Z", "seconds": 6, "calls": 2, "tables": 1, "tables_failed": 1, "tables_left": 0, "tables_unchanged": 0, "errors": [["bulletin", "RuntimeError table 7.3 not found in the bulletin"]]}
**Status:** success  
**Duration:** 8.8s  
**Finished:** 2026-12-28T09:05:01+00:00  

## Log
- `09:04:59` no bank NoSuchKey('An error occurred (NoSuchKey) when calling the GetObject operation: The specified key does not exist.')
- `09:05:01` provider-series b'{"chained": null, "engine": "justhodl-provider-series", "version": "1.3.0", "built": [], "failed": {}, "pending": [], "providers_built": 131, "series": 496753, "left_s": 800}'
- `09:05:01` ✅ done
