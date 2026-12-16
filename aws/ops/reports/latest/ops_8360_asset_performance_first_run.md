## 1. deploy and schedule

**Status:** failure  
**Duration:** 21.4s  
**Finished:** 2026-12-16T06:04:05+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_8360_asset_performance_first_run.py", line 143, in main
    check((c.get("read") or 0) >= 0.85 * (c.get("symbols") or 1), "at least 85% of symbols read (%s of %s)" % (c.get("read"), c.get("symbols")))
                                                                  ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~^~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
TypeError: not enough arguments for format string

```

## Log
- `06:03:44` deployed 2026-12-16T06:01:32.000+0000, 1024 MB, 600 s
- `06:03:44` ✅ the engine is deployed
- `06:03:44` ✅ schedule cron(45 22 * * ? *) ENABLED
- `06:03:44` ✅ bucket schedule manifest already lists justhodl-asset-performance-daily
## 2. first run

- `06:04:05` ✅ the engine wrote data/asset-performance.json
- `06:04:05` as of 2026-12-15, 177 of 177 symbols read, 12.2 s
- `06:04:05` left out: []
- `06:04:05` stale: []
- `06:04:05` notes: {}
- `06:04:05` ✅ the S&P 500 is the first asset
