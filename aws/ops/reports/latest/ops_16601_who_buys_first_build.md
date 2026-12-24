- `00:53:45` history tickers: {"rows": 74974, "delisted_stocks": 14836, "seconds": 4, "at": "2026-12-24T00:37:45+00:00"}
- `00:53:45` history sp500: {"current": 503, "changes": 1995, "first_change": "1957-03-04", "seconds": 1, "at": "2026-12-24T00:37:47+00:00"}
**Status:** failure  
**Duration:** 0.5s  
**Finished:** 2026-12-24T00:53:45+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_16601_who_buys_first_build.py", line 27, in main
    old = B.get_json(s3, B.day_key("sep", day), {}) or {}
                         ^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sharadar_bank.py", line 105, in day_key
    return "sharadar-bank/%s/d/%s/%s.json.gz" % (kind, day[:4], day)
                                                       ~~~^^^^
TypeError: 'NoneType' object is not subscriptable

```

## Log
- `00:53:45` history actions: {"rows": 735213, "added": 735213, "seconds": 7, "at": "2026-12-24T00:37:54+00:00"}
- `00:53:45` history events: {"rows": 2559245, "added": 2559245, "seconds": 13, "at": "2026-12-24T00:38:08+00:00"}
- `00:53:45` history sf3a: {"quarters": 54, "first": "2013-06-30", "last": "2026-09-30", "rows_last": 14005, "seconds": 24, "at": "2026-12-24T00:38:32+00:00"}
- `00:53:45` history sf3b: {"quarters": 54, "first": "2013-06-30", "last": "2026-09-30", "rows_last": 8919, "seconds": 16, "at": "2026-12-24T00:38:49+00:00"}
- `00:53:45` history sf2: {"rows": 11663878, "months": 228, "first": "2008-01", "last": "2026-12", "seconds": 105, "at": "2026-12-24T00:40:33+00:00"}
- `00:53:45` history sf1: {"rows": 876092, "companies": 17942, "seconds": 95, "at": "2026-12-24T00:42:09+00:00"}
- `00:53:45` history daily: {"rows": 40235363, "days": 7059, "last_day": "2026-12-23", "names": 17566, "dead_names": 0, "zip_mb": 762, "seconds": 251, "at": "2026-12-24T00:46:21+00:00"}
- `00:53:45` history sfp: {"rows": 16070149, "days": 7290, "last_day": "2026-12-23", "names": 10245, "dead_names": 0, "zip_mb": 340, "seconds": 117, "at": "2026-12-24T00:48:18+00:00"}
