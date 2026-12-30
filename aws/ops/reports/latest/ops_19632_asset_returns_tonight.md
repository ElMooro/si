- `22:26:34` in AWS since 2026-12-30T22:09:42.000+0000, 1536 MB
**Status:** failure  
**Duration:** 0.6s  
**Finished:** 2026-12-30T22:26:35+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19632_asset_returns_tonight.py", line 32, in main
    if not look(r):
           ^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19632_asset_returns_tonight.py", line 27, in look
    r.log("document %s written %s, closes of %s; XLU bank has plain closes and payouts: %s, last day %s" % (d["version"], d["generated_at"], d.get("as_of"), bool(x.get("px") and x.get("pay")), x["rows"][-1][0]))
                                                                                                                          ~^^^^^^^^^^^^^^^^
KeyError: 'generated_at'

```

## Log

