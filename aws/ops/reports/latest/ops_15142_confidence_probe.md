
**Status:** failure  
**Duration:** 0.7s  
**Finished:** 2026-12-31T04:53:11+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15142_confidence_probe.py", line 18, in <module>
    r.log("top keys %s; grid %d from %s to %s" % (list(d.keys())[:10], len(g), g[:2], g[-2:]))
                                                                               ~^^^^
KeyError: slice(None, 2, None)

```

## Log

