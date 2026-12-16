## 1. wait for the new engine address on the live chart page

**Status:** failure  
**Duration:** 0.2s  
**Finished:** 2026-12-16T08:12:34+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8105_timeframe_final_proof.py", line 31, in <module>
    if st == 200 and MARK in html:
                     ^^^^^^^^^^^^
TypeError: a bytes-like object is required, not 'str'

```

## Log

