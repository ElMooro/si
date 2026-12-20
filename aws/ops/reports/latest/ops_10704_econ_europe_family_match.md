
**Status:** failure  
**Duration:** 87.9s  
**Finished:** 2026-12-20T21:56:59+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_10704_econ_europe_family_match.py", line 123, in main
    tp = M.transform(pts, how)
         ^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_10373_econ_free_match2.py", line 118, in transform
    y, m = int(d[:4]) - 1, int(d[5:7])
                           ^^^^^^^^^^^
ValueError: invalid literal for int() with base 10: 'S1'

```

## Data

| fetch_s | rows | series | tables | with_family |
|---|---|---|---|---|
| 87 | 131 | 76606 | 114 | 99 |

## Log

