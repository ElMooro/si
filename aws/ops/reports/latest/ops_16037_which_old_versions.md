# ops 16037 - which old versions

**Status:** failure  
**Duration:** 131.2s  
**Finished:** 2026-12-25T22:00:50+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/ran/ops_16037_which_old_versions.py", line 34, in main
    commits = [x.split()[0] for x in seen if len(x.split()[0]) == 40]
                                                 ~~~~~~~~~^^^
IndexError: list index out of range

```

## Log

