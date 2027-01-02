## 1. deploy and schedule

**Status:** failure  
**Duration:** 753.3s  
**Finished:** 2026-12-17T06:43:45+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_9500_portfolio_builder_first_run.py", line 59, in main
    if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
       ^^^^^^^^^^^
TypeError: '>' not supported between instances of 'datetime.datetime' and 'str'

```

## Log

