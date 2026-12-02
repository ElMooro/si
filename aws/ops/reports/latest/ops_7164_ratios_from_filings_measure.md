# 7164 - the ratios worked out from SEC filings, beside FMP's (read-only), 2026-12-02T15:29+00:00

**Status:** failure  
**Duration:** 0.5s  
**Finished:** 2026-12-02T15:29:26+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7164_ratios_from_filings_measure.py", line 107, in main
    listed = {x["ticker"]: x for x in read("data/warm/polygon-bank/tickers-stocks-active/latest.json.gz").get("results") or []}
                                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
AttributeError: 'list' object has no attribute 'get'

```

## Log

