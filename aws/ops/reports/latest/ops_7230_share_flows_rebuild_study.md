# ops 7230 - the ground for a rebuilt Share Flows desk (read only)

**Status:** failure  
**Duration:** 1.6s  
**Finished:** 2026-12-03T18:53:52+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7230_share_flows_rebuild_study.py", line 125, in main
    r.log("age of a copy in days: median %d, 90th percentile %d, oldest %d; written in the last 3 days: %d" % (ages[len(ages) // 2], ages[int(len(ages) * 0.9)], ages[-1], sum(1 for a in ages if a <= 3)))
                                                                                                               ~~~~^^^^^^^^^^^^^^^^
IndexError: list index out of range

```

## Log
## A. data/share-flows.json today

- `18:53:51` last written 2026-09-26T13:41:04; 7,595,375 B; contract capital-structure-original-research.v1; generated_at 2026-09-25T21:53:04.124628+00:00
- `18:53:51` top level: ['call', 'calls_eligible', 'contract', '[masked]', 'empty_responses', 'execution_eligible', 'forecast_qualified', 'generated_at', 'identity_index', '[masked]', 'issuers', 'methodology', 'metric_statuses', 'provider_responses', 'provider_rows', 'quality', 'record_statuses', 'replay', 'reported_names', 'score', 'sizing_eligible', 'snapshot_atomic', '[masked]', '[masked]', 'source_manifest_sha256', 'sources', 'unrequestable_label_origins', '[masked]']
- `18:53:51` issuers 1615; the earlier desk's parts present: tickers False, boards False
## B. the raw copies of the SEC's company facts

- `18:53:52` index: 1 tickers; copies kept: 5,901 (10.6 GB stored); a copy: median 1,353,124 B, 90th percentile 4,013,731 B, largest 9,337,094 B; copies with a ticker in the index: 0
