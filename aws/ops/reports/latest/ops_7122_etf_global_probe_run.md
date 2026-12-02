# 7122 - justhodl-etf-global looks at what AWS Data Exchange holds for the account (one invocation, nothing written)

**Status:** failure  
**Duration:** 3.4s  
**Finished:** 2026-12-02T14:08:48+00:00  

## Error

```
SystemExit: 1
```

## Data

| entitled | failed | invocations_by_hand | seconds |
|---|---|---|---|
| 0 | 3 | 1 | 1.4 |

## Log
- `14:08:46` ✅ the function holds the repo's 2 modules, byte for byte (1024 MB, 600 s)
- `14:08:48` ONE invocation by hand, {"probe": true}: version 0.1.0, 1.4 s, writes nothing
## 1. Entitled

- `14:08:48` regions asked: {'us-east-1': 0, 'us-east-2': 0, 'us-west-2': 0, 'eu-west-1': 0}
- `14:08:48` products: {}
- `14:08:48` ✅ Data Exchange answered the engine's role in every region asked
- `14:08:48` ✗ the account is entitled to 0 data sets
- `14:08:48` ✗ all three of ETF Global's products are there: flows False, constituents False, profiles False
## 2. The data sets, their revisions and newest files

- `14:08:48` ✗ the year-to-date data sets are current (a revision in the last ten days): no data set named YTD
## 3. The head of the newest files

