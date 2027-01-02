# 7119 - ETF Global on AWS Data Exchange: entitled, what is there, is it current (read-only)

**Status:** failure  
**Duration:** 2.8s  
**Finished:** 2026-11-30T21:42:26+00:00  

## Error

```
SystemExit: 1
```

## Data

| denied | entitled | read_only |
|---|---|---|
| 6 | 0 | True |

## Log
## 1. Who is asking

- `21:42:23` account 857687956942, the runner asks as the user github-actions-justhodl
## 2. Data sets the account is entitled to

- `21:42:23` us-east-1      not answered: AccessDeniedException
- `21:42:24` us-east-2      not answered: AccessDeniedException
- `21:42:24` us-west-2      not answered: AccessDeniedException
- `21:42:24` eu-west-1      not answered: AccessDeniedException
- `21:42:25` eu-central-1   not answered: AccessDeniedException
- `21:42:26` ap-southeast-1 not answered: AccessDeniedException
- `21:42:26` ✗ the runner's role may not ask Data Exchange ({'AccessDeniedException': 6}): a permission is to be added before anything can be read
