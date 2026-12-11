# Options bank 2.0: deployed, scheduled, waiting for Alpaca's keys

**Status:** success  
**Duration:** 1.8s  
**Finished:** 2026-12-11T03:58:19+00:00  

## Error

```
SystemExit: 0
```

## Data

| failed_checks |
|---|
| 1 |

## Log
## The function, its code, its schedule

- `03:58:17` justhodl-options-bank: python3.12, 1536 MB, 900 s, state Active, last update Successful, code changed 2026-12-11T03:57:03
- `03:58:18` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'ob_build.py']
- `03:58:18` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `03:58:18` ✅ the function and justhodl-options-bank-daily cron(40 21 ? * MON-FRI *) (UTC, target justhodl-options-bank) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `03:58:19` ✗ the entry was not found in the repo's manifest, or the deployed manifest does not end as expected: nothing is uploaded
