# 7056 - capital inflows by country: first light, 2026-11-29T19:42+00:00

**Status:** success  
**Duration:** 10.5s  
**Finished:** 2026-11-29T19:42:45+00:00  

## Data

| as_of | countries | current | failed_checks | ran |
|---|---|---|---|---|
| 2026-09-01 | 81 | 81 | 0 | 2026-11-29T19:42:38+00:00 |

## Log
## 1. The function, its code, its schedule

- `19:42:35` justhodl-capital-inflows-countries: python3.12, 1024 MB, 180 s, state Active, last update Successful, code changed 2026-11-29T19:41:34
- `19:42:35` ✅ the function holds the repo's 3 modules, byte for byte: ['lambda_function.py', 'cc_build.py', 'cc_places.py']
- `19:42:36` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `19:42:36` ✅ the function and justhodl-capital-inflows-countries-daily cron(41 23 * * ? *) (UTC, target justhodl-capital-inflows-countries) match config.json; once a day, no self-retry, no request to any provider
## 2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `19:42:38` ✅ manifest uploaded: 1047 entries + justhodl-capital-inflows-countries-daily cron(41 23 * * ? *); backup backups/schedule-manifest/20261129T194237Z/ in the private bucket
## 3. First light: one run

- `19:42:44` ✅ ONE run by hand at 19:42:38 UTC, 4.8 s: as of 2026-09-01, 81 countries (81 current, 0 late), 36 groups; 1609 of 4260 series read; grand total 186707.0 equals the research engine's; 338450 bytes written
## 4. What it wrote

- `19:42:44` ✅ the document is of the file the research engine keeps now (5ae060145898ed5e...), for 2026-09-01
- `19:42:44` ✅ its grand total, 186707.0 million for 2026-09-01, is the research engine's verified figure
- `19:42:44` ✅ 81 countries (81 current, 0 late), 36 groups kept apart, no unknown name, no country twice
- `19:42:44` Japan: net buying of all long-term securities {"date": "2026-09-01", "last": -7565.0, "m3": 2199.0, "m12": -22595.0, "prior12": 128074.0, "n": 501, "from": "1985-01-01"}; all Treasuries held {"date": "2026-09-01", "last": 1063137.0, "chg3": -53546.0, "chg12": -126121.0, "pct12": -10.61, "n": 284, "from": "2003-02-01"}
- `19:42:44` ✅ nothing in it that should not be published (382526 bytes)
- `19:42:45` ✅ the site hands out the same document (2026-11-29T19:42:39+00:00)
- `19:42:45` ✅ capital inflows by country is in the bucket: 81 countries for 2026-09-01
