# 7062 - world data: first light, 2026-11-29T21:04+00:00

**Status:** success  
**Duration:** 443.4s  
**Finished:** 2026-11-29T21:11:55+00:00  

## Data

| failed_checks | gb | imf | indicators | left | ran | wb |
|---|---|---|---|---|---|---|
| 0 | 0.18 | 44 | 28096 | 0 | 2026-11-29T21:04:33+00:00 | 28052 |

## Log
## 1. The function, its code, its schedule

- `21:04:32` justhodl-world-data: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-11-29T21:03:40
- `21:04:33` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'wd_build.py']
- `21:04:33` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `21:04:33` ✅ the function and justhodl-world-data-daily cron(40 4 * * ? *) (UTC, target justhodl-world-data) match config.json; once a day, no self-retry, no request to any provider
## 2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `21:04:33` ✅ manifest uploaded: 1049 entries + justhodl-world-data-daily cron(40 4 * * ? *); backup backups/schedule-manifest/20261129T210433Z/ in the private bucket
## 3. First light: one run

- `21:04:33` started ONCE by hand at 21:04:33 UTC (accepted: 202); a run this long is watched by what it writes, not by holding the call open
- `21:11:36` ✅ its index was written at 21:11:29 UTC, 415 s after the start
## 4. What it wrote

- `21:11:36` the index: {"indicators": 28096, "wb": 28052, "imf": 44, "wb_in_bank": 29468, "wb_left": 0, "wb_without_a_figure": 1416, "wb_unreadable": 0}
- `21:11:36` sources: {"wb": {"bank": "data/warm/worldbank-full/", "name": "World Bank Open Data"}, "imf": {"published": "2026-04-14", "updated": "2026-04-15", "flow": "IMF.RES:WEO(9.0.0)", "kept": "2026-08-25T11:35:01+00:00", "skipped": {"BF": 10, "BFD": 10, "BFF": 9, "BFO": 10, "BFP": 10, "BFRA": 10, "BM": 10, "BX": 10, "D": 6, "DS": 6, "DSI": 6, "DSI_BX": 6, "DSI_NGDPD": 6, "DSP": 6, "DSP_BX": 6, "DSP_NGDPD": 6, "DS_BX": 6, "DS_NGDPD": 6, "D_BX": 6, "D_NGDPD": 6, "NGDP_RPCHMK": 1, "PALLFNFW": 1, "PALUM": 1, "PBANSOP": 1, "PBARL": 1, "PBEEF": 1, "PBEVEW": 1, "PCEREW": 1, "PCOALAU": 1, "PCOALSA": 1, "PCOALW": 1, "PCOCO": 1, "PCOFFOTM": 1, "PCOFFROB": 1, "PCOFFW": 1, "PCOPP": 1, "PCOTTIND": 1, "PFANDBW": 1, "PFIS
- `21:11:36` ✅ 28096 indicators have a document: 28052 of the World Bank's 29468 (1416 have no figure for any economy, 0 did not open) and 44 of the IMF's
- `21:11:36` ✅ every indicator of the bank was reached in the one run
- `21:11:36` ✅ the short list a page opens with has 52 indicators in 5 groups; 217 economies in the World Bank's table
- `21:11:40` ✅ 28096 documents are in the bucket, 0.18 GB in all (the index names 28096)
- `21:11:44` ✅ 40 World Bank documents, re-cut here from the bank's own files, are equal to what the engine wrote, figure for figure (0 differ [])
- `21:11:55` ✅ all 44 IMF documents equal the World Economic Outlook file the bank keeps (published 2026-04-14; 0 differ)
- `21:11:55` United States, general government gross debt % of GDP: [('2024', 122.269666), ('2025', 123.886351), ('2026', 125.781289), ('2027', 128.576431), ('2028', 132.133735), ('2029', 135.52706), ('2030', 138.896782), ('2031', 142.113273)]; projections from 2026
- `21:11:55` largest reserves in the newest two years (['2024', '2025']): [('CHN', '3749 bn'), ('USA', '1385 bn'), ('JPN', '1371 bn'), ('CHE', '1076 bn'), ('IND', '700 bn')]
- `21:11:55` ✅ nothing in the index that should not be published
- `21:11:55` ✅ the site hands out the index (2026-11-29T21:04:34+00:00) and a document (inflation, 197 economies)
- `21:11:55` ✅ world data is in the bucket: 28096 indicators
