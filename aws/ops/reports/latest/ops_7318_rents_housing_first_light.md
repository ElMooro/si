# ops 7318 - rents and housing: deployed, and its first reading (apply once)

**Status:** success  
**Duration:** 14.8s  
**Finished:** 2026-12-07T12:39:08+00:00  

## Data

| failures | status |
|---|---|
| 0 | GREEN |

## Log
## A. what is deployed

- `12:38:54` justhodl-rents-housing: code of 2026-12-07T12:37:49; state Active; 512 MB, 300 s; handler lambda_function.lambda_handler
- `12:38:54` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, rents_housing.py, rent_workbook.py)
- `12:38:54` ✅ its schedule justhodl-rents-housing-daily: cron(40 16 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list

- `12:38:56` ✅ the bucket's engine list is the repository's: 955 engines, this one added (previous copy backed up privately under 20261207T123854Z)
## C. the first reading, once

- `12:38:56` before: 0 objects under the engine's folder; a stranger gets 403 for the reading
- `12:39:07` justhodl-rents-housing ran 11 s; status 200; function error None
- `12:39:07` its answer: series 18 of 18, month 2026-10, research quarter 2025Q3, document 74332 bytes, objects written 4; problems []
- `12:39:07` ✅ the engine read every series and the bureau's workbook in one run
- `12:39:07` ✅ the reading: US rents, 2026-10: rent +2.9% on the year, on a bridged base (three-month pace +2.5%), owners' equivalent rent +3.4%; homes for sale +7.6% on the year, 33.3% with a price cut; home values -1.5% (Zillow); 30-year mortgage 7.21%.
- `12:39:07`    rent 2026-10: 2.9% on the year (bridged True), three-month pace 2.52%, steady; research 2025Q3; vacancy 7.6%
- `12:39:07`    324 months of history from 2000-01, 107 quarters; 8 publishers named; stale series []
- `12:39:08` ✅ kept under the engine's folder: ['_state.json.gz', 'bls-research.json.gz', 'original/r-cpi-ntr-and-r-cpi-atr.c15aed3dc6c26979.xlsx']
- `12:39:08`    state: ok True, 18 series counted, workbook of 20796 bytes first seen 2026-12-07T12:38:57Z, newest quarter 2025Q3
- `12:39:08` ✅ a visitor can read the reading (HTTP 200)
- `12:39:08` ✅ the reading names no address of ours and no e-mail
## Verdict

