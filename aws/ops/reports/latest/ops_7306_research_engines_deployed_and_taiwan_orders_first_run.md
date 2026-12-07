# ops 7306 - the banks in the four research engines: deployed; the Taiwan export-orders engine once (apply once)

**Status:** success  
**Duration:** 4.9s  
**Finished:** 2026-12-07T09:06:25+00:00  

## Data

| problems |
|---|
| 0 |

## Log
## A. what is deployed

- `09:06:20` justhodl-asia-leads: code of 2026-12-07T09:02:48; state Active; 512 MB, 300 s
- `09:06:20` ✅ justhodl-asia-leads: the deployed code is the repository's, byte for byte (lambda_function.py, asia_store.py, asia_measurements.py), and its zip holds the two readers
- `09:06:20` justhodl-boom-stage: code of 2026-12-07T09:03:16; state Active; 512 MB, 300 s
- `09:06:20` ✅ justhodl-boom-stage: the deployed code is the repository's, byte for byte (lambda_function.py), and its zip holds the two readers
- `09:06:21` justhodl-squeeze-pretrigger: code of 2026-12-07T09:03:43; state Active; 768 MB, 540 s
- `09:06:21` ✅ justhodl-squeeze-pretrigger: the deployed code is the repository's, byte for byte (lambda_function.py, squeeze_research_model.py), and its zip holds the two readers
- `09:06:21` justhodl-microcap-float-squeeze: code of 2026-12-07T09:04:03; state Active; 2048 MB, 600 s
- `09:06:21` ✅ justhodl-microcap-float-squeeze: the deployed code is the repository's, byte for byte (lambda_function.py, float_observations.py), and its zip holds the two readers
- `09:06:21` justhodl-taiwan-moea: code of 2026-12-07T09:04:29; state Active; 256 MB, 120 s
- `09:06:21` ✅ justhodl-taiwan-moea: the deployed code is the repository's, byte for byte (lambda_function.py), and its zip holds the two readers
- `09:06:21` justhodl-apac-flows: code of 2026-12-07T09:05:00; state Active; 512 MB, 300 s
- `09:06:21` ✅ justhodl-apac-flows: the deployed code is the repository's, byte for byte (lambda_function.py), and its zip holds the two readers
## B. the bucket's engine list

- `09:06:22` ✅ the bucket's engine list is the repository's: the same 953 engines, their source records refreshed (previous copy backed up privately under 20261207T090621Z)
## C. the Taiwan export-orders engine, once

- `09:06:22` before: version None, generated 2026-12-07T06:03:47; export orders HTTP Error 403: Forbidden; production HTTP Error 403: Forbidden
- `09:06:24` justhodl-taiwan-moea ran 2 s; status 200; function error None
- `09:06:24` ✅ the engine answered as 1.1.0: doors {"export_orders": "open-data platform copy", "semiconductor": "open-data platform copy", "order": ["ministry", "open-data platform copy"], "stale_after_months": 3}, stale True, errors []
- `09:06:24` ✅ export orders are filled again: 2026-07, US$97,939.0 million, 61.85% on the year (three-month 56.16%), read EXPANDING — global tech demand firm; door: open-data platform copy; 5 months behind, stale True
- `09:06:24` ✅ electronic-components production is filled again: 2026-07, 50.98% on the year (three-month 43.99%); inventory 78.02%; door: open-data platform copy; stale True
- `09:06:24` ✅ the histories the canary grid reads are there: 60 and 60 months
- `09:06:24` ✅ the document says how old it is: stale True; headline: Taiwan export orders 56.16% YoY (3mma), semiconductor production 43.99% YoY — the global tech supply chain's forward pulse. STALE: the newest month is 5 months old (2026-07).
- `09:06:24` what the ministry's own door said this run: ["ministry: HTTP Error 403: Forbidden"]
- `09:06:25` ✅ the document is readable on the site as before (it always was a published one)
## Verdict

- `09:06:25` ✅ six engines carry the new code; the Taiwan export-orders document is filled again and says its age. NEVER re-run this op as a check.
