# 7439 - estimate revisions: 7-day calendar windows

**Status:** success  
**Duration:** 35.1s  
**Finished:** 2026-12-11T16:46:45+00:00  

## Log
## justhodl-estimate-revisions

- `16:46:10` deployed 2026-12-11T16:43:28.000+0000 (code sha JesbzQuvXggb)
- `16:46:44` invoke status 200 error=None returned {"statusCode": 200, "body": "{\"measurement_contract\": \"estimate-observations.v1\", \"n_tracked\": 1467, \"n_estimate_observations\": 1671, \"archive\": {\"key\": \"data/estimate-revisions/history/6b0a9f18922f3836411613081f08e217a11776cb206659c0bd42f745f5d889b1.json\", \"sha256\": \"6b0a9f18922f3836411613081f08e217a11776cb206659c0bd42f745f5d889b1\", \"bytes\": 9893026}}"}
- `16:46:45` data/estimate-revisions.json before 2026-12-11 16:34:05+00:00, now 2026-12-11 16:46:45+00:00; generated_at 2026-12-11T16:46:43.452898+00:00
- `16:46:45` version 3.5.1 tracked 1467 requested 280 enriched 280 observations 1671 lineage Whole FMP earnings-calendar responses, one per 7-day window, admitted by declared universe membership and cap bucket; event date is not estimate target period
- `16:46:45` admitted dates 2026-12-14 to 2027-02-24; windows 11; at row cap []
- `16:46:45` first requested: [('ORCL', '2026-12-14'), ('ABVX', '2026-12-14'), ('HEI', '2026-12-15'), ('NDSN', '2026-12-15'), ('WOR', '2026-12-15'), ('JBL', '2026-12-16'), ('LEN', '2026-12-16'), ('TTC', '2026-12-16')]
- `16:46:45` calendar received 15628, excluded 14161, admitted 1467
- `16:46:45` comparisons with a prior: 0 of 1671
- `16:46:45` ✅ justhodl-estimate-revisions published again
