# ops 7244 - Treasuries and primary dealers on the live Fails to deliver desk (read only)

**Status:** failure  
**Duration:** 726.9s  
**Finished:** 2026-12-06T15:13:35+00:00  

## Log
- `15:01:29` the engine's document: 1900 weeks 1990-07-04 .. 2026-11-25, generated 2026-12-06T14:10:24; above normal: [('Corporate', 'high')]
## 0. the total is the one the OFR's monitor charts (Short-term Funding Monitor, chart 29)

- `15:01:29` ✅ All four classes, to deliver: equal to the OFR's NYPD-PD_AFtD_TOT-A on 600 of the 621 weeks both carry (2015-01-07 .. 2026-11-25; the OFR's series starts in 2015)
- `15:01:29`     the 21 weeks apart: by years {"2021": 2, "2022": 2, "2023": 2, "2024": 3, "2025": 5, "2026": 7}; the middle difference 0.15%, the largest 10.6%; e.g. 2021-06-02 OFR 159,639 here 153,578; 2021-08-25 OFR 141,794 here 142,473; 2022-01-19 OFR 241,780 here 241,645; 2026-08-26 OFR 136,784 here 137,642; 2026-09-09 OFR 164,427 here 164,394; 2026-10-28 OFR 187,337 here 173,310
- `15:01:29`     treasury against NYPD-PD_AFtD_T-A: equal on 609 of 621 weeks; apart in the weeks the total is apart: 11
- `15:01:29`     mbs against NYPD-PD_AFtD_AG_MBS-A: equal on 614 of 621 weeks; apart in the weeks the total is apart: 6
- `15:01:30` ✅ All four classes, to receive: equal to the OFR's NYPD-PD_AFtR_TOT-A on 603 of the 621 weeks both carry (2015-01-07 .. 2026-11-25; the OFR's series starts in 2015)
- `15:01:30`     the 18 weeks apart: by years {"2021": 2, "2022": 1, "2023": 1, "2024": 3, "2025": 5, "2026": 6}; the middle difference 0.28%, the largest 9.3%; e.g. 2021-06-02 OFR 146,848 here 140,988; 2021-08-25 OFR 113,105 here 113,425; 2022-11-16 OFR 244,874 here 244,794; 2026-08-26 OFR 144,894 here 145,674; 2026-09-09 OFR 167,134 here 167,099; 2026-10-28 OFR 195,391 here 180,484
- `15:01:30`     treasury against NYPD-PD_AFtR_T-A: equal on 610 of 621 weeks; apart in the weeks the total is apart: 10
- `15:01:30`     mbs against NYPD-PD_AFtR_AG_MBS-A: equal on 614 of 621 weeks; apart in the weeks the total is apart: 6
## 1. the site serves the changed page and the new script

- `15:13:35` ✗ /fails-to-deliver.html carries the change
- `15:13:35` ✅ /jh-dealer-fails.js carries the change
