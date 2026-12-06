# ops 7260 - first light of the plumbing sources bank and the plumbing gauges (apply once)

**Status:** success  
**Duration:** 70.4s  
**Finished:** 2026-12-06T18:40:55+00:00  

## Data

| bytes | failures | gauges | worst |
|---|---|---|---|
| 517010 | 0 | 13 | high |

## Log
## A. what is deployed

- `18:39:45` justhodl-ofr-stfm: code of 2026-12-06T18:38:19; state Active; 1024 MB, 600 s
- `18:39:45` ✅ justhodl-ofr-stfm: the deployed code is the repository's, byte for byte (ofr_refresh.py)
- `18:39:46` justhodl-plumbing-sources: code of 2026-12-06T18:38:51; state Active; 512 MB, 180 s
- `18:39:46` ✅ justhodl-plumbing-sources: the deployed code is the repository's, byte for byte (lambda_function.py, plumbing_parse.py, xlsx_min.py)
- `18:39:46` justhodl-plumbing-gauges: code of 2026-12-06T18:38:35; state Active; 512 MB, 300 s
- `18:39:46` ✅ justhodl-plumbing-gauges: the deployed code is the repository's, byte for byte (lambda_function.py, gauges.py, gauge_math.py)
- `18:39:46` ✅ schedule justhodl-plumbing-sources-daily: cron(25 13 * * ? *) ENABLED (UTC)
- `18:39:46` ✅ schedule justhodl-plumbing-gauges-daily: cron(50 13 * * ? *) ENABLED (UTC)
## B. the bucket's schedule manifest and engine list

- `18:39:46` ✅ the repository's manifest declares both schedules
- `18:39:47` ✅ the bucket's manifest now declares justhodl-plumbing-sources-daily, justhodl-plumbing-gauges-daily; its rules and its other 480 schedules are as they were (previous copy under s3://justhodl-ops-private-857687956942/backups/schedule-manifest/20261206T183946Z/)
- `18:39:47` ✅ the bucket's engine list is the repository's: 950 engines (was 945); gained ['justhodl-fails-to-deliver', 'justhodl-plumbing-gauges', 'justhodl-plumbing-sources', 'justhodl-sec-ftd-history', 'justhodl-share-flows-desk']; no longer named []
## C. the OFR bank, once

- `18:40:28` justhodl-ofr-stfm ran 41 s; status 200; function error None
- `18:40:28` returned: {"ok": true, "refresh": {"written": 0, "unchanged": 442, "newest": {"2026-12-03": 69, "2026-12-02": 38, "2026-11-27": 1, "2026-11-25": 78, "2026-11-11": 6, "2026-11-09": 2}}, "refresh_problems": {"shrank": 0, "failed": 0, "datasets": {}}, "hf_refresh": {"written": 495, "unchanged": 2, "newest": {"2026-11-17": 144, "2026-11-16": 2, "2026-09-30": 13, "2026-06-30": 327, "2026-03-31": 1, "2025-12-31": 1}}, "hf": {"catalog": 497, "pulled": 10, "failed": 0, "done_total": 497, "progress_pct": 100.0, "status": "COMPLETE-maintaining"}}
- `18:40:28` ✅ the hedge fund monitor is level with its source: 497 series known (was 2), 495 written by this run; leveraged funds' short Treasury futures now to 2026-11-17
- `18:40:28` ✅ its own five datasets ran as on any day: {"written": 0, "unchanged": 442, "newest": {"2026-12-03": 69, "2026-12-02": 38, "2026-11-27": 1, "2026-11-25": 78, "2026-11-11": 6, "2026-11-09": 2}}
## D. the plumbing sources bank, once

- `18:40:32` justhodl-plumbing-sources ran 4 s; status 200; function error None
- `18:40:32` returned: {"ok": true, "engine": "justhodl-plumbing-sources", "version": "1.0.0", "dry_run": false, "at": "2026-12-06T18:40:29Z", "sources": {"reserve-demand-elasticity": {"ok": true, "n": 725, "first": "2010-01-20", "last": "2026-11-16", "changed": true, "written": true}, "daylight-overdrafts": {"ok": true, "n": 847, "first": "1994-04-27", "last": "2026-09-30", "changed": true, "written": true}}}
- `18:40:32` ✅ both publishers answered from inside AWS and both documents were written
- `18:40:32` ✅ reserve demand elasticity: 725 estimates to 2026-11-16; daylight overdrafts: 847 periods to 2026-09-30, quarters from 1986
## E. the plumbing gauges, once

- `18:40:55` justhodl-plumbing-gauges ran 23 s; status 200; function error None
- `18:40:55` returned: {"n": 13, "counts": {"normal": 8, "elevated": 3, "high": 2, "extreme": 0}, "above_normal": [{"id": "dlod_peak", "name": "Intraday overdrafts, peak", "level": "high"}, {"id": "hf_leverage", "name": "Hedge-fund leverage", "level": "high"}, {"id": "rde", "name": "Reserve scarcity", "level": "elevated"}, {"id": "curve_fit", "name": "Curve dislocation", "level": "elevated"}, {"id": "hf_repo", "name": "Hedge-fund repo borrowing", "level": "elevated"}], "late": [], "newest": "2026-12-03", "generated_at": "2026-12-06T18:40:34Z", "ok": true, "engine": "justhodl-plumbing-gauges", "version": "1.0.0", "dry_run": false, "bytes": 517010, "inputs_missing": []}
- `18:40:55` ✅ thirteen gauges built, no input missing
## F. what was published

- `18:40:55` ✅ data/plumbing-gauges.json: 517,010 bytes, engine 1.0.0, generated 2026-12-06T18:40:34Z
- `18:40:55` ✅ no gauge reads an input older than its publisher's rhythm allows
- `18:40:55` ✅ the known dates read as their publishers have them: reserve scarcity extreme in the week of 16 Sep 2019; daylight overdrafts' most ever $275.6bn in the two weeks to 8 Oct 2008; the curve since 2 Jan 1996; the basis trade's fall of March 2020 high
- `18:40:55`     rde            Reserve demand elasticity                          2026-11-16: -0.3268  | ELEVATED | 20 days old
- `18:40:55`     dlod_peak      Daylight overdrafts, peak                          2026-09-30: 9.406 $bn | HIGH 1.53x normal rank 80 | 67 days old
- `18:40:55`     dlod_avg       Daylight overdrafts, average                       2026-09-30: 0.418 $bn | NORMAL 1.362x normal rank 53 | 67 days old
- `18:40:55`     curve_fit      Treasury curve: distance from a smooth curve       2026-12-03: 10.34 bp | ELEVATED 1.824x normal rank 88 | 3 days old
- `18:40:55`     basis_short    Leveraged funds' short Treasury futures            2026-11-17: 969.58 $bn | NORMAL 1.014x normal rank 76 | 19 days old
- `18:40:55`     basis_unwind   Short Treasury futures: four-week change           2026-11-17: 6.643 % | NORMAL | 19 days old
- `18:40:55`     hf_leverage    Hedge funds' leverage                              2026-06-30: 2.5155 x | HIGH rank 90 | 159 days old
- `18:40:55`     hf_repo        Hedge funds' repo borrowing against their net asse 2026-06-30: 61.37 % | ELEVATED rank 88 | 159 days old
- `18:40:55`     hf_overnight   Hedge funds' financing due within a day            2026-06-30: 38.8 % | NORMAL rank 60 | 159 days old
- `18:40:55`     rv_leverage    Relative-value funds' leverage                     2026-06-30: 23.305 x | NORMAL rank 60 | 159 days old
- `18:40:55`     repo_top10     Ten largest funds' share of hedge-fund repo borrow 2026-06-30: 48.4 % | NORMAL rank 15 | 159 days old
- `18:40:55`     scoos_terms    Dealers tightening terms on hedge funds            2026-09-30: 5.88 net % | NORMAL | 67 days old
- `18:40:55`     scoos_leverage Hedge funds' use of leverage, as dealers see it    2026-09-30: 0.0 net % | NORMAL | 67 days old
- `18:40:55` counts {"normal": 8, "elevated": 3, "high": 2, "extreme": 0}; above normal: [('Intraday overdrafts, peak', 'high'), ('Hedge-fund leverage', 'high'), ('Reserve scarcity', 'elevated'), ('Curve dislocation', 'elevated'), ('Hedge-fund repo borrowing', 'elevated')]
- `18:40:55` ✅ the document carries no address
