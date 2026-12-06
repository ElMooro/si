# ops 7267 - the plumbing gauges' first document with twenty-three gauges (apply once)

**Status:** success  
**Duration:** 51.2s  
**Finished:** 2026-12-06T20:24:28+00:00  

## Data

| bytes | failures | gauges | worst |
|---|---|---|---|
| 2427949 | 0 | 23 | high |

## Log
## A. what is deployed

- `20:23:38` justhodl-plumbing-gauges: code of 2026-12-06T20:18:28; state Active; last update Successful; 512 MB, 300 s
- `20:23:38` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, gauges.py, gauge_math.py)
- `20:23:38` ✅ its description is the new one and the function is ready: Twenty-three plumbing gauges read against their own record: reserve scarcity, overdrafts, 
## B. the bucket's engine list

- `20:23:41` ✅ the bucket's engine list is the repository's: 950 engines (was 950); gained []; no longer named []
## C. the document as it stands, copied aside

- `20:23:41` ✅ the standing document (version 1.0.0, 13 gauges, generated 2026-12-06T18:40:34Z, 517,010 bytes) is kept under s3://justhodl-ops-private-857687956942/backups/plumbing-gauges/20261206T202338Z/plumbing-gauges.before.json
## D. the plumbing gauges, once

- `20:24:27` justhodl-plumbing-gauges ran 46 s; status 200; function error None
- `20:24:27` returned: {"n": 23, "counts": {"normal": 14, "elevated": 7, "high": 2, "extreme": 0}, "above_normal": [{"id": "dlod_peak", "name": "Intraday overdrafts, peak", "level": "high"}, {"id": "hf_leverage", "name": "Hedge-fund leverage", "level": "high"}, {"id": "rde", "name": "Reserve scarcity", "level": "elevated"}, {"id": "curve_fit", "name": "Curve dislocation", "level": "elevated"}, {"id": "bill4w", "name": "4-week bill spike", "level": "elevated"}, {"id": "dxy", "name": "Dollar index (DXY)", "level": "elevated"}, {"id": "ig_ytw", "name": "IG yield to worst", "level": "elevated"}, {"id": "ccc_ytw", "name": "CCC yield to worst", "level": "elevated"}, {"id": "hf_repo", "name": "Hedge-fund repo borrowing", "level": "elevated"}], "late": [], "newest": "2026-12-04", "generated_at": "2026-12-06T20:23:43Z", "ok": true, "engine": "justhodl-plumbing-gauges", "version": "1.1.0", "dry_run": false, "bytes": 2427949, "inputs_missing": []}
- `20:24:27` ✅ twenty-three gauges built by version 1.1.0, no input missing
## E. what was published

- `20:24:28` ✅ data/plumbing-gauges.json: 2,427,949 bytes (519,039 packed), engine 1.1.0, generated 2026-12-06T20:23:43Z
- `20:24:28` ✅ no gauge reads an input older than its publisher's rhythm allows
- `20:24:28` ✅ the ten new gauges are published
- `20:24:28` of the 13 gauges that stood before, 0 read differently now
- `20:24:28` ✅ every gauge that stood before is still published
- `20:24:28` ✅ the known dates read as their publishers have them: reserve scarcity extreme in the week of 16 Sep 2019; the repo rate 312.5 bp over the target on 17 Sep 2019; the four-week bill furthest from the target on 20 Aug 2007; the Eurosystem's claims highest on 5 Dec 2008; BTP-Bund widest on 15 Oct 1992; high-yield yield highest on 12 Dec 2008
- `20:24:28` ✅ the combined view: 430 months 1991-03 .. 2026-12; its newest month says what the top line says ({"normal": 14, "elevated": 7, "high": 2, "extreme": 0})
- `20:24:28`     rde            Reserve demand elasticity                          2026-11-16: -0.3268  | ELEVATED | 20 days old
- `20:24:28`     dlod_peak      Daylight overdrafts, peak                          2026-09-30: 9.406 $bn | HIGH 1.53x normal | 67 days old
- `20:24:28`     dlod_avg       Daylight overdrafts, average                       2026-09-30: 0.418 $bn | NORMAL 1.362x normal | 67 days old
- `20:24:28`     curve_fit      Treasury curve: distance from a smooth curve       2026-12-03: 10.34 bp | ELEVATED 1.824x normal | 3 days old
- `20:24:28`     basis_short    Leveraged funds' short Treasury futures            2026-11-17: 969.58 $bn | NORMAL 1.014x normal | 19 days old
- `20:24:28`     basis_unwind   Short Treasury futures: four-week change           2026-11-17: 6.643 % | NORMAL | 19 days old
- `20:24:28`     repo_spike     US overnight repo rate over the Fed's target       2026-12-03: 5.5 bp | NORMAL | 3 days old
- `20:24:28`     bill4w         Four-week Treasury bill against the Fed's target   2026-12-03: 23.5 bp | ELEVATED | 3 days old
- `20:24:28`     dxy            Dollar index (DXY), rebuilt from the Fed's exchang 2026-11-23: 104.427  | ELEVATED | 13 days old
- `20:24:28`     ig_ytw         US investment-grade yield to worst                 2026-12-03: 6.0 % | ELEVATED 1.159x normal | 3 days old
- `20:24:28`     hy_ytw         US high-yield yield to worst                       2026-12-03: 8.58 % | NORMAL 1.205x normal | 3 days old
- `20:24:28`     ccc_ytw        US CCC and lower yield to worst                    2026-12-03: 18.31 % | ELEVATED 1.326x normal | 3 days old
- `20:24:28`     eurohy_ytw     Euro high-yield yield to worst                     2026-12-03: 6.74 % | NORMAL 1.229x normal | 3 days old
- `20:24:28`     em_ytw         Emerging-market corporate yield to worst           2026-12-03: 6.73 % | NORMAL 1.175x normal | 3 days old
- `20:24:28`     btp_bund       BTP - Bund: Italy's ten-year yield over Germany's  2026-12-04: 94.4 bp | NORMAL 1.205x normal | 2 days old
- `20:24:28`     fx_claims      Eurosystem claims on euro-area residents in foreig 2026-11-27: 19.843 EUR bn | NORMAL 1.027x normal | 9 days old
- `20:24:28`     hf_leverage    Hedge funds' leverage                              2026-06-30: 2.5155 x | HIGH | 159 days old
- `20:24:28`     hf_repo        Hedge funds' repo borrowing against their net asse 2026-06-30: 61.37 % | ELEVATED | 159 days old
- `20:24:28`     hf_overnight   Hedge funds' financing due within a day            2026-06-30: 38.8 % | NORMAL | 159 days old
- `20:24:28`     rv_leverage    Relative-value funds' leverage                     2026-06-30: 23.305 x | NORMAL | 159 days old
- `20:24:28`     repo_top10     Ten largest funds' share of hedge-fund repo borrow 2026-06-30: 48.4 % | NORMAL | 159 days old
- `20:24:28`     scoos_terms    Dealers tightening terms on hedge funds            2026-09-30: 5.88 net % | NORMAL | 67 days old
- `20:24:28`     scoos_leverage Hedge funds' use of leverage, as dealers see it    2026-09-30: 0.0 net % | NORMAL | 67 days old
- `20:24:28` counts {"normal": 14, "elevated": 7, "high": 2, "extreme": 0}; above normal: [('Intraday overdrafts, peak', 'high'), ('Hedge-fund leverage', 'high'), ('Reserve scarcity', 'elevated'), ('Curve dislocation', 'elevated'), ('4-week bill spike', 'elevated'), ('Dollar index (DXY)', 'elevated'), ('IG yield to worst', 'elevated'), ('CCC yield to worst', 'elevated'), ('Hedge-fund repo borrowing', 'elevated')]
- `20:24:28` BTP-Bund: The repo board's banked daily spread to 2026-10-01; from then on Italy's ten-year yield less the Bundesbank's Bund yield, the two official files the bond war room keeps (where the two overlap they differ by 3.3 bp at the median over 21 days).
- `20:24:28` ✅ the document carries no address
