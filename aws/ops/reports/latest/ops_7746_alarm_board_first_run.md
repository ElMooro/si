# ops 7746 - alarm board first run

**Status:** success  
**Duration:** 693.8s  
**Finished:** 2026-12-13T21:41:05+00:00  

## Data

| function_error | generated | history_bytes | memory | missing | modified | page | seconds | timeout | xlsx_links |
|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 1024 |  | 2026-12-13T21:40:26.000+0000 |  |  | 600 |  |
| None |  |  |  |  |  |  | 24.2 |  |  |
|  | 2026-12-13T21:40:44+00:00 |  |  | [] |  |  |  |  |  |
|  |  | 261130 |  |  |  |  |  |  |  |
|  |  |  |  |  |  | https://www.finra.org/rules-guidance/key-topics/margin-accounts/margin-statistics |  |  | ["/sites/default/files/2021-03/margin-statistics.xlsx"] |

## Log
## A. first run

- `21:41:00` ✅ result: {"ok": true, "headline": "1 of 4 alarm blocks flashing: Black swan STRESSED.", "parts": 26, "missing": [], "dry_run": false, "blocks": {"auctions": "CALM", "liquidity": "CALM", "stress": "CALM", "black_swan": "STRESSED"}}
- `21:41:00` ✅ headline: 1 of 4 alarm blocks flashing: Black swan STRESSED.
## block auctions: CALM (score 50.4, 0 of 2 flagged)

- `21:41:00` ✅ why: None of the 2 parts flags stress; the most stressed is coupon auction demand (six weeks) -0.09: higher than 52% of readings since 2000; it read 0.98 in Lehman 2008, 0.16 in March 2020, 0.23 in gilt crisis 2022.
- `21:41:00` ✅ why: The auction desk flagged 2 auctions in the last two weeks: 8-Week bill reopening: dealers took 51% vs a cohort mean of 33% (z +2.8).
- `21:41:00` ✅ why: On its record, auction demand was weaker than usual (worst fifth) around Aug 2007, Bear Stearns 2008, Lehman 2008; it held up in yen unwind 2024, when money ran into Treasuries.
- `21:41:00` ✅ why: Block score 50 today (the two most stressed parts against their own record); it reached 78 in Lehman 2008, 38 in March 2020, 73 in gilt crisis 2022, 72 in bank failures 2023.
- `21:41:00` ✅ auction_weakness | CALM | rank 52.3 | -0.0885  on 2026-12-10 | since 2000-07-26
- `21:41:00` ✅ auction_long | CALM | rank 48.5 | -0.1536  on 2026-12-10 | since 2001-10-04
## block liquidity: CALM (score 76.7, 0 of 9 flagged)

- `21:41:00` ✅ why: None of the 9 parts flags stress; the most stressed is overnight repo rate over the Fed's target 2.5 bp: higher than 80% of readings since 1998; it read -18.0 bp in Lehman 2008, 41.5 bp in March 2020, -7.5 bp in gilt crisis 2022.
- `21:41:00` ✅ why: Block score 77 today (the two most stressed parts against their own record); it reached 100 in Lehman 2008, 88 in March 2020, 95 in gilt crisis 2022, 96 in bank failures 2023.
- `21:41:00` ✅ repo_spike | CALM | rank 80.0 | 2.5 bp on 2026-12-10 | since 1998-02-20
- `21:41:00` ✅ ig_ytw | CALM | rank 73.3 | 5.9 % on 2026-12-10 | since 1996-12-31
- `21:41:00` ✅ hy_ytw_liq | CALM | rank 68.7 | 8.72 % on 2026-12-10 | since 1996-12-31
- `21:41:00` ✅ tsy_fails | CALM | rank 65.4 | 230.086 $bn on 2026-12-02 | since 2013-04-03
- `21:41:00` ✅ fed_balance | CALM | rank 55.7 | 0.0369 %chg on 2026-12-09 | since 2003-03-19
- `21:41:00` ✅ net_liquidity | CALM | rank 47.5 | 0.3151 %chg on 2026-12-09 | since 2003-06-04
- `21:41:00` ✅ fed_treasuries | CALM | rank 41.5 | 1.0972 %chg on 2026-12-09 | since 2003-03-19
- `21:41:00` ✅ dlod_peak | CALM | rank 31.0 | 9.406  on 2026-09-30 | since 1994-04-27
- `21:41:00` ✅ reserves_drop | CALM | rank 27.2 | 4.7865 % on 2026-12-09 | since 2003-01-01
## block stress: CALM (score 84.7, 0 of 10 flagged)

- `21:41:00` ✅ why: None of the 10 parts flags stress; the most stressed is iCE BofA CCC yield to worst 18.49%: higher than 85% of readings since 1996; it read 30.08% in Lehman 2008, 19.91% in March 2020, 16.90% in gilt crisis 2022.
- `21:41:00` ✅ why: Block score 85 today (the two most stressed parts against their own record); it reached 100 in Lehman 2008, 100 in March 2020, 100 in gilt crisis 2022, 91 in bank failures 2023.
- `21:41:00` ✅ ccc_ytw | CALM | rank 85.0 | 18.49 % on 2026-12-10 | since 1996-12-31
- `21:41:00` ✅ sov_be | CALM | rank 84.3 | 0.2418  on 2026-12-10 | since 2000-01-07
- `21:41:00` ✅ sec_ftd | CALM | rank 82.6 | 1.3 x on 2026-11-13 | since 2007-11-01
- `21:41:00` ✅ fails_receive | CALM | rank 78.8 | 191.305 $bn on 2026-12-02 | since 2013-04-03
- `21:41:00` ✅ hy_ytw | CALM | rank 68.7 | 8.72 % on 2026-12-10 | since 1996-12-31
- `21:41:00` ✅ fails_deliver | CALM | rank 62.4 | 163.651 $bn on 2026-12-02 | since 2013-04-03
- `21:41:00` ✅ hy_oas | CALM | rank 33.7 | 3.76 % on 2026-12-10 | since 1996-12-31
- `21:41:00` ✅ btp_bund | CALM | rank 33.2 | 96.4 bp on 2026-12-11 | since 1991-03-01
- `21:41:00` ✅ ciss_us | CALM | rank 30.4 | 0.0183  on 2026-12-10 | since 1980-01-04
- `21:41:00` ✅ ig_oas | CALM | rank 26.4 | 0.97 % on 2026-12-10 | since 1996-12-31
- `21:41:00` ✅ country Belgium | CALM | rank 84.3 | 0.2418
- `21:41:00` ✅ country France | CALM | rank 75.4 | 0.1722
- `21:41:00` ✅ country Austria | CALM | rank 62.7 | 0.0949
- `21:41:00` ✅ country Greece | CALM | rank 61.5 | 0.1031
- `21:41:00` ✅ country Italy | CALM | rank 54.0 | 0.0674
- `21:41:00` ✅ country Germany | CALM | rank 53.4 | 0.055
- `21:41:00` ✅ country Finland | CALM | rank 34.7 | 0.0329
- `21:41:00` ✅ country China | CALM | rank 34.3 | 0.0289
- `21:41:00` ✅ country Spain | CALM | rank 32.0 | 0.0233
- `21:41:00` ✅ country United States | CALM | rank 30.4 | 0.0183
- `21:41:00` ✅ country Ireland | CALM | rank 30.2 | 0.022
- `21:41:00` ✅ country United Kingdom | CALM | rank 17.6 | 0.0114
- `21:41:00` ✅ country Netherlands | CALM | rank 13.8 | 0.0119
- `21:41:00` ✅ country Portugal | CALM | rank 1.6 | 0.0038
## block black_swan: STRESSED (score None, 6 of 9 flagged)

- `21:41:00` ✅ why: 6 of 9 early signs are on.
- `21:41:00` ✅ why: Fear gauge (VIX) 26.2: higher than 86% of readings since 1990; it read 80.1 in Lehman 2008, 82.7 in March 2020, 33.6 in gilt crisis 2022.
- `21:41:00` ✅ why: Junk spread, 3-month widening +1.06 pts: higher than 88% of readings since 1997; it read +9.09 pts in Lehman 2008, +7.35 pts in March 2020, +0.66 pts in gilt crisis 2022.
- `21:41:00` ✅ why: Crisis score 84 (ELEVATED): it crossed its alarm line ahead of past crises.
- `21:41:00` ✅ why: 133 of 268 canaries firing; early warning 27.1 (WATCH).
- `21:41:00` ✅ why: Signs on (of the 5 with a record) in the four months before: Lehman 2008 4, March 2020 4, gilt crisis 2022 3, bank failures 2023 0.
- `21:41:00` ✅ why: Honest record: in 142 weeks with 3 or more signs on since 1996, a listed crisis began within six months 28.2% of the time.
- `21:41:00` ✅ hy_widening | WATCH | rank 88.1 | 1.06 pp on 2026-12-10 | since 1997-04-01
- `21:41:00` ✅ vix | WATCH | rank 85.9 | 26.23  on 2026-12-10 | since 1990-01-02
- `21:41:00` ✅ nfci | CALM | rank 47.1 | -0.422  on 2026-12-04 | since 1971-01-08
- `21:41:00` ✅ stlfsi | CALM | rank 31.0 | -0.4519  on 2026-12-04 | since 1993-12-31
- `21:41:00` ✅ curve_turn | CALM | rank None | 0.51 % on 2026-12-11 | since 1982-01-04
- `21:41:00` ✅ fleet crisis_score | ELEVATED | Crisis score 84 (ELEVATED): it crossed its alarm line ahead of past crises.
- `21:41:00` ✅ fleet canaries | WATCH | 133 of 268 canaries firing; early warning 27.1 (WATCH).
- `21:41:00` ✅ fleet early_warning | WATCH | Early warning: 0 alerts, 2 warnings (7 US bank failures in the last 12 months against 2 the year before; Crude exports from reporting countries are down 8.57% on the year (2026-09): supply is tightening).
- `21:41:00` ✅ fleet plumbing | WATCH | 2 of 23 plumbing gauges at high or extreme: Intraday overdrafts, peak, Hedge-fund leverage.
- `21:41:00` ✅ follow rate {"two_or_more": {"weeks": 315, "followed": 76, "share": 24.1}, "three_or_more": {"weeks": 142, "followed": 40, "share": 28.2}}; before crises {"ltcm1998": 2, "sep2001": 3, "aug2007": 1, "bear2008": 4, "lehman2008": 4, "aug2011": 0, "taper2013": 0, "repo2019": 0, "mar2020": 4, "gilt2022": 3, "mar2023": 0, "aug2024": 0, "apr2025": 1}
## B. FINRA margin statistics (read-only)

- `21:41:01` ✅ https://www.finra.org/sites/default/files/2021-03/margin-statistics.xlsx xl/worksheets/sheet1.xml: 359 rows; first rows [["1360714", "", "214410", "212700"], ["1448360", "", "210290", "212890"], ["1480054", "", "215328", "218581"], ["1453832", "", "207641", "217499"]]; last rows [["104835", "", "69553"], ["103886", "", "67058"], ["103337", "", "68856"]]
## C. FRED series via the resolver (read-only)

- `21:41:02` ✅ DGS1MO: 6342 obs, 2001-07-31 to 2026-12-10, last 4.29
- `21:41:03` ✅ DTB4WK: 6342 obs, 2001-07-31 to 2026-12-10, last 4.11
- `21:41:03` ✅ DGS2: 12628 obs, 1976-06-01 to 2026-12-10, last 4.78
- `21:41:04` ✅ DGS30: 12450 obs, 1977-02-15 to 2026-12-10, last 5.3
- `21:41:05` ✅ DGS10: 16220 obs, 1962-01-02 to 2026-12-10, last 4.93
- `21:41:05` ✅ BOGZ1FL663067003Q: 306 obs, 1945-10-01 to 2026-07-01, last 734574.0
