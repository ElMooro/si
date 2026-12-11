# Crisis scorecard dry run (nothing published)

**Status:** success  
**Duration:** 32.6s  
**Finished:** 2026-12-11T04:04:45+00:00  

## Data

| as_of | band | build_s | canary_months | ciss | fred | gather_s | ofr | score | spx_days | weights |
|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 653 | 27 | 36 | 29.1 | 6 |  | 9353 |  |
|  |  | 3.1 |  |  |  |  |  |  |  |  |
| 2026-12-11 | WATCH |  |  |  |  |  |  | 64.11 |  | {'official conditions': 0.1569, 'credit': 0.1645, 'volatility': 0.1705, 'funding and dollar': 0.1924, 'euro area': 0.1822, 'early warning': 0.1336} |

## Log
- `04:04:41` input errors: {}
- `04:04:41` ANFCI 1971-01-08..2026-12-04 n=2918 last=-0.455
- `04:04:41` BAMLC0A0CM 1996-12-31..2026-12-07 n=7815 last=0.96
- `04:04:41` BAMLC0A1CAAA 1996-12-31..2026-12-08 n=7817 last=0.48
- `04:04:41` BAMLC0A4CBBB 1996-12-31..2026-12-08 n=7817 last=1.2
- `04:04:41` BAMLEMCBPIOAS 1998-12-31..2026-12-07 n=7297 last=1.91
- `04:04:41` BAMLEMHBHYCRPIOAS 1998-12-31..2026-12-07 n=7297 last=4.18
- `04:04:41` BAMLH0A0HYM2 1996-12-31..2026-12-08 n=7817 last=3.6
- `04:04:41` BAMLH0A1HYBB 1996-12-31..2026-12-07 n=7816 last=2.17
- `04:04:41` BAMLH0A2HYB 1996-12-31..2026-12-07 n=7816 last=3.99
- `04:04:41` BAMLH0A3HYC 1996-12-31..2026-12-07 n=7816 last=13.64
- `04:04:41` DCPF3M 1997-01-02..2026-12-07 n=6777 last=4.24
- `04:04:41` DFF 1954-07-01..2026-12-07 n=26458 last=3.89
- `04:04:41` DGS10 1962-01-02..2026-12-08 n=16218 last=5.01
- `04:04:41` DTB3 1954-01-04..2026-12-08 n=18224 last=4.26
- `04:04:41` DTWEXB 1995-01-04..2019-12-31 n=6328 last=128.0097
- `04:04:41` DTWEXBGS 2006-01-02..2026-12-04 n=5264 last=124.5892
- `04:04:41` EFFR 2000-07-03..2026-12-08 n=6636 last=3.89
- `04:04:41` GDP 1947-01-01..2026-07-01 n=319 last=33056.203
- `04:04:41` H41RESPPALDKNWW 2002-12-18..2026-05-06 n=1221 last=0.0
- `04:04:41` IOER 2008-10-09..2021-07-28 n=4676 last=0.15
- `04:04:41` IORB 2021-07-29..2026-12-07 n=1958 last=3.9
- `04:04:41` KCFSI 1990-02-01..2026-11-01 n=442 last=-0.6238993799
- `04:04:41` NFCI 1971-01-08..2026-12-04 n=2918 last=-0.422
- `04:04:41` OBFR 2016-03-01..2026-12-08 n=2706 last=3.88
- `04:04:41` RRPONTSYD 2003-02-07..2026-12-09 n=3384 last=0.281
- `04:04:41` SOFR 2018-04-03..2026-12-07 n=2167 last=3.91
- `04:04:41` SOFR99 2018-04-03..2026-12-08 n=2166 last=3.99
- `04:04:41` STLFSI4 1993-12-31..2026-12-04 n=1719 last=-0.4519
- `04:04:41` SWPT 2002-12-18..2026-12-02 n=1251 last=118.0
- `04:04:41` T10Y2Y 1976-06-01..2026-12-08 n=12626 last=0.18
- `04:04:41` TEDRATE 1986-01-02..2022-01-21 n=8853 last=0.09
- `04:04:41` VIXCLS 1990-01-02..2026-12-07 n=9333 last=23.26
- `04:04:41` WALCL 2002-12-18..2026-12-02 n=1251 last=6737773.0
- `04:04:41` WLCFLPCL 2002-12-18..2026-12-02 n=1251 last=9125.0
- `04:04:41` WRESBAL 1984-01-04..2026-12-02 n=2240 last=2905422.0
- `04:04:41` WTREGEN 2002-12-18..2026-12-02 n=1251 last=962700.0
## Engines replayed

- `04:04:45` | reading | from | verdict | own hit | own lead d | own FA/yr | own % in alarm | p90 hit | p90 lead d | p90 FA/yr | p90 % in alarm | AUC episode | AUC early | latest |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
- `04:04:45` | systemic_stress | 2000-01-07 | catches stress, but alarms too often | 6/7 | 84 | 0.71 | 35.00 | 5/7 | 66 | 0.11 | 12.20 | 0.719 | 0.680 | 73.03 |
- `04:04:45` | systemic_stress_frag_pct | 2000-01-07 | catches stress, but alarms too often | 6/7 | 84 | 0.59 | 34.90 | 4/7 | 66 | 0.15 | 9.20 | 0.687 | 0.652 | 65.81 |
- `04:04:45` | eurodollar_stress | 2000-01-07 | leads | 6/7 | 20 | 0.19 | 19.60 | 6/7 | 10 | 0.11 | 6.80 | 0.707 | 0.763 | 66.51 |
- `04:04:45` | credit_stress | 2000-01-07 | catches stress, but alarms too often | 7/7 | 70 | 0.22 | 33.00 | 6/7 | 20 | 0.19 | 14.00 | 0.584 | 0.553 | 50 |
- `04:04:45` | jsi_spine | 2001-12-28 | misses too often | 3/7 | 87 | 0.12 | 11.50 | 5/7 | 87 | 0.00 | 13.30 | 0.714 | 0.624 | 45.35 |
- `04:04:45` | jsi_spine_as_built | 2000-01-07 | misses too often | 4/7 | 87 | 0.15 | 19.50 | 4/7 | 87 | 0.07 | 9.30 | 0.618 | 0.608 | 45.35 |
- `04:04:45` | global_stress | 2000-01-07 | leads | 6/7 | 34 | 0.33 | 20.20 | 5/7 | 3 | 0.19 | 9.00 | 0.710 | 0.680 | 61.34 |
- `04:04:45` | usd_funding | 2016-03-04 | no edge | 1/4 | 87 | 0.56 | 45.30 | 1/4 | 38 | 0.37 | 4.30 | 0.417 | 0.429 | 4.01 |
- `04:04:45` | funding_plumbing | 2000-01-07 | no edge | 1/7 | 80 | 0.26 | 6.80 | 3/7 | 87 | 0.56 | 20.40 | 0.478 | 0.463 | 69.48 |
- `04:04:45` | funding_plumbing_fixed | 2000-01-07 | no edge | 1/7 | 52 | 0.22 | 6.80 | 4/7 | 87 | 0.26 | 29.20 | 0.473 | 0.464 | 68.56 |
- `04:04:45` | bank_stress | 2000-01-07 | no edge | 4/7 | -4 | 0.11 | 25.50 | 2/7 | 87 | 0.07 | 6.00 | 0.385 | 0.536 | 37.92 |
- `04:04:45` | bank_stress_emergency | 2002-12-20 | no edge | 4/7 | -4 | 0.08 | 16.40 | 4/7 | 12 | 0.25 | 16.90 | 0.511 | 0.446 | 3.67 |
- `04:04:45` | crisis_composite | 2000-01-07 | catches stress, but alarms too often | 7/7 | 84 | 0.19 | 33.40 | 4/7 | 87 | 0.04 | 7.50 | 0.717 | 0.645 | 34.21 |
- `04:04:45` | canary_warroom | 2000-01-07 | misses too often | 3/7 | 87 | 0.15 | 12.70 | 4/7 | 87 | 0.04 | 10.80 | 0.660 | 0.650 | 47.00 |
## Official indexes and plain readings

- `04:04:45` | reading | from | verdict | own hit | own lead d | own FA/yr | own % in alarm | p90 hit | p90 lead d | p90 FA/yr | p90 % in alarm | AUC episode | AUC early | latest |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
- `04:04:45` | ofr_fsi | 2000-01-07 | misses too often | -/- | - | - | - | 4/7 | 87 | 0.07 | 9.90 | 0.654 | 0.638 | -1.56 |
- `04:04:45` | ofr_credit | 2000-01-07 | misses too often | -/- | - | - | - | 4/7 | 73 | 0.07 | 7.80 | 0.681 | 0.657 | -0.79 |
- `04:04:45` | ofr_funding | 2000-01-07 | no edge | -/- | - | - | - | 3/7 | 87 | 0.22 | 7.50 | 0.477 | 0.583 | -0.15 |
- `04:04:45` | ofr_volatility | 2000-01-07 | leads | -/- | - | - | - | 5/7 | 73 | 0.15 | 10.20 | 0.643 | 0.583 | 0.04 |
- `04:04:45` | stlfsi4 | 2000-01-07 | misses too often | -/- | - | - | - | 4/7 | 87 | 0.11 | 8.50 | 0.666 | 0.644 | -0.45 |
- `04:04:45` | nfci | 2000-01-07 | misses too often | -/- | - | - | - | 4/7 | 87 | 0.00 | 12.10 | 0.680 | 0.686 | -0.42 |
- `04:04:45` | anfci | 2000-01-07 | misses too often | -/- | - | - | - | 4/7 | 87 | 0.00 | 10.80 | 0.643 | 0.620 | -0.46 |
- `04:04:45` | kcfsi | 2000-01-07 | no edge | -/- | - | - | - | 2/7 | 68 | 0.07 | 9.30 | 0.536 | 0.585 | -0.89 |
- `04:04:45` | ea_ciss | 2000-01-07 | leads | -/- | - | - | - | 5/7 | 73 | 0.04 | 10.80 | 0.749 | 0.643 | 0.03 |
- `04:04:45` | us_ciss | 2000-01-07 | misses too often | -/- | - | - | - | 4/7 | 87 | 0.07 | 10.70 | 0.703 | 0.603 | 0.02 |
- `04:04:45` | vix | 2000-01-07 | catches stress as it happens | -/- | - | - | - | 5/7 | 3 | 0.22 | 9.00 | 0.644 | 0.602 | 23.26 |
- `04:04:45` | hy_oas | 2000-01-07 | misses too often | -/- | - | - | - | 3/7 | 3 | 0.04 | 5.50 | 0.640 | 0.536 | 3.60 |
- `04:04:45` | swap_lines | 2002-12-20 | misses too often | 3/7 | -11 | 0.08 | 15.70 | 3/7 | -11 | 0.08 | 21.60 | 0.570 | 0.426 | 118.00 |
- `04:04:45` | cp_bill | 2000-01-07 | leads | -/- | - | - | - | 5/7 | 87 | 0.15 | 8.60 | 0.636 | 0.612 | -2.00 |
- `04:04:45` | ted | 2000-01-07 | misses too often | -/- | - | - | - | 2/5 | 87 | 0.09 | 7.40 | 0.581 | 0.541 | 0.09 |
- `04:04:45` | dollar_13w | 2000-04-07 | misses too often | -/- | - | - | - | 4/7 | 27 | 0.34 | 9.80 | 0.616 | 0.594 | 5.66 |
## Per episode (own line, else p90 line): hit / lead days / peak percentile

- `04:04:45` | reading | gfc_2008 | euro_2011 | china_2015 | oil_2016 | q4_2018 | covid_2020 | gilt_2022 | banks_2023 |
- `04:04:45` |---|---|---|---|---|---|---|---|---|
- `04:04:45` | systemic_stress | HIT 87 p98 | HIT 84 p98 | HIT 80 p59 | HIT 55 p61 | miss - p47 | HIT 3 p96 | HIT 89 p100 | HIT 87 p94 |
- `04:04:45` | systemic_stress_frag_pct | HIT 87 p98 | HIT 84 p96 | HIT 80 p55 | HIT 55 p56 | miss - p47 | HIT 3 p96 | HIT 89 p100 | HIT 87 p87 |
- `04:04:45` | eurodollar_stress | HIT 80 p95 | miss - p69 | HIT 3 p91 | HIT 20 p86 | HIT -4 p91 | HIT 10 p100 | HIT 89 p95 | HIT 87 p90 |
- `04:04:45` | credit_stress | HIT 87 p100 | HIT 70 p76 | HIT 52 p87 | HIT 90 p100 | HIT 17 p91 | HIT 17 p100 | HIT 89 p98 | HIT -4 p98 |
- `04:04:45` | jsi_spine | HIT 87 p100 | miss - p73 | miss - p66 | miss - p78 | miss - p91 | HIT -4 p99 | HIT 89 p98 | miss - p90 |
- `04:04:45` | jsi_spine_as_built | HIT 87 p100 | miss - p68 | miss - p59 | HIT -1 p78 | miss - p86 | HIT -4 p97 | HIT 89 p98 | miss - p91 |
- `04:04:45` | global_stress | HIT 87 p100 | HIT 0 p98 | HIT 3 p87 | HIT 34 p90 | HIT 59 p95 | HIT 17 p100 | HIT 89 p99 | miss - p78 |
- `04:04:45` | usd_funding | n/a | n/a | n/a | n/a | HIT 87 p97 | miss - p10 | miss - p45 | miss - p51 |
- `04:04:45` | funding_plumbing | miss - p91 | miss - p64 | miss - p62 | miss - p96 | HIT 80 p100 | miss - p84 | miss - p16 | miss - p19 |
- `04:04:45` | funding_plumbing_fixed | miss - p91 | miss - p92 | miss - p66 | miss - p96 | HIT 52 p100 | miss - p82 | miss - p16 | miss - p19 |
- `04:04:45` | bank_stress | HIT 87 p66 | miss - p2 | miss - p18 | miss - p26 | miss - p86 | HIT -4 p100 | HIT -30 p66 | HIT -4 p100 |
- `04:04:45` | bank_stress_emergency | HIT 87 p100 | miss - p64 | miss - p51 | miss - p58 | miss - p70 | HIT -4 p100 | HIT -30 p94 | HIT -4 p100 |
- `04:04:45` | crisis_composite | HIT 87 p100 | HIT 84 p88 | HIT 52 p65 | HIT 90 p88 | HIT 3 p65 | HIT 10 p100 | HIT 89 p99 | HIT 80 p92 |
- `04:04:45` | canary_warroom | HIT 87 p100 | miss - p52 | miss - p56 | miss - p73 | miss - p72 | miss - p100 | HIT 89 p100 | HIT 87 p100 |
- `04:04:45` | ofr_fsi | HIT 87 p100 | miss - p82 | miss - p66 | miss - p78 | miss - p68 | HIT 3 p100 | HIT 89 p98 | HIT 73 p96 |
- `04:04:45` | ofr_credit | HIT 73 p100 | miss - p67 | miss - p51 | miss - p74 | miss - p68 | HIT -4 p100 | HIT 89 p98 | HIT -4 p94 |
- `04:04:45` | ofr_funding | HIT 87 p100 | miss - p79 | miss - p46 | miss - p48 | miss - p19 | HIT -11 p95 | HIT 89 p91 | miss - p89 |
- `04:04:45` | ofr_volatility | HIT 73 p100 | HIT -7 p94 | miss - p81 | miss - p85 | miss - p66 | HIT 3 p100 | HIT 89 p99 | HIT 73 p98 |
- `04:04:45` | stlfsi4 | HIT 87 p100 | miss - p85 | miss - p77 | miss - p85 | miss - p89 | HIT 10 p100 | HIT 89 p96 | HIT -11 p98 |
- `04:04:45` | nfci | HIT 87 p100 | miss - p75 | miss - p60 | miss - p65 | miss - p62 | HIT 3 p100 | HIT 89 p98 | HIT 87 p96 |
- `04:04:45` | anfci | HIT 87 p100 | miss - p74 | miss - p57 | miss - p64 | miss - p60 | HIT 3 p100 | HIT 89 p98 | HIT 87 p96 |
- `04:04:45` | kcfsi | HIT 59 p100 | miss - p49 | miss - p52 | miss - p66 | miss - p68 | miss - p53 | HIT 68 p92 | miss - p88 |
- `04:04:45` | ea_ciss | HIT 87 p100 | HIT -14 p94 | miss - p69 | miss - p73 | miss - p56 | HIT -4 p99 | HIT 89 p100 | HIT 73 p93 |
- `04:04:45` | us_ciss | HIT 87 p100 | miss - p89 | miss - p71 | miss - p78 | miss - p67 | HIT 3 p100 | HIT 89 p98 | HIT 87 p98 |
- `04:04:45` | vix | HIT -4 p100 | HIT -7 p96 | miss - p84 | miss - p87 | HIT 3 p92 | HIT 17 p100 | HIT 89 p96 | miss - p82 |
- `04:04:45` | hy_oas | HIT 3 p100 | miss - p72 | miss - p61 | HIT -1 p90 | miss - p58 | HIT 3 p100 | miss - p88 | miss - p79 |
- `04:04:45` | swap_lines | HIT 87 p100 | miss - p74 | miss - p58 | miss - p58 | miss - p73 | HIT -11 p100 | HIT -30 p92 | miss - p74 |
- `04:04:45` | cp_bill | HIT 87 p100 | miss - p62 | miss - p67 | miss - p77 | HIT 38 p96 | HIT 80 p100 | HIT 89 p98 | HIT 87 p96 |
- `04:04:45` | ted | HIT 87 p100 | miss - p51 | miss - p54 | miss - p70 | miss - p88 | HIT -4 p100 | n/a | n/a |
- `04:04:45` | dollar_13w | HIT 31 p100 | miss - p77 | HIT 10 p92 | HIT 27 p95 | miss - p81 | HIT -4 p100 | HIT 82 p98 | miss - p30 |
## Crisis score

- `04:04:45` part {'channel': 'funding and dollar', 'reading': 'eurodollar_stress', 'label': 'Eurodollar stress', 'weight': 0.1924, 'skill': 0.726, 'auc_episode': 0.707, 'auc_early': 0.763, 'value': 66.51, 'pct': 90.1923076923077, 'as_of': '2026-12-11'}
- `04:04:45` part {'channel': 'euro area', 'reading': 'ea_ciss', 'label': 'ECB euro-area CISS', 'weight': 0.1822, 'skill': 0.714, 'auc_episode': 0.749, 'auc_early': 0.643, 'value': 0.02524, 'pct': 38.07692307692308, 'as_of': '2026-12-11'}
- `04:04:45` part {'channel': 'volatility', 'reading': 'global_stress', 'label': 'Global stress (VIX, credit, rate volatility, S&P 500)', 'weight': 0.1705, 'skill': 0.7, 'auc_episode': 0.71, 'auc_early': 0.68, 'value': 61.34, 'pct': 90.38461538461539, 'as_of': '2026-12-11'}
- `04:04:45` part {'channel': 'credit', 'reading': 'crisis_composite', 'label': 'Crisis composite (2 of 14 inputs)', 'weight': 0.1645, 'skill': 0.693, 'auc_episode': 0.717, 'auc_early': 0.645, 'value': 34.21, 'pct': 38.07692307692308, 'as_of': '2026-12-11'}
- `04:04:45` part {'channel': 'official conditions', 'reading': 'jsi_spine', 'label': 'JustHodl Stress Index spine (point in time)', 'weight': 0.1569, 'skill': 0.684, 'auc_episode': 0.714, 'auc_early': 0.624, 'value': 45.35, 'pct': 56.92307692307692, 'as_of': '2026-12-11'}
- `04:04:45` part {'channel': 'early warning', 'reading': 'canary_warroom', 'label': 'Canary war room record', 'weight': 0.1336, 'skill': 0.657, 'auc_episode': 0.66, 'auc_early': 0.65, 'value': 47.0, 'pct': 69.03846153846153, 'as_of': '2026-12-11'}
- `04:04:45` | crisis_score | 2001-12-28 | misses too often | 4/7 | 87 | 0.04 | 10.10 | 4/7 | 87 | 0.04 | 12.60 | 0.791 | 0.726 | 64.11 |
- `04:04:45` leave out 2008: hit=True lead=87 peak=98.83 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1548, 'credit': 0.1636, 'volatility': 0.1724, 'funding and dollar': 0.1982, 'euro area': 0.1873, 'early warning': 0.1238}
- `04:04:45` leave out 2011 euro crisis: hit=False lead=None peak=78.43 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1747, 'credit': 0.1521, 'volatility': 0.1703, 'funding and dollar': 0.194, 'euro area': 0.1679, 'early warning': 0.141}
- `04:04:45` leave out 2015-16: hit=False lead=None peak=78.12 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1667, 'credit': 0.1548, 'volatility': 0.1667, 'funding and dollar': 0.1808, 'euro area': 0.1781, 'early warning': 0.1529}
- `04:04:45` leave out late 2018: hit=False lead=None peak=72.72 picks={'official conditions': 'nfci', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1601, 'credit': 0.169, 'volatility': 0.1563, 'funding and dollar': 0.1911, 'euro area': 0.1862, 'early warning': 0.1374}
- `04:04:45` leave out March 2020: hit=True lead=-4 peak=99.51 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1541, 'credit': 0.1673, 'volatility': 0.1665, 'funding and dollar': 0.1844, 'euro area': 0.187, 'early warning': 0.1407}
- `04:04:45` leave out 2022 UK gilt: hit=True lead=89 peak=97.42 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1552, 'credit': 0.1713, 'volatility': 0.171, 'funding and dollar': 0.1998, 'euro area': 0.1822, 'early warning': 0.1206}
- `04:04:45` leave out March 2023 banks: hit=True lead=-11 peak=88.64 picks={'official conditions': 'stlfsi4', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1515, 'credit': 0.1731, 'volatility': 0.1835, 'funding and dollar': 0.1968, 'euro area': 0.1844, 'early warning': 0.1107}
## Crisis score history at the episodes

- `04:04:45` gfc_2008: 05-23 74, 06-06 80, 06-20 87, 07-04 88, 07-18 87, 08-01 87, 08-15 86, 08-29 86, 09-12 91, 09-26 96, 10-10 99
- `04:04:45` euro_2011: 04-08 42, 04-22 38, 05-06 45, 05-20 42, 06-03 50, 06-17 56, 07-01 50, 07-15 55, 07-29 61, 08-12 76, 08-26 79
- `04:04:45` china_2015: 05-01 46, 05-15 46, 05-29 46, 06-12 48, 06-26 51, 07-10 63, 07-24 54, 08-07 54, 08-21 64, 09-04 72, 09-18 70
- `04:04:45` oil_2016: 10-16 65, 10-30 55, 11-13 59, 11-27 54, 12-11 62, 12-25 63, 01-08 66, 01-22 74, 02-05 73, 02-19 79, 03-04 68
- `04:04:45` q4_2018: 08-31 31, 09-14 32, 09-28 22, 10-12 44, 10-26 53, 11-09 52, 11-23 59, 12-07 69, 12-21 75, 01-04 78, 01-18 66
- `04:04:45` covid_2020: 11-22 44, 12-06 42, 12-20 31, 01-03 30, 01-17 24, 01-31 32, 02-14 34, 02-28 61, 03-13 85, 03-27 90, 04-10 99
- `04:04:45` gilt_2022: 06-03 94, 06-17 97, 07-01 97, 07-15 95, 07-29 90, 08-12 87, 08-26 88, 09-09 90, 09-23 93, 10-07 97, 10-21 96
- `04:04:45` banks_2023: 11-18 93, 12-02 87, 12-16 85, 12-30 85, 01-13 77, 01-27 72, 02-10 71, 02-24 70, 03-10 69, 03-24 86, 04-07 78
- `04:04:45` last 26 weeks: 2026-06-19 22, 2026-06-26 28, 2026-07-03 27, 2026-07-10 21, 2026-07-17 29, 2026-07-24 32, 2026-07-31 31, 2026-08-07 29, 2026-08-14 18, 2026-08-21 25, 2026-08-28 23, 2026-09-04 18, 2026-09-11 31, 2026-09-18 24, 2026-09-25 28, 2026-10-02 37, 2026-10-09 38, 2026-10-16 39, 2026-10-23 43, 2026-10-30 48, 2026-11-06 55, 2026-11-13 42, 2026-11-20 50, 2026-11-27 62, 2026-12-04 63, 2026-12-11 64
- `04:04:45` funding_plumbing_fixed last 8: [60.69, 72.58, 69.57, 66.66, 67.09, 72.29, 71.11, 68.56]
- `04:04:45` ✅ dry run complete in 32 s; nothing written
