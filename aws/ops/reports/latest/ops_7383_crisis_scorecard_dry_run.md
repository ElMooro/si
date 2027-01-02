# Crisis scorecard dry run (nothing published)

**Status:** success  
**Duration:** 69.1s  
**Finished:** 2026-12-11T04:00:11+00:00  

## Data

| as_of | band | build_s | canary_months | ciss | fred | gather_s | ofr | score | spx_days | weights |
|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  | 653 | 27 | 36 | 66.2 | 6 |  | 9353 |  |
|  |  | 2.4 |  |  |  |  |  |  |  |  |
| 2026-12-11 | WATCH |  |  |  |  |  |  | 55.88 |  | {'official conditions': 0.1569, 'credit': 0.1645, 'volatility': 0.1705, 'funding and dollar': 0.1924, 'euro area': 0.1822, 'early warning': 0.1336} |

## Log
- `04:00:09` input errors: {}
- `04:00:09` ANFCI 1971-01-08..2026-12-04 n=2918
- `04:00:09` BAMLC0A0CM 1996-12-31..2026-12-07 n=7815
- `04:00:09` BAMLC0A1CAAA 1996-12-31..2026-12-08 n=7817
- `04:00:09` BAMLC0A4CBBB 1996-12-31..2026-12-08 n=7817
- `04:00:09` BAMLEMCBPIOAS 1998-12-31..2026-12-07 n=7297
- `04:00:09` BAMLEMHBHYCRPIOAS 1998-12-31..2026-12-07 n=7297
- `04:00:09` BAMLH0A0HYM2 1996-12-31..2026-12-08 n=7817
- `04:00:09` BAMLH0A1HYBB 1996-12-31..2026-12-07 n=7816
- `04:00:09` BAMLH0A2HYB 1996-12-31..2026-12-07 n=7816
- `04:00:09` BAMLH0A3HYC 1996-12-31..2026-12-07 n=7816
- `04:00:09` DCPF3M 1997-01-02..2026-12-07 n=6777
- `04:00:09` DFF 1954-07-01..2026-12-07 n=26458
- `04:00:09` DGS10 1962-01-02..2026-12-08 n=16218
- `04:00:09` DTB3 1954-01-04..2026-12-08 n=18224
- `04:00:09` DTWEXB 1995-01-04..2019-12-31 n=6328
- `04:00:09` DTWEXBGS 2006-01-02..2026-12-04 n=5264
- `04:00:09` EFFR 2000-07-03..2026-12-08 n=6636
- `04:00:09` GDP 1947-01-01..2026-07-01 n=319
- `04:00:09` H41RESPPALDKNWW 2002-12-18..2026-05-06 n=1221
- `04:00:09` IOER 2008-10-09..2021-07-28 n=4676
- `04:00:09` IORB 2021-07-29..2026-12-07 n=1958
- `04:00:09` KCFSI 1990-02-01..2026-11-01 n=442
- `04:00:09` NFCI 1971-01-08..2026-12-04 n=2918
- `04:00:09` OBFR 2016-03-01..2026-12-08 n=2706
- `04:00:09` RRPONTSYD 2003-02-07..2026-12-09 n=3384
- `04:00:09` SOFR 2018-04-03..2026-12-07 n=2167
- `04:00:09` SOFR99 2018-04-03..2026-12-08 n=2166
- `04:00:09` STLFSI4 1993-12-31..2026-12-04 n=1719
- `04:00:09` SWPT 2002-12-18..2026-12-02 n=1251
- `04:00:09` T10Y2Y 1976-06-01..2026-12-08 n=12626
- `04:00:09` TEDRATE 1986-01-02..2022-01-21 n=8853
- `04:00:09` VIXCLS 1990-01-02..2026-12-07 n=9333
- `04:00:09` WALCL 2002-12-18..2026-12-02 n=1251
- `04:00:09` WLCFLPCL 2002-12-18..2026-12-02 n=1251
- `04:00:09` WRESBAL 1984-01-04..2026-12-02 n=2240
- `04:00:09` WTREGEN 2002-12-18..2026-12-02 n=1251
## Engines replayed

- `04:00:11` | reading | from | verdict | own hit | own lead d | own FA/yr | p90 hit | p90 lead d | p90 FA/yr | AUC episode | AUC early | latest |
|---|---|---|---|---|---|---|---|---|---|---|---|
- `04:00:11` | systemic_stress | 2000-01-07 | catches stress, with false alarms | 6/7 | 133 | 0.71 | 4/7 | 66 | 0.07 | 0.719 | 0.680 | 73.03 |
- `04:00:11` | eurodollar_stress | 2000-01-07 | leads | 6/7 | 20 | 0.19 | 2/7 | 3 | 0.04 | 0.707 | 0.763 | 66.51 |
- `04:00:11` | credit_stress | 2000-01-07 | misses too often | 7/7 | 70 | 0.22 | 3/7 | 20 | 0.11 | 0.584 | 0.553 | 50 |
- `04:00:11` | jsi_spine | 2001-12-28 | misses too often | 3/7 | 103 | 0.12 | 1/7 | 360 | 0.00 | 0.714 | 0.624 | 45.35 |
- `04:00:11` | jsi_spine_as_built | 2000-01-07 | misses too often | 4/7 | 103 | 0.15 | 1/7 | 59 | 0.04 | 0.618 | 0.608 | 45.35 |
- `04:00:11` | global_stress | 2000-01-07 | leads | 6/7 | 34 | 0.33 | 5/7 | 3 | 0.11 | 0.710 | 0.680 | 61.34 |
- `04:00:11` | usd_funding | 2016-03-04 | no edge | 1/4 | 360 | 0.56 | 1/4 | 38 | 0.37 | 0.417 | 0.429 | 4.01 |
- `04:00:11` | funding_plumbing | 2000-01-07 | no edge | 1/7 | 80 | 0.26 | 3/7 | 94 | 0.63 | 0.478 | 0.463 | 69.48 |
- `04:00:11` | funding_plumbing_fixed | 2000-01-07 | no edge | 1/7 | 52 | 0.22 | 4/7 | 318 | 0.33 | 0.473 | 0.464 | 68.56 |
- `04:00:11` | bank_stress | 2000-01-07 | no edge | 4/7 | -4 | 0.11 | 0/7 | - | 0.04 | 0.385 | 0.536 | 37.92 |
- `04:00:11` | crisis_composite | 2000-01-07 | leads | 7/7 | 194 | 0.19 | 4/7 | 87 | 0.04 | 0.717 | 0.645 | 34.21 |
- `04:00:11` | canary_warroom | 2000-01-07 | misses too often | 3/7 | 192 | 0.15 | 3/7 | 164 | 0.04 | 0.660 | 0.650 | 47.00 |
## Official indexes and plain readings

- `04:00:11` | reading | from | verdict | own hit | own lead d | own FA/yr | p90 hit | p90 lead d | p90 FA/yr | AUC episode | AUC early | latest |
|---|---|---|---|---|---|---|---|---|---|---|---|
- `04:00:11` | ofr_fsi | 2000-01-07 | misses too often | -/- | - | - | 2/7 | 255 | 0.04 | 0.654 | 0.638 | -1.56 |
- `04:00:11` | ofr_credit | 2000-01-07 | misses too often | -/- | - | - | 1/7 | 73 | 0.07 | 0.681 | 0.657 | -0.79 |
- `04:00:11` | ofr_funding | 2000-01-07 | no edge | -/- | - | - | 1/7 | 360 | 0.00 | 0.477 | 0.583 | -0.15 |
- `04:00:11` | ofr_volatility | 2000-01-07 | misses too often | -/- | - | - | 5/7 | 3 | 0.11 | 0.643 | 0.583 | 0.04 |
- `04:00:11` | stlfsi4 | 2000-01-07 | misses too often | -/- | - | - | 3/7 | 3 | 0.04 | 0.666 | 0.644 | -0.45 |
- `04:00:11` | nfci | 2000-01-07 | misses too often | -/- | - | - | 2/7 | 360 | 0.00 | 0.680 | 0.686 | -0.42 |
- `04:00:11` | anfci | 2000-01-07 | misses too often | -/- | - | - | 2/7 | 360 | 0.00 | 0.643 | 0.620 | -0.46 |
- `04:00:11` | kcfsi | 2000-01-07 | no edge | -/- | - | - | 1/7 | 59 | 0.04 | 0.536 | 0.585 | -0.89 |
- `04:00:11` | ea_ciss | 2000-01-07 | misses too often | -/- | - | - | 4/7 | 94 | 0.07 | 0.749 | 0.643 | 0.03 |
- `04:00:11` | us_ciss | 2000-01-07 | misses too often | -/- | - | - | 4/7 | -4 | 0.04 | 0.703 | 0.603 | 0.02 |
- `04:00:11` | vix | 2000-01-07 | misses too often | -/- | - | - | 5/7 | -4 | 0.19 | 0.644 | 0.602 | 23.26 |
- `04:00:11` | hy_oas | 2000-01-07 | misses too often | -/- | - | - | 2/7 | 3 | 0.04 | 0.640 | 0.536 | 3.60 |
- `04:00:11` | swap_lines | 2002-12-20 | misses too often | 3/7 | -11 | 0.08 | 2/7 | 360 | 0.08 | 0.570 | 0.426 | 118.00 |
- `04:00:11` | cp_bill | 2000-01-07 | misses too often | -/- | - | - | 3/7 | 87 | 0.15 | 0.636 | 0.612 | -2.00 |
- `04:00:11` | ted | 2000-01-07 | misses too often | -/- | - | - | 2/5 | 87 | 0.09 | 0.581 | 0.541 | 0.09 |
- `04:00:11` | dollar_13w | 2000-04-07 | misses too often | -/- | - | - | 4/7 | 31 | 0.37 | 0.616 | 0.594 | 5.66 |
## Per episode (own line, else p90 line): hit / lead days / peak percentile

- `04:00:11` | reading | gfc_2008 | euro_2011 | china_2015 | oil_2016 | q4_2018 | covid_2020 | gilt_2022 | banks_2023 |
- `04:00:11` |---|---|---|---|---|---|---|---|---|
- `04:00:11` | systemic_stress | HIT 360 p98 | HIT 133 p98 | HIT 122 p71 | HIT 55 p73 | miss - p56 | HIT 3 p96 | HIT 194 p100 | HIT 360 p83 |
- `04:00:11` | eurodollar_stress | HIT 80 p95 | miss - p66 | HIT 3 p84 | HIT 20 p80 | HIT -4 p82 | HIT 10 p95 | HIT 145 p84 | HIT 87 p78 |
- `04:00:11` | credit_stress | HIT 255 p100 | HIT 70 p75 | HIT 52 p81 | HIT 139 p100 | HIT 17 p84 | HIT 17 p100 | HIT 103 p86 | HIT -4 p87 |
- `04:00:11` | jsi_spine | HIT 360 p100 | miss - p73 | miss - p72 | miss - p82 | miss - p85 | HIT -4 p88 | HIT 103 p90 | miss - p83 |
- `04:00:11` | jsi_spine_as_built | HIT 311 p100 | miss - p60 | miss - p52 | HIT -1 p72 | miss - p71 | HIT -4 p80 | HIT 103 p83 | miss - p74 |
- `04:00:11` | global_stress | HIT 94 p100 | HIT 0 p98 | HIT 3 p86 | HIT 34 p90 | HIT 59 p91 | HIT 17 p100 | HIT 243 p96 | miss - p71 |
- `04:00:11` | usd_funding | n/a | n/a | n/a | n/a | HIT 360 p97 | miss - p10 | miss - p45 | miss - p51 |
- `04:00:11` | funding_plumbing | miss - p91 | miss - p69 | miss - p60 | miss - p94 | HIT 80 p100 | miss - p88 | miss - p7 | miss - p8 |
- `04:00:11` | funding_plumbing_fixed | miss - p91 | miss - p93 | miss - p62 | miss - p95 | HIT 52 p100 | miss - p88 | miss - p7 | miss - p8 |
- `04:00:11` | bank_stress | HIT 164 p66 | miss - p2 | miss - p11 | miss - p16 | miss - p72 | HIT -4 p82 | HIT -30 p29 | HIT -4 p81 |
- `04:00:11` | crisis_composite | HIT 255 p100 | HIT 98 p89 | HIT 52 p68 | HIT 223 p93 | HIT 3 p65 | HIT 10 p100 | HIT 194 p94 | HIT 360 p78 |
- `04:00:11` | canary_warroom | HIT 227 p100 | miss - p44 | miss - p50 | miss - p71 | miss - p61 | miss - p88 | HIT 89 p91 | HIT 192 p91 |
- `04:00:11` | ofr_fsi | HIT 255 p100 | miss - p84 | miss - p57 | miss - p74 | miss - p57 | HIT -4 p97 | miss - p82 | miss - p76 |
- `04:00:11` | ofr_credit | HIT 73 p100 | miss - p59 | miss - p48 | miss - p65 | miss - p60 | miss - p86 | miss - p76 | miss - p70 |
- `04:00:11` | ofr_funding | HIT 360 p100 | miss - p78 | miss - p33 | miss - p39 | miss - p21 | miss - p86 | miss - p55 | miss - p54 |
- `04:00:11` | ofr_volatility | HIT 94 p100 | HIT -7 p94 | miss - p82 | miss - p89 | miss - p53 | HIT 3 p99 | HIT 103 p97 | HIT -4 p96 |
- `04:00:11` | stlfsi4 | HIT 94 p100 | miss - p87 | miss - p79 | miss - p90 | miss - p81 | HIT 3 p99 | miss - p82 | HIT -11 p91 |
- `04:00:11` | nfci | HIT 360 p100 | miss - p74 | miss - p63 | miss - p71 | miss - p62 | HIT -11 p91 | miss - p85 | miss - p83 |
- `04:00:11` | anfci | HIT 360 p100 | miss - p69 | miss - p62 | miss - p70 | miss - p61 | HIT -18 p90 | miss - p83 | miss - p81 |
- `04:00:11` | kcfsi | HIT 59 p100 | miss - p42 | miss - p46 | miss - p59 | miss - p58 | miss - p44 | miss - p64 | miss - p62 |
- `04:00:11` | ea_ciss | HIT 94 p100 | HIT -7 p95 | miss - p79 | miss - p83 | miss - p64 | HIT -4 p97 | HIT 103 p98 | miss - p86 |
- `04:00:11` | us_ciss | HIT 87 p100 | HIT -21 p90 | miss - p79 | miss - p86 | miss - p66 | HIT -4 p99 | miss - p88 | HIT -18 p91 |
- `04:00:11` | vix | HIT -4 p100 | HIT -7 p96 | miss - p81 | miss - p86 | HIT -4 p90 | HIT 17 p100 | HIT -2 p92 | miss - p72 |
- `04:00:11` | hy_oas | HIT 3 p100 | miss - p68 | miss - p54 | miss - p89 | miss - p53 | HIT -4 p94 | miss - p64 | miss - p55 |
- `04:00:11` | swap_lines | HIT 164 p100 | miss - p74 | miss - p67 | miss - p68 | miss - p77 | HIT -11 p98 | HIT -30 p82 | miss - p68 |
- `04:00:11` | cp_bill | HIT 87 p100 | miss - p56 | miss - p68 | miss - p79 | miss - p87 | HIT 3 p100 | HIT 103 p92 | miss - p89 |
- `04:00:11` | ted | HIT 87 p100 | miss - p46 | miss - p57 | miss - p71 | miss - p74 | HIT -4 p96 | n/a | n/a |
- `04:00:11` | dollar_13w | HIT 31 p100 | miss - p71 | HIT 17 p95 | HIT 34 p97 | miss - p86 | HIT -4 p99 | HIT 103 p98 | miss - p39 |
## Crisis score

- `04:00:11` part {'channel': 'funding and dollar', 'reading': 'eurodollar_stress', 'label': 'Eurodollar stress', 'weight': 0.1924, 'skill': 0.726, 'auc_episode': 0.707, 'auc_early': 0.763, 'value': 66.51, 'pct': 76.88477951635846, 'as_of': '2026-12-11'}
- `04:00:11` part {'channel': 'euro area', 'reading': 'ea_ciss', 'label': 'ECB euro-area CISS', 'weight': 0.1822, 'skill': 0.714, 'auc_episode': 0.749, 'auc_early': 0.643, 'value': 0.02524, 'pct': 26.173541963015648, 'as_of': '2026-12-11'}
- `04:00:11` part {'channel': 'volatility', 'reading': 'global_stress', 'label': 'Global stress (VIX, credit, rate volatility, S&P 500)', 'weight': 0.1705, 'skill': 0.7, 'auc_episode': 0.71, 'auc_early': 0.68, 'value': 61.34, 'pct': 84.92176386913229, 'as_of': '2026-12-11'}
- `04:00:11` part {'channel': 'credit', 'reading': 'crisis_composite', 'label': 'Crisis composite (2 of 14 inputs)', 'weight': 0.1645, 'skill': 0.693, 'auc_episode': 0.717, 'auc_early': 0.645, 'value': 34.21, 'pct': 25.675675675675677, 'as_of': '2026-12-11'}
- `04:00:11` part {'channel': 'official conditions', 'reading': 'jsi_spine', 'label': 'JustHodl Stress Index spine (point in time)', 'weight': 0.1569, 'skill': 0.684, 'auc_episode': 0.714, 'auc_early': 0.624, 'value': 45.35, 'pct': 64.00613967766692, 'as_of': '2026-12-11'}
- `04:00:11` part {'channel': 'early warning', 'reading': 'canary_warroom', 'label': 'Canary war room record', 'weight': 0.1336, 'skill': 0.657, 'auc_episode': 0.66, 'auc_early': 0.65, 'value': 47.0, 'pct': 56.75675675675676, 'as_of': '2026-12-11'}
- `04:00:11` | crisis_score | 2001-12-28 | misses too often | 3/7 | 94 | 0.00 | 3/7 | 145 | 0.00 | 0.792 | 0.730 | 55.88 |
- `04:00:11` leave out 2008: hit=True lead=94 peak=98.83 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1548, 'credit': 0.1636, 'volatility': 0.1724, 'funding and dollar': 0.1982, 'euro area': 0.1873, 'early warning': 0.1238}
- `04:00:11` leave out 2011 euro crisis: hit=False lead=None peak=77.19 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1747, 'credit': 0.1521, 'volatility': 0.1703, 'funding and dollar': 0.194, 'euro area': 0.1679, 'early warning': 0.141}
- `04:00:11` leave out 2015-16: hit=False lead=None peak=78.88 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1667, 'credit': 0.1548, 'volatility': 0.1667, 'funding and dollar': 0.1808, 'euro area': 0.1781, 'early warning': 0.1529}
- `04:00:11` leave out late 2018: hit=False lead=None peak=70.07 picks={'official conditions': 'nfci', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1601, 'credit': 0.169, 'volatility': 0.1563, 'funding and dollar': 0.1911, 'euro area': 0.1862, 'early warning': 0.1374}
- `04:00:11` leave out March 2020: hit=True lead=-4 peak=93.98 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1541, 'credit': 0.1673, 'volatility': 0.1665, 'funding and dollar': 0.1844, 'euro area': 0.187, 'early warning': 0.1407}
- `04:00:11` leave out 2022 UK gilt: hit=True lead=103 peak=90.08 picks={'official conditions': 'jsi_spine', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1552, 'credit': 0.1713, 'volatility': 0.171, 'funding and dollar': 0.1998, 'euro area': 0.1822, 'early warning': 0.1206}
- `04:00:11` leave out March 2023 banks: hit=False lead=None peak=78.95 picks={'official conditions': 'stlfsi4', 'credit': 'crisis_composite', 'volatility': 'global_stress', 'funding and dollar': 'eurodollar_stress', 'euro area': 'ea_ciss', 'early warning': 'canary_warroom'} weights={'official conditions': 0.1515, 'credit': 0.1731, 'volatility': 0.1835, 'funding and dollar': 0.1968, 'euro area': 0.1844, 'early warning': 0.1107}
## Crisis score history at the episodes

- `04:00:11` gfc_2008: 05-23 74, 06-06 80, 06-20 87, 07-04 88, 07-18 87, 08-01 87, 08-15 86, 08-29 86, 09-12 91, 09-26 96, 10-10 99
- `04:00:11` euro_2011: 04-08 40, 04-22 35, 05-06 42, 05-20 40, 06-03 48, 06-17 53, 07-01 48, 07-15 52, 07-29 59, 08-12 75, 08-26 78
- `04:00:11` china_2015: 05-01 45, 05-15 45, 05-29 45, 06-12 48, 06-26 51, 07-10 63, 07-24 56, 08-07 54, 08-21 63, 09-04 72, 09-18 70
- `04:00:11` oil_2016: 10-16 67, 10-30 57, 11-13 61, 11-27 56, 12-11 64, 12-25 65, 01-08 67, 01-22 76, 02-05 75, 02-19 79, 03-04 71
- `04:00:11` q4_2018: 08-31 33, 09-14 34, 09-28 26, 10-12 43, 10-26 54, 11-09 52, 11-23 58, 12-07 65, 12-21 72, 01-04 74, 01-18 63
- `04:00:11` covid_2020: 11-22 41, 12-06 38, 12-20 31, 01-03 30, 01-17 24, 01-31 31, 02-14 33, 02-28 55, 03-13 81, 03-27 87, 04-10 92
- `04:00:11` gilt_2022: 06-03 83, 06-17 89, 07-01 90, 07-15 85, 07-29 78, 08-12 75, 08-26 76, 09-09 78, 09-23 83, 10-07 89, 10-21 88
- `04:00:11` banks_2023: 11-18 83, 12-02 76, 12-16 74, 12-30 74, 01-13 67, 01-27 62, 02-10 61, 02-24 60, 03-10 60, 03-24 77, 04-07 69
- `04:00:11` last 26 weeks: 2026-06-19 25, 2026-06-26 29, 2026-07-03 27, 2026-07-10 23, 2026-07-17 30, 2026-07-24 31, 2026-07-31 30, 2026-08-07 27, 2026-08-14 21, 2026-08-21 26, 2026-08-28 24, 2026-09-04 21, 2026-09-11 31, 2026-09-18 25, 2026-09-25 29, 2026-10-02 34, 2026-10-09 34, 2026-10-16 35, 2026-10-23 39, 2026-10-30 42, 2026-11-06 49, 2026-11-13 39, 2026-11-20 46, 2026-11-27 55, 2026-12-04 55, 2026-12-11 56
- `04:00:11` ✅ dry run complete in 69 s; nothing written
