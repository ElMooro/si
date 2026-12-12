# ops 7563 - unemployment worldwide and by state: deployed, and its first reading

**Status:** failure  
**Duration:** 524.6s  
**Finished:** 2026-12-12T04:45:49+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7563_unemployment_first_light.py", line 151, in main
    r.log("europe rows: %d; sources: %s" % (len(doc.get("europe") or []), list((doc.get("sources") or {}).keys())))
                                                                               ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
AttributeError: 'list' object has no attribute 'keys'

```

## Log
## A. what is deployed

- `04:43:08` justhodl-unemployment: code of 2026-12-12T04:42:52; 1024 MB, 600 s
- `04:43:08` ✅ deployed code is the repository's
- `04:43:08` ✅ schedule justhodl-unemployment-daily: cron(40 16 * * ? *) ENABLED
## B. one run by hand

- `04:45:48` ran in 159 s
- `04:45:48` answer: {"ok": true, "data_month": "2026-11", "counts": {"countries": 196, "monthly": 49, "quarterly": 20, "yearly": 127, "states": 52, "us_measures": 60}, "signals": 11, "rising": ["Mexico", "Bulgaria", "Malta", "Poland", "Cyprus", "Germany", "Norway", "Australia", "Dominican Republic", "Switzerland", "Puerto Rico", "Costa Rica"]}
## C. the published reading

- `04:45:49` ✅ a stranger can read data/unemployment.json (173,937 bytes)
- `04:45:49` ✅ a stranger can read data/unemployment/history.json (919,640 bytes)
- `04:45:49` ✅ a stranger can read data/unemployment/world-history.json (838,551 bytes)
- `04:45:49` ✅ United States on top of the world table
- `04:45:49` ✅ then the aggregates: ['G7', 'OECD', 'EU', 'EA']
- `04:45:49` ✅ 191 ranked countries, lowest rate first
- `04:45:49` ✗ every country has its name: ['G7', 'OECD', 'CHI']
- `04:45:49` counts: {"countries": 196, "monthly": 49, "quarterly": 20, "yearly": 127, "states": 52, "us_measures": 60}
- `04:45:49`   USA  United States                 4.0 2026-11  fred     chg12   -0.5 gap  -0.03 Falling     
- `04:45:49`   G7   G7                            4.5 2026-10  oecd     chg12  -0.13 gap   0.02 Steady      
- `04:45:49`   OECD OECD                         5.02 2026-10  oecd     chg12  -0.03 gap   0.04 Steady      
- `04:45:49`   EU   European Union                6.2 2026-10  eurostat chg12    0.2 gap    0.2 Steady      
- `04:45:49`   EA   Euro area                     6.6 2026-10  eurostat chg12    0.3 gap   0.23 Rising      
- `04:45:49`   QAT  Qatar                        0.13 2025     wb       chg12    0.0 gap   None Steady      rank 1
- `04:45:49`   KHM  Cambodia                     0.26 2025     wb       chg12   0.01 gap   None Steady      rank 2
- `04:45:49`   NER  Niger                        0.39 2025     wb       chg12   0.02 gap   None Steady      rank 3
- `04:45:49`   DJI  Djibouti                    26.02 2025     wb       chg12   0.01 gap   None Steady      rank 187
- `04:45:49`   PSE  Palestine                   27.48 2025-Q4  ilo_q    chg12  -1.36 gap   None Falling     rank 188
- `04:45:49`   ZAF  South Africa                31.97 2026-Q2  ilo_q    chg12  -1.06 gap   None Falling     rank 189
- `04:45:49`   SWZ  Eswatini                     34.2 2025     wb       chg12  -0.44 gap   None Falling     rank 190
- `04:45:49`   SDN  Sudan                       60.61 2025     imf      chg12  -0.24 gap   None Steady      rank 191
- `04:45:49`   GRD  Grenada                      3.83 2024-Q1  ilo_q    chg12   None gap   None Steady       STALE
- `04:45:49`   XKX  Kosovo                      10.88 2023     imf      chg12   -1.7 gap   None Falling      STALE
- `04:45:49`   LBN  Lebanon                     11.54 2023     imf      chg12  -0.06 gap   None Steady       STALE
- `04:45:49`   SSD  South Sudan                 12.37 2023     wb       chg12   -0.1 gap   None Steady       STALE
- `04:45:49` ✅ 52 states, lowest rate first
- `04:45:49` ✅ states carry the 12-month change
- `04:45:49` states top: [('SD', 2.0, -0.15, 0.0), ('ND', 2.2, -0.4, 0.0), ('NH', 2.5, -0.7, -0.1), ('VT', 2.6, -0.05, 0.0)]
- `04:45:49` states bottom: [('MI', 5.0, 0.05, 0.1), ('CT', 5.1, 0.85, 0.95), ('DC', 5.4, -1.25, -0.17), ('PR', 6.1, 0.4, 0.53)]
- `04:45:49` Sahm alert states: ['HI', 'AL', 'OK', 'MN', 'NM', 'AZ', 'CT', 'PR']
- `04:45:49` ✅ focus economies: ['HKG', 'CHL', 'PER', 'KOR']
- `04:45:49`   HKG: [["SAUR", 3.8, "2026-10"], ["UR", 4.0, "2026-10"], ["UDR", 2.0, "2026-10"], ["LFPR", 56.5, "2026-10"], ["UR_15-19", 13.7, "2026-10"], ["UR_20-29", 8.7, "2026-10"], ["UR_50-59", 3.8, "2026-10"]]
- `04:45:49`   CHL: [["total", 9.86, "2026-09"], ["youth", 25.59, "2026-09"], ["ilo_m", 10.07, "2026-08"]]
- `04:45:49`   PER: [["PN38063GM", 4.36, "2026-10"], ["PN38064GM", 3.56, "2026-10"], ["PN38065GM", 5.29, "2026-10"], ["PN38066GM", 10.62, "2026-10"], ["PN38067GM", 4.02, "2026-10"], ["PN38068GM", 3.01, "2026-10"], ["PN38061GM", 3991.7, "2026-10"], ["PN38062GM", 2082.9, "2026-10"]]
- `04:45:49`   KOR: [["total", 2.5, "2026-10"], ["youth", 5.64, "2026-10"], ["ilo_m", 2.01, "2026-10"]]
- `04:45:49` ✅ US headline: {"rate": {"period": "2026-11", "freq": "M", "value": 4.0, "first": "1990-01", "chg_1": -0.1, "chg_12m": -0.5, "sahm_gap": -0.03, "low_10y": 3.4, "high_10y": 14.8}, "trend": "Falling", "sahm_realtime": {"month": "2026-11", "value": -0.03}, "openings_per_unemployed": {"month": "2026-10", "value": 1.09}}
- `04:45:49` US measures: 56 in 8 groups
