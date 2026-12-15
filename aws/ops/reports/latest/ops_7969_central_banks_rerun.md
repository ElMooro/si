# ops 7969 - central bank monitor 1.0.1 rerun

**Status:** failure  
**Duration:** 13.1s  
**Finished:** 2026-12-15T05:06:18+00:00  

## Data

| status |
|---|
| RED |

## Log
## deployed

- `05:06:06` code of 2026-12-15T05:05:13; 1024 MB, 600 s
- `05:06:06` ✅ deployed code is the repository's
- `05:06:06` ✅ schedule justhodl-central-banks-daily: cron(12 7 * * ? *)
## run by hand

- `05:06:17` ✅ run in 12 s: {"ok": true, "banks": 38, "as_of": "2026-12-10", "status": {"policy": "live", "cpi": "live"}, "seconds": 11.3}
- `05:06:18` ✅ data/central-banks.json public (35949 bytes)
- `05:06:18` ✅ history public
- `05:06:18` state: {"engine": "justhodl-central-banks", "version": "1.0.1", "ran": "2026-12-15T05:06:17+00:00", "seconds": 11.3, "status": {"policy": "live", "cpi": "live"}, "banks": 38, "as_of": "2026-12-10"}
- `05:06:18` ✅ BIS read live: {'policy': 'live', 'cpi': 'live'}
- `05:06:18` ✅ 38 banks on the board, as of 2026-12-10
- `05:06:18` ✅ Federal Reserve first
- `05:06:18` summary: {'banks': 38, 'lower_than_a_year_ago': 11, 'higher_than_a_year_ago': 18, 'same_as_a_year_ago': 9, 'month': '2026-12', 'weighted_rate': 5.06, 'median_rate': 4.25, 'median_real_rate': 0.9, 'real_month': '2026-10', 'negative_real': 12, 'with_real': 38}
- `05:06:18` stale: [{'area': 'HR', 'country': 'Croatia', 'bank': 'Croatian National Bank', 'last': '2022-07-18', 'rate': 0.0, 'why': 'joined the euro in January 2023'}, {'area': 'AR', 'country': 'Argentina', 'bank': 'Central Bank of Argentina', 'last': '2025-07-10', 'rate': 29.0, 'why': 'no figure from the BIS since then'}]
- `05:06:18` notes: ['For the Federal Reserve the BIS records the middle of its target range (4.125%).', 'A move is any change in the rate the bank sets. Banks whose BIS series is a market rate that moves most days are marked and their moves are not counted.', "A month counts as a hike when the rate ended it at least 0.04 points higher than the month before, and as a cut when it ended at least 0.04 points lower. Years in which a bank's BIS series changed more than 24 times are left out of these counts, since the series was then a market rate.", "The real rate is the policy rate minus the change in consumer prices from a year before, from the latest BIS month; the forward real rate takes off the IMF's inflation forecast for 2027 instead.", 'The weighted world rate weighs each bank by the size of its economy today (IMF, purchasing power); before 1999 the euro countries count one by one. Countries with very high inflation, such as Turkey and Argentina, pull the average up, so the median is shown beside it.']
- `05:06:18`   US United States   4.125    2026-12-10 lm {'date': '2026-12-10', 'from': 3.875, 'to': 4.125, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-09-17'} 3m 50 12m 25 mv 2/1 ago 3.875 range 0.125..6.5 cpi 3.7 (2026-09) real 0.39 imf 2.8 fwd 1.33 market False ppp 32642.0
- `05:06:18`   CN China           3.0      2026-12-10 lm {'date': '2025-05-20', 'from': 3.1, 'to': 3.0, 'bp': -10} run {'dir': 'cut', 'count': 21, 'since': '2012-06-08'} 3m 0 12m 0 mv 0/0 ago 3.0 range 3.0..12.06 cpi 0.7 (2026-10) real 2.3 imf 1.4 fwd 1.6 market False ppp 44555.0
- `05:06:18`   XM Euro area       2.5      2026-12-10 lm {'date': '2026-09-16', 'from': 2.25, 'to': 2.5, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-06-17'} 3m 25 12m 50 mv 2/0 ago 2.0 range 0.0..4.75 cpi 4.0 (2026-10) real -1.53 imf 2.8 fwd -0.3 market False ppp 25220.0
- `05:06:18`   IN India           5.5      2026-10-19 lm {'date': '2026-10-07', 'from': 5.25, 'to': 5.5, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-10-07'} 3m 25 12m 0 mv 1/1 ago 5.5 range 4.0..12.0 cpi 5.5 (2026-09) real -0.04 imf 4.4 fwd 1.1 market False ppp 19193.0
- `05:06:18`   RU Russia          14.0     2026-12-10 lm {'date': '2026-07-27', 'from': 14.25, 'to': 14.0, 'bp': -25} run {'dir': 'cut', 'count': 10, 'since': '2025-06-09'} 3m 0 12m -250 mv 0/6 ago 16.5 range 4.25..160.0 cpi 6.4 (2026-09) real 7.64 imf 4.8 fwd 9.2 market False ppp 7543.0
- `05:06:18`   JP Japan           1.25     2026-12-10 lm {'date': '2026-09-24', 'from': 1.0, 'to': 1.25, 'bp': 25} run {'dir': 'hike', 'count': 6, 'since': '2024-03-21'} 3m 25 12m 75 mv 3/0 ago 0.5 range -0.1..1.25 cpi 2.1 (2026-09) real -0.85 imf 2.6 fwd -1.35 market False ppp 7324.0
- `05:06:18`   ID Indonesia       6.0      2026-12-09 lm {'date': '2026-11-18', 'from': 5.75, 'to': 6.0, 'bp': 25} run {'dir': 'hike', 'count': 4, 'since': '2026-05-20'} 3m 25 12m 125 mv 4/0 ago 4.75 range 3.5..12.75 cpi 3.2 (2026-10) real 2.77 imf 2.8 fwd 3.2 market False ppp 5483.0
- `05:06:18`   BR Brazil          13.75    2026-12-10 lm {'date': '2026-09-17', 'from': 14.0, 'to': 13.75, 'bp': -25} run {'dir': 'cut', 'count': 5, 'since': '2026-03-19'} 3m -25 12m -125 mv 0/5 ago 15.0 range 2.0..46.02 cpi 4.6 (2026-10) real 9.12 imf 4.1 fwd 9.65 market False ppp 5267.0
- `05:06:18`   GB United Kingdom  4.0      2026-12-09 lm {'date': '2026-11-05', 'from': 3.75, 'to': 4.0, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-11-05'} 3m 25 12m 0 mv 1/1 ago 4.0 range 0.1..7.5 cpi 3.6 (2026-10) real 0.35 imf 2.8 fwd 1.2 market False ppp 4783.0
- `05:06:18`   TR Turkey          36.0     2026-12-04 lm {'date': '2026-10-23', 'from': 37.0, 'to': 36.0, 'bp': -100} run {'dir': 'cut', 'count': 6, 'since': '2025-07-25'} 3m -100 12m -350 mv 0/3 ago 39.5 range 4.5..57.0 cpi 29.8 (2026-10) real 6.23 imf 26.5 fwd 9.5 market False ppp 4026.0
- `05:06:18`   KR South Korea     3.25     2026-12-07 lm {'date': '2026-11-26', 'from': 3.0, 'to': 3.25, 'bp': 25} run {'dir': 'hike', 'count': 3, 'since': '2026-07-16'} 3m 25 12m 75 mv 3/0 ago 2.5 range 0.5..5.25 cpi 2.8 (2026-10) real 0.43 imf 2.3 fwd 0.95 market False ppp 3626.0
- `05:06:18`   MX Mexico          6.25     2026-12-10 lm {'date': '2026-11-06', 'from': 6.5, 'to': 6.25, 'bp': -25} run {'dir': 'cut', 'count': 16, 'since': '2024-03-22'} 3m -25 12m -100 mv 0/4 ago 7.25 range 3.0..36.41 cpi 3.8 (2026-10) real 2.5 imf 3.6 fwd 2.65 market False ppp 3594.0
- `05:06:18`   CA Canada          2.5      2026-12-08 lm {'date': '2026-10-29', 'from': 2.25, 'to': 2.5, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-10-29'} 3m 25 12m 25 mv 1/0 ago 2.25 range 0.25..5.78 cpi 3.1 (2026-10) real -0.59 imf 2.4 fwd 0.1 market False ppp 2916.0
- `05:06:18`   SA Saudi Arabia    4.5      2026-11-30 lm {'date': '2026-09-16', 'from': 4.25, 'to': 4.5, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-09-16'} 3m 25 12m 0 mv 1/1 ago 4.5 range 1.0..7.0 cpi 1.7 (2026-10) real 2.8 imf 2.2 fwd 2.3 market False ppp 2729.0
- `05:06:18`   PL Poland          3.75     2026-12-10 lm {'date': '2026-03-05', 'from': 4.0, 'to': 3.75, 'bp': -25} run {'dir': 'cut', 'count': 9, 'since': '2023-09-07'} 3m 0 12m -25 mv 0/1 ago 4.0 range 0.1..28.0 cpi 3.4 (2026-10) real 0.31 imf 2.8 fwd 0.95 market False ppp 2182.0
- `05:06:18`   AU Australia       4.85     2026-12-03 lm {'date': '2026-11-04', 'from': 4.6, 'to': 4.85, 'bp': 25} run {'dir': 'hike', 'count': 5, 'since': '2026-02-04'} 3m 50 12m 125 mv 5/0 ago 3.6 range 0.1..7.5 cpi 3.9 (2026-09) real 0.93 imf 3.1 fwd 1.75 market False ppp 2107.0
- `05:06:18`   TH Thailand        1.0      2026-12-03 lm {'date': '2026-02-25', 'from': 1.25, 'to': 1.0, 'bp': -25} run {'dir': 'cut', 'count': 6, 'since': '2024-10-16'} 3m 0 12m -50 mv 0/2 ago 1.5 range 0.5..5.0 cpi 3.9 (2026-10) real -2.9 imf 1.7 fwd -0.7 market False ppp 1984.0
- `05:06:18`   MY Malaysia        2.75     2026-12-10 lm {'date': '2025-07-09', 'from': 3.0, 'to': 2.75, 'bp': -25} run {'dir': 'cut', 'count': 1, 'since': '2025-07-09'} 3m 0 12m 0 mv 0/0 ago 2.75 range 1.75..11.0 cpi 1.9 (2026-10) real 0.83 imf 1.9 fwd 0.85 market False ppp 1624.0
- `05:06:18`   PH Philippines     5.5      2026-12-04 lm {'date': '2026-10-23', 'from': 5.0, 'to': 5.5, 'bp': 50} run {'dir': 'hike', 'count': 4, 'since': '2026-04-24'} 3m 50 12m 75 mv 4/2 ago 4.75 range 2.0..32.0 cpi 7.8 (2026-10) real -2.28 imf 4.1 fwd 1.4 market False ppp 1570.0
- `05:06:18`   CO Colombia        12.25    2026-12-02 lm {'date': '2026-10-01', 'from': 12.0, 'to': 12.25, 'bp': 25} run {'dir': 'hike', 'count': 4, 'since': '2026-02-02'} 3m 25 12m 300 mv 4/0 ago 9.25 range 1.75..41.0 cpi 6.3 (2026-10) real 5.95 imf 5.7 fwd 6.55 market False ppp 1262.0
- `05:06:18`   ZA South Africa    7.25     2026-12-09 lm {'date': '2026-09-25', 'from': 7.0, 'to': 7.25, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-05-29'} 3m 25 12m 50 mv 2/0 ago 6.75 range 3.5..23.99 cpi 5.2 (2026-10) real 2.03 imf 3.9 fwd 3.35 market False ppp 1075.0
- `05:06:18`   CH Switzerland     0.0      2026-12-10 lm {'date': '2025-06-20', 'from': 0.25, 'to': 0.0, 'bp': -25} run {'dir': 'cut', 'count': 6, 'since': '2024-03-22'} 3m 0 12m 0 mv 0/0 ago 0.0 range -0.75..3.5 cpi 1.5 (2026-10) real -1.46 imf 0.8 fwd -0.8 market False ppp 976.0
- `05:06:18`   RO Romania         6.5      2026-12-10 lm {'date': '2024-08-08', 'from': 6.75, 'to': 6.5, 'bp': -25} run {'dir': 'cut', 'count': 2, 'since': '2024-07-08'} 3m 0 12m 0 mv 0/0 ago 6.5 range 1.25..21.25 cpi 6.9 (2026-10) real -0.44 imf 4.1 fwd 2.4 market False ppp 943.0
- `05:06:18`   SE Sweden          2.0      2026-12-10 lm {'date': '2026-11-11', 'from': 1.75, 'to': 2.0, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-11-11'} 3m 25 12m 25 mv 1/0 ago 1.75 range -0.5..8.91 cpi 0.9 (2026-10) real 1.09 imf 1.9 fwd 0.1 market False ppp 844.0
- `05:06:18`   CL Chile           4.5      2026-12-10 lm {'date': '2025-12-17', 'from': 4.75, 'to': 4.5, 'bp': -25} run {'dir': 'cut', 'count': 13, 'since': '2023-07-31'} 3m 0 12m -25 mv 0/1 ago 4.75 range 0.5..14.0 cpi 4.5 (2026-10) real -0.02 imf 3.5 fwd 1.0 market False ppp 746.0
- `05:06:18`   PE Peru            4.5      2026-12-01 lm {'date': '2026-11-13', 'from': 4.25, 'to': 4.5, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-11-13'} 3m 25 12m 25 mv 1/0 ago 4.25 range 0.25..7.75 cpi 5.3 (2026-10) real -0.75 imf 2.6 fwd 1.9 market False ppp 703.0
- `05:06:18`   CZ Czech Republic  4.0      2026-12-09 lm {'date': '2026-11-06', 'from': 3.75, 'to': 4.0, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-06-19'} 3m 25 12m 50 mv 2/0 ago 3.5 range 0.05..39.0 cpi 2.4 (2026-10) real 1.61 imf 2.8 fwd 1.2 market False ppp 692.0
- `05:06:18`   NO Norway          4.5      2026-12-09 lm {'date': '2026-09-25', 'from': 4.25, 'to': 4.5, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-05-08'} 3m 25 12m 50 mv 2/0 ago 4.0 range 0.0..8.0 cpi 3.6 (2026-10) real 0.93 imf 2.8 fwd 1.7 market False ppp 657.0
- `05:06:18`   HK Hong Kong       4.25     2026-12-07 lm {'date': '2026-09-17', 'from': 4.0, 'to': 4.25, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-09-17'} 3m 25 12m 0 mv 1/1 ago 4.25 range 0.5..8.0 cpi 2.2 (2026-10) real 2.06 imf 1.9 fwd 2.35 market False ppp 648.0
- `05:06:18`   IL Israel          3.25     2026-11-30 lm {'date': '2026-09-03', 'from': 3.5, 'to': 3.25, 'bp': -25} run {'dir': 'cut', 'count': 6, 'since': '2024-01-04'} 3m -25 12m -100 mv 0/4 ago 4.25 range 0.1..17.0 cpi 1.6 (2026-09) real 1.61 imf 2.0 fwd 1.25 market False ppp 620.0
- `05:06:18`   DK Denmark         2.1      2026-12-09 lm {'date': '2026-09-11', 'from': 1.85, 'to': 2.1, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-06-12'} 3m 25 12m 50 mv 2/0 ago 1.6 range -0.75..5.6 cpi 2.2 (2026-10) real -0.09 imf 2.5 fwd -0.4 market False ppp 561.0
- `05:06:18`   HU Hungary         5.5      2026-12-09 lm {'date': '2026-08-26', 'from': 5.75, 'to': 5.5, 'bp': -25} run {'dir': 'cut', 'count': 3, 'since': '2026-07-01'} 3m 0 12m -100 mv 1/5 ago 6.5 range 0.6..28.0 cpi 2.0 (2026-10) real 3.54 imf 2.8 fwd 2.7 market False ppp 487.0
- `05:06:18`   MA Morocco         2.25     2026-08-31 lm {'date': '2025-03-20', 'from': 2.5, 'to': 2.25, 'bp': -25} run {'dir': 'cut', 'count': 3, 'since': '2024-06-27'} 3m 0 12m 0 mv 0/0 ago 2.25 range 1.5..5.0 cpi -0.6 (2026-07) real 2.84 imf 1.4 fwd 0.85 market False ppp 473.0
- `05:06:18`   NZ New Zealand     2.75     2026-12-04 lm {'date': '2026-09-03', 'from': 2.5, 'to': 2.75, 'bp': 25} run {'dir': 'hike', 'count': 2, 'since': '2026-07-09'} 3m 0 12m 50 mv 2/0 ago 2.25 range 0.25..10.9 cpi 3.7 (2026-09) real -0.96 imf 2.8 fwd -0.05 market False ppp 314.0
- `05:06:18`   KW Kuwait          3.5      2026-12-09 lm {'date': '2025-12-11', 'from': 3.75, 'to': 3.5, 'bp': -25} run {'dir': 'cut', 'count': 3, 'since': '2024-09-19'} 3m 0 12m -25 mv 0/1 ago 3.75 range 1.5..6.25 cpi 2.2 (2026-07) real 1.31 imf 2.4 fwd 1.1 market False ppp 236.0
- `05:06:18`   RS Serbia          6.0      2026-11-30 lm {'date': '2026-11-12', 'from': 5.75, 'to': 6.0, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-11-12'} 3m 25 12m 25 mv 1/0 ago 5.75 range 1.0..77.5 cpi 4.4 (2026-10) real 1.57 imf 4.2 fwd 1.8 market False ppp 228.0
- `05:06:18`   MK North Macedonia 4.25     2026-12-10 lm {'date': '2026-06-17', 'from': 4.0, 'to': 4.25, 'bp': 25} run {'dir': 'hike', 'count': 1, 'since': '2026-06-17'} 3m 0 12m -110 mv 1/1 ago 5.35 range 1.25..20.0 cpi 3.4 (2026-10) real 0.9 imf 4.5 fwd -0.25 market False ppp 58.0
- `05:06:18`   IS Iceland         8.0      2026-12-10 lm {'date': '2026-08-19', 'from': 7.75, 'to': 8.0, 'bp': 25} run {'dir': 'hike', 'count': 3, 'since': '2026-03-18'} 3m 0 12m 75 mv 3/0 ago 7.25 range 0.75..18.0 cpi 5.9 (2026-10) real 2.1 imf 3.6 fwd 4.4 market False ppp 33.0
- `05:06:18` ✅ Fed rate 4.125
- `05:06:18` ✅ world months from 1995-01 to 2026-12
- `05:06:18`   agg ['2025-11', 38, 0, 6, 38, 2, 33, 5.08, 4.25, 1.88]
- `05:06:18`   agg ['2025-12', 38, 1, 14, 38, 2, 33, 4.95, 4.0, 1.57]
- `05:06:18`   agg ['2026-01', 38, 0, 2, 38, 2, 33, 4.93, 4.0, 1.9]
- `05:06:18`   agg ['2026-02', 38, 2, 4, 38, 3, 33, 4.91, 4.0, 1.77]
- `05:06:18`   agg ['2026-03', 38, 2, 4, 38, 3, 31, 4.88, 4.0, 1.3]
- `05:06:18`   agg ['2026-04', 38, 2, 2, 38, 3, 31, 4.86, 4.0, 0.87]
- `05:06:18`   agg ['2026-05', 38, 5, 2, 38, 4, 28, 4.87, 4.0, 0.99]
- `05:06:18`   agg ['2026-06', 38, 7, 2, 38, 8, 23, 4.92, 4.12, 1.23]
- `05:06:18`   agg ['2026-07', 38, 3, 3, 38, 9, 22, 4.92, 4.12, 1.29]
- `05:06:18`   agg ['2026-08', 38, 3, 2, 38, 9, 20, 4.92, 4.12, 0.89]
- `05:06:18`   agg ['2026-09', 37, 10, 2, 37, 11, 19, 5.01, 4.25, 0.83]
- `05:06:18`   agg ['2026-10', 37, 4, 1, 37, 14, 12, 5.03, 4.25, 0.9]
- `05:06:18`   agg ['2026-11', 36, 8, 1, 36, 17, 11, 4.99, 4.25, None]
- `05:06:18`   agg ['2026-12', 33, 1, 0, 33, 20, 7, 5.06, 4.25, None]
- `05:06:18`   agg ['1995-06', 30, 3, 5, 0, 0, 0, 21.64, 8.71, 3.36]
- `05:06:18`   agg ['1996-06', 33, 2, 4, 30, 5, 22, 14.13, 7.5, 3.67]
- `05:06:18`   agg ['1997-06', 35, 3, 6, 33, 8, 24, 8.93, 6.5, 4.39]
- `05:06:18`   agg ['1998-06', 36, 3, 5, 35, 18, 12, 10.85, 7.22, 3.76]
- `05:06:18`   agg ['1999-06', 31, 3, 10, 27, 4, 20, 8.67, 6.5, 4.29]
- `05:06:18`   agg ['2000-06', 34, 6, 2, 31, 18, 12, 7.93, 6.92, 2.92]
- `05:06:18`   agg ['2001-06', 34, 4, 8, 33, 10, 19, 6.97, 5.62, 3.09]
- `05:06:18`   agg ['2002-06', 36, 4, 4, 34, 6, 28, 7.03, 5.12, 2.83]
- `05:06:18`   agg ['2003-06', 37, 1, 16, 36, 5, 28, 5.85, 4.36, 2.08]
- `05:06:18`   agg ['2004-06', 38, 6, 2, 37, 11, 17, 4.97, 4.13, 1.34]
- `05:06:18`   agg ['2005-06', 38, 4, 4, 38, 19, 11, 5.42, 4.62, 1.36]
- `05:06:18`   agg ['2006-06', 40, 16, 2, 38, 27, 8, 5.95, 5.38, 1.76]
- `05:06:18`   agg ['2007-06', 40, 10, 6, 40, 25, 7, 6.27, 5.88, 2.73]
- `05:06:18`   agg ['2008-06', 40, 15, 0, 40, 26, 9, 6.07, 5.75, -0.04]
- `05:06:18`   agg ['2009-06', 40, 0, 12, 40, 5, 35, 3.62, 3.0, 1.23]
- `05:06:18`   agg ['2010-06', 40, 5, 2, 40, 9, 19, 3.4, 2.62, 0.06]
- `05:06:18`   agg ['2011-06', 40, 7, 1, 40, 22, 7, 4.07, 3.44, -0.63]
- `05:06:18`   agg ['2012-06', 40, 3, 5, 40, 6, 17, 3.92, 3.38, 0.5]
- `05:06:18`   agg ['2013-06', 39, 1, 4, 39, 3, 21, 3.72, 3.0, 0.26]
- `05:06:18`   agg ['2014-06', 39, 3, 5, 39, 10, 15, 4.05, 3.0, 0.08]
- `05:06:18`   agg ['2015-06', 39, 2, 8, 39, 6, 22, 3.81, 2.0, 0.49]
- `05:06:18`   agg ['2016-06', 39, 2, 4, 39, 13, 16, 3.67, 2.25, 0.74]
- `05:06:18`   agg ['2017-06', 40, 3, 3, 39, 6, 15, 3.41, 1.88, 0.34]
- `05:06:18`   agg ['2018-06', 39, 9, 0, 39, 15, 8, 3.74, 2.5, 0.02]
- `05:06:18`   agg ['2019-06', 39, 1, 5, 39, 18, 6, 4.18, 2.5, 0.73]
- `05:06:18`   agg ['2020-06', 39, 0, 10, 39, 2, 34, 2.39, 0.75, -0.27]
- `05:06:18`   agg ['2021-06', 39, 5, 0, 39, 6, 10, 2.66, 0.9, -1.9]
- `05:06:18`   agg ['2022-06', 39, 22, 1, 39, 31, 3, 3.78, 2.25, -4.29]
- `05:06:18`   agg ['2023-06', 39, 10, 1, 39, 35, 2, 6.01, 5.75, 0.55]
- `05:06:18`   agg ['2024-06', 39, 0, 9, 39, 18, 13, 6.54, 5.75, 2.17]
- `05:06:18`   agg ['2025-06', 39, 1, 9, 39, 3, 34, 5.73, 4.5, 1.71]
- `05:06:18`   agg ['2026-06', 38, 7, 2, 38, 8, 23, 4.92, 4.12, 1.23]
- `05:06:18` ✗ busiest month has 77% of banks moving (market-rate years left out)
- `05:06:18` ✅ note on left-out years present
- `05:06:18` history 55153 bytes stored; 49 monthly, 49 cpi, 38 moves lists
- `05:06:18` US moves: {'from': '2020-12-11', 'start': 0.125, 'moves': [['2022-03-17', 0.375], ['2022-05-05', 0.875], ['2022-06-16', 1.625], ['2022-07-28', 2.375], ['2022-09-22', 3.125], ['2022-11-03', 3.875], ['2022-12-15', 4.375], ['2023-02-02', 4.625], ['2023-03-23', 4.875], ['2023-05-04', 5.125], ['2023-07-27', 5.375], ['2024-09-19', 4.875], ['2024-11-08', 4.625], ['2024-12-19', 4.375], ['2025-09-18', 4.125], ['2025-10-30', 3.875], ['2025-12-11', 3.625], ['2026-09-17', 3.875], ['2026-12-10', 4.125]]}
