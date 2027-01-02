# ops 7629 - surprise index: deployed, bank filled, first reading

**Status:** success  
**Duration:** 595.5s  
**Finished:** 2026-12-12T21:47:56+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## A. what is deployed

- `21:44:02` justhodl-surprise-index: code of 2026-12-12T21:43:31; 1024 MB, 900 s
- `21:44:02` ✅ deployed code is the repository's
- `21:44:02` ✅ schedule justhodl-surprise-index-daily: cron(20 21 * * ? *) ENABLED
## B. runs by hand until the bank is full

- `21:47:55` run 1 in 233 s
- `21:47:55`   log: START RequestId: 12c08b7c-3139-4383-9cc4-b4b36d6ef370 Version: $LATEST
- `21:47:55`   log: [bank] added 154, refreshed 2, still missing 0, errors 0
- `21:47:55`   log: [build] 161011 releases, 148654 scored, 58 countries, US 8.4
- `21:47:55`   log: [surprise] wrote data/surprise-index.json (375687 bytes)
- `21:47:55`   log: END RequestId: 12c08b7c-3139-4383-9cc4-b4b36d6ef370
- `21:47:55`   log: REPORT RequestId: 12c08b7c-3139-4383-9cc4-b4b36d6ef370	Duration: 233130.30 ms	Billed Duration: 233281 ms	Memory Size: 1024 MB	Max Memory Used: 424 MB	Init Duration: 150.25 ms	
- `21:47:55`   log: XRAY TraceId: 1-6b1dc022-4d938a0426e08e3f4f2d5d9b	SegmentId: 469f39d87f6f5ba8	Sampled: true	
- `21:47:55` answer: {"ok": true, "head": {"as_of": "2026-12-11", "us_growth": 8.4, "us_band": "In line", "us_growth_1w": 13.5, "us_growth_4w": 14.6, "us_growth_13w": 3.8, "us_inflation": 8.1, "us_inflation_13w": -15.4, "world_growth": -1.7, "world_band": "In line", "us_releases_90d": 299, "us_range": {"min": -26.5, "max": 59.1, "pct_rank": 60}}, "coverage": {"first_release": "2014-01-02", "releases": 161011, "scored": 148654, "series": 2155, "countries": 58, "line_start": "2015-07-03"}, "bank": {"months": 156, "first": "2014-01", "last": "2026-12", "still_missing": 0}, "took": 232.3}
- `21:47:55` ✅ bank months 156 (2014-01 to 2026-12), still missing 0
- `21:47:55` ✅ the calendar bank is private (surprise-bank/2014-01.json.gz answers 403)
## C. the reading

- `21:47:56` ✅ data/surprise-index.json is public (375687 bytes)
- `21:47:56` head: {"as_of": "2026-12-11", "us_growth": 8.4, "us_band": "In line", "us_growth_1w": 13.5, "us_growth_4w": 14.6, "us_growth_13w": 3.8, "us_inflation": 8.1, "us_inflation_13w": -15.4, "world_growth": -1.7, "world_band": "In line", "us_releases_90d": 299, "us_range": {"min": -26.5, "max": 59.1, "pct_rank": 60}}
- `21:47:56` coverage: {"first_release": "2014-01-02", "releases": 161011, "scored": 148654, "series": 2155, "countries": 58, "line_start": "2015-07-03"}
- `21:47:56`   US United States: growth 8.4 (In line), 4w 14.6, 13w 3.8, inflation 8.1, releases 2y 2882
- `21:47:56`   WORLD World (weighted by size): growth -1.7 (In line), 4w -2.9, 13w 3.5, inflation -3.1, releases 2y 12563
- `21:47:56`   IN India: growth 55.8 (Beating), 4w 23.2, 13w 36.5, inflation 46.5, releases 2y 354
- `21:47:56`   HU HU: growth 55.3 (Beating), 4w 20.1, 13w -38.2, inflation 48.3, releases 2y 325
- `21:47:56`   GE GE: growth 52.6 (Beating), 4w -9.4, 13w 38.4, inflation -1.7, releases 2y 179
- `21:47:56`   NL Netherlands: growth 50.5 (Beating), 4w 33.9, 13w 27.9, inflation 78.3, releases 2y 240
- `21:47:56`   LT LT: growth 43.4 (Beating), 4w 22.7, 13w 16.4, inflation 28.4, releases 2y 237
- `21:47:56`   SG Singapore: growth 42.1 (Beating), 4w 15.9, 13w -7.0, inflation 19.2, releases 2y 380
- `21:47:56`   IL IL: growth 42.1 (Beating), 4w 30.9, 13w 7.8, inflation -84.0, releases 2y 253
- `21:47:56`   ID Indonesia: growth 39.5 (Beating), 4w 56.2, 13w 14.3, inflation -46.1, releases 2y 254
- `21:47:56`   SA SA: growth 35.9 (Beating), 4w -37.8, 13w -36.4, inflation -64.8, releases 2y 193
- `21:47:56`   MY MY: growth 28.2 (Beating), 4w 13.4, 13w 7.6, inflation -14.6, releases 2y 298
- `21:47:56`   DK Denmark: growth 25.1 (Beating), 4w 22.8, 13w 52.8, inflation 2.8, releases 2y 282
- `21:47:56`   CZ CZ: growth 21.8 (Beating), 4w 42.3, 13w -5.1, inflation 16.4, releases 2y 391
- `21:47:56`   UK United Kingdom: growth 19.9 (In line), 4w 16.7, 13w 14.8, inflation 11.4, releases 2y 1411
- `21:47:56`   SI SI: growth 18.6 (In line), 4w 20.0, 13w 25.6, inflation 2.4, releases 2y 302
- `21:47:56`   TW Taiwan: growth 17.3 (In line), 4w 55.6, 13w 32.2, inflation 19.3, releases 2y 254
- `21:47:56`   SK SK: growth 15.0 (In line), 4w 31.4, 13w -6.3, inflation -32.2, releases 2y 385
- `21:47:56`   AT AT: growth 11.7 (In line), 4w 27.7, 13w -8.9, inflation 8.1, releases 2y 314
- `21:47:56`   NO Norway: growth 9.6 (In line), 4w 9.2, 13w 15.4, inflation 1.7, releases 2y 423
- `21:47:56`   LV LV: growth 8.7 (In line), 4w 21.5, 13w 47.5, inflation 25.9, releases 2y 260
- `21:47:56`   CN China: growth 8.5 (In line), 4w 9.5, 13w -12.6, inflation 17.3, releases 2y 575
- `21:47:56`   HR HR: growth 7.7 (In line), 4w 12.3, 13w 58.3, inflation -101.2, releases 2y 210
- `21:47:56`   KR South Korea: growth 7.3 (In line), 4w 12.2, 13w 5.1, inflation -58.9, releases 2y 395
- `21:47:56` ✅ the United States first, the world second
- `21:47:56` ✅ weekly lines from 2015-07-03 to 2026-12-11 (598 points)
- `21:47:56` ✅ US growth surprise now 8.4 (In line)
- `21:47:56` ✅ recent releases listed: 600
- `21:47:56` families: [{"family": "Labor", "now": 27.4, "then": 15.4}, {"family": "Housing", "now": -34.0, "then": -15.9}, {"family": "Business", "now": -5.9, "then": 10.8}, {"family": "Consumer", "now": 57.2, "then": -15.7}, {"family": "Output and trade", "now": -11.8, "then": -7.5}, {"family": "Other", "now": -4.1, "then": 17.7}]
- `21:47:56` test: {"spx_next_13w": {"corr": 0.087, "weeks": 585, "buckets": [{"range": "Missing (-20 and below)", "weeks": 5, "avg_pct": 10.23, "up_share": 100}, {"range": "In line (-20 to 20)", "weeks": 498, "avg_pct": 2.76, "up_share": 73}, {"range": "Beating (20 and up)", "weeks": 82, "avg_pct": 5.37, "up_share": 88}]}, "mean_reversion": {"corr": -0.603, "weeks": 585}, "ten_year_same_13w": {"corr": 0.045, "weeks": 585}}
- `21:47:56` ✅ test: S&P 500 weeks 585
- `21:47:56` US movers: {"beats": [{"c": "US", "name": "Continuing Jobless Claims", "d": "2026-12-10", "a": 1661.0, "e": 1720.0, "u": "K", "z": 2.862}, {"c": "US", "name": "New Home Sales MoM", "d": "2026-11-25", "a": 14.2, "e": -3.8, "u": "%", "z": 1.88}, {"c": "US", "name": "Initial Jobless Claims", "d": "2026-12-03", "a": 181.0, "e": 195.0, "u": "K", "z": 1.78}, {"c": "US", "name": "GDP Growth Rate QoQ", "d": "2026-11-25", "a": 4.3, "e": 3.5, "u": "%", "z": 1.758}, {"c": "US", "name": "U-6 Unemployment Rate", "d": "2026-12-04", "a": 7.5, "e": 7.9, "u": "%", "z": 1.657}, {"c": "US", "name": "CB Consumer Confidence", "d": "2026-11-24", "a": 103.3, "e": 92.5, "u": "", "z": 2.121}, {"c": "US", "name": "Initial Jobless Claims", "d": "2026-11-25", "a": 189.0, "e": 200.0, "u": "K", "z": 1.346}, {"c": "US", "name": "Personal Income MoM", "d": "2026-11-25", "a": 0.7, "e": 0.4, "u": "%", "z": 1.167}], "misses": [{"c": "US", "name": "Continuing Jobless Claims", "d": "2026-11-19", "a": 1763.0, "e": 1710.0, "u": "K", "z": -2.856}, {"c": "US", "name": "Existing Home Sales MoM", "d": "2026-12-09", "a": -6.2, "e": 4.0, "u": "%", "z": -2.791}, {"c": "US", "name": "Atlanta Fed GDPNow", "d": "2026-12-08", "a": 1.6, "e": 3.1, "u": "%", "z": -3.0}, {"c": "US", "name": "Existing Home Sales MoM", "d": "2026-11-12", "a": -5.5, "e": 0.3, "u": "%", "z": -1.635}, {"c": "US", "name": "Pending Home Sales YoY", "d": "2026-11-18", "a": -16.7, "e": -6.0, "u": "%", "z": -2.16}, {"c": "US", "name": "Existing Home Sales", "d": "20
