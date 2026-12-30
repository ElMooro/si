- `10:39:11` log: EIA: months 2008-01 to 2026-10, columns ['nameplate-capacity-mw', 'net-summer-capacity-mw', 'net-winter-capacity-mw', 'operating-year-month', 'planned-retirement-year-month', 'planned-derate-year-month', 'planned-derate-summer-cap-mw', 'planned-uprate-year-month', 'planned-uprate-summer-cap-mw', 'co
- `10:39:11` log: newest month 2026-10: 28646 generator rows
**Status:** failure  
**Duration:** 460.6s  
**Finished:** 2026-12-30T10:39:56+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_15072_energy_map_gas.py", line 137, in <module>
    page.click("[data-em-layer='gas']")
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 16530, in click
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 125, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/page.py", line 1127, in click
    return await self._main_frame.click(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/frame.py", line 575, in click
    return await self._channel.click(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 394, in finish
    raise e from None
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 353, in finish
    result = await zone.run_async(lambda: awaitable)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 58, in run_async
    return await func()
           ^^^^^^^^^^^^
playwright._impl._errors.TimeoutError: Page.click: Timeout 30000ms exceeded.
Call log:
  - waiting for locator("[data-em-layer='gas']")


```

## Log
- `10:39:11` log: S&P 500 members read: 503 (XOM True)
- `10:39:11` log: refineries not placed: ['WILMINGTON REFINERY, CA', 'PRINCETON, LA', 'WILMINGTON ASPHALT PLANT, CA', 'KERN, CA']
- `10:39:11` log: gas files read: 31 LNG trains, pipeline years 1990-2025
- `10:39:11` log: LNG exports: 13304 rows, 129 months
- `10:39:11` log: wrote 273909 bytes in 152.4 s
- `10:39:11` log: REPORT RequestId: 0d284316-d53c-4581-8cc9-f86c39ed0de3	Duration: 152414.27 ms	Billed Duration: 152588 ms	Memory Size: 1536 MB	Max Memory Used: 356 MB	Init Duration: 173.70 ms	
- `10:39:11` run 1 in 153 s: {"engine": "justhodl-energy-map", "version": "1.2.0", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 273909, "refineries": 124, "lng_plants": 14, "export_months": 129, "refinery_years": 31, "elapsed_seconds": 152.4}
- `10:39:11` period 2026-10 total 1423040 MW, read: US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.
- `10:39:11` by fuel {'oil': 32031, 'wind': 168006, 'hydro': 102284, 'gas': 584169, 'coal': 181648, 'nuclear': 103698, 'battery': 57626, 'solar': 175267, 'geothermal': 4092, 'biomass': 12508, 'other': 1711}
- `10:39:11` added 12m {'gas': 6782, 'battery': 17387, 'oil': 30, 'hydro': 4, 'solar': 29201, 'wind': 10632, 'biomass': 11, 'geothermal': 43} retiring 24m {'gas': 6470, 'coal': 12529, 'hydro': 6, 'oil': 194, 'biomass': 24, 'wind': 80, 'solar': 9, 'battery': 1} planned 24m {}
- `10:39:11` coverage {'generators': 28646, 'plants': 14922, 'mapped': 12077, 'years': ['2008-12', '2009-12', '2010-12', '2011-12', '2012-12', '2013-12', '2014-12', '2015-12', '2016-12', '2017-12', '2018-12', '2019-12', '2020-12', '2021-12', '2022-12', '2023-12', '2024-12', '2025-12']}
- `10:39:11` outline states 49, points 12077
- `10:39:11` gas: US plants can liquefy 11.4 billion cubic feet of gas a day for export; 7.8 more are being built; exports in the last 12 months: 6332 billion cubic feet (+25% on the year before); pipelines between states can carry 517 billion cubic feet a day (2025).
- `10:39:11` operating 11.45 building 7.82 Bcf/d
- `10:39:11` plants [('Sabine Pass', 'LA', 3.56, 0.0, '2016-02'), ('Rio Grande LNG Phase 1', 'TX', 0.0, 2.16, '2027-06'), ('Golden Pass', 'TX', 0.0, 2.03, '2026-06'), ('Freeport', 'TX', 1.98, 0.0, '2019-09'), ('Corpus Christi', 'TX', 1.79, 0.0, '2018-12'), ('Cameron', 'LA', 1.78, 0.0, '2019-05'), ('Port Arthur LNG Phase 1', 'TX', 0.0, 1.58, '2027-06'), ('Calcasieu Pass', 'LA', 1.32, 0.0, '2022-03'), ('Plaquemines LNG Phase 2', 'LA', 0.0, 1.32, '2025-09'), ('Woodside Louisiana LNG Phase 1', 'LA', 0.0, 0.73, '2029-06'), ('Cove Point', 'MD', 0.69, 0.0, '2018-03'), ('Elba Island', 'GA', 0.33, 0.0, '2019-09'), ('Corpus Christi Liquefaction Stage 3', 'TX', 0.0, 0.0, '2025-02'), ('Plaquemines LNG Phase 1', 'LA', 0.0, 0.0, '2024-12')]
- `10:39:11` points 12 of 14 plants: ['Rio Grande LNG Phase 1', 'Freeport', 'Corpus Christi', 'Cameron', 'Port Arthur LNG Phase 1', 'Calcasieu Pass', 'Plaquemines LNG Phase 2', 'Woodside Louisiana LNG Phase 1', 'Cove Point', 'Elba Island', 'Corpus Christi Liquefaction Stage 3', 'Plaquemines LNG Phase 1']
- `10:39:11` capacity years [[2016, 1.19, 1.19, 0], [2017, 2.37, 1.19, 0], [2018, 4.25, 1.88, 0], [2019, 7.52, 3.27, 0], [2020, 9.53, 2.01, 0], [2021, 10.12, 0.59, 0], [2022, 11.44, 1.32, 0], [2023, 11.44, 0, 0], [2024, 11.44, 0, 0], [2025, 11.44, 0, 1.32], [2026, 11.44, 0, 1.35], [2027, 11.44, 0, 3.7], [2028, 11.44, 0, 0.72], [2029, 11.44, 0, 0.73]]
- `10:39:11` exports months 129, first ['2016-01', 0.0] last ['2026-09', 532.5]
- `10:39:11` countries [['NA', 6350.3], ['EGY', 1281.3], ['NLD', 1259.0], ['ITA', 957.1], ['FRA', 887.2], ['ESP', 760.2], ['DEU', 758.2], ['GBR', 756.9], ['TUR', 658.8], ['KOR', 646.5], ['JPN', 624.7], ['IND', 584.9]]
- `10:39:11` pipe years [[1990, 242729, 149, None], [1994, 264219, 151, 21490], [1995, 268291, 152, 4072], [2022, 509699, 165, 897], [2023, 511487, 165, 1788], [2024, 515610, 165, 4123], [2025, 517358, 165, 1748]]
- `10:39:11` links 70, top [[20962, 'LA', 'MS'], [20438, 'MS', 'AL'], [18941, 'TX', 'LA'], [12596, 'TN', 'KY'], [11625, 'PA', 'NJ'], [11411, 'AR', 'MS'], [10188, 'KY', 'TN'], [10029, 'MS', 'TN']]
- `10:39:11` flows [['MS', 43341, 42266, 1075], ['LA', 31446, 33305, -1859], ['TN', 24728, 23940, 788], ['TX', 17543, 30688, -13145], ['PA', 15780, 32110, -16330], ['AL', 26038, 21475, 4563], ['KY', 23924, 22623, 1301], ['OH', 23519, 21877, 1642]]
- `10:39:11` ✅ gas read back: 14 plants, 12 placed, 11.45 Bcf/d, 33 pipeline years, 129 export months
- `10:39:11` refineries: 124 US refineries can run 18.16 million barrels of crude a day (January 2026); -263 thousand on the year before; 176 refineries in 1994; closed since a year earlier: Wilmington (CA).
- `10:39:11` placed 114, not placed ['WILMINGTON REFINERY, CA', 'PRINCETON, LA', 'WILMINGTON ASPHALT PLANT, CA', 'KERN, CA'], years missing [1996, 1998]
- `10:39:11` ✅ refineries read back: 124 refineries, 31 years, 114 placed
- `10:39:11` ✅ map read back
- `10:39:11` installing playwright
- `10:39:24` desktop {"states":49,"plants":12077,"years":19,"flows":9,"st":51,"first":"TX1,116208 GWgas","tiles":"US power plant capacity1423 GWGas share41%Started in the last 12 months64.1 GWPlanned to retire within 2 years19.3 GW","status":"EIA generator list for 2026-10 · 14,922 plants, 12,077 on the map · built 2026-12-30 10:36 UTC","read":"US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.","nan":false,"wide":0}
- `10:39:24` ✅ desktop: 49 state shapes, 12077 plants, 19 years, 51 states (first TX1,116208 GWgas)
- `10:39:25` ✅ desktop: nuclear filter (nuclear 56)
- `10:39:26` desktop refineries {"layer":"ref","refs":114,"plants":0,"years":31,"owners":30,"list":124,"first":"Marathon PetroleumMPC112,748k b/d15.1%","tiles":"Oil refineries, January 2026124Crude they can run18.16 mb/dChange on the year before-263k b/dRefineries in 1994176Idle34k b/d","ch":"SpreadsheetCopyWhatRefineryStateOwnerCrude capacity changeClosedWilmingtonCAPhillips 66-139k b/dBiggerCorpus Christi WestTXFlint Hills Resources+22k b/dBiggerLindenNJPhillips 66+17k b/d","shown":true,"nan":false}
- `10:39:26` ✅ desktop: refinery layer 114 dots, 31 years, 30 owners, 124 refineries
