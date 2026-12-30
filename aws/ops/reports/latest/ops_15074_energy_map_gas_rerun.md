- `10:51:59` log: EIA: months 2008-01 to 2026-10, columns ['nameplate-capacity-mw', 'net-summer-capacity-mw', 'net-winter-capacity-mw', 'operating-year-month', 'planned-retirement-year-month', 'planned-derate-year-month', 'planned-derate-summer-cap-mw', 'planned-uprate-year-month', 'planned-uprate-summer-cap-mw', 'co
- `10:51:59` log: newest month 2026-10: 28646 generator rows
**Status:** success  
**Duration:** 565.0s  
**Finished:** 2026-12-30T10:52:19+00:00  

## Log
- `10:51:59` log: S&P 500 members read: 503 (XOM True)
- `10:51:59` log: refineries not placed: ['WILMINGTON REFINERY, CA', 'PRINCETON, LA', 'WILMINGTON ASPHALT PLANT, CA', 'KERN, CA']
- `10:51:59` log: gas files read: 31 LNG trains, pipeline years 1990-2025, statuses ['Commercial operation', 'Commercial operationD', 'Commissioning', 'Under construction', 'Under constructionH']
- `10:51:59` log: LNG exports: 13304 rows, 129 months
- `10:51:59` log: wrote 274008 bytes in 262.5 s
- `10:51:59` log: REPORT RequestId: 904ff762-2c69-4a43-b6f1-d1cf392d514b	Duration: 262528.79 ms	Billed Duration: 262707 ms	Memory Size: 1536 MB	Max Memory Used: 360 MB	Init Duration: 178.16 ms	
- `10:51:59` run 1 in 263 s: {"engine": "justhodl-energy-map", "version": "1.2.1", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 274008, "refineries": 124, "lng_plants": 14, "export_months": 129, "refinery_years": 31, "elapsed_seconds": 262.5}
- `10:52:00` period 2026-10 total 1423040 MW, read: US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.
- `10:52:00` by fuel {'oil': 32031, 'wind': 168006, 'hydro': 102284, 'gas': 584169, 'coal': 181648, 'nuclear': 103698, 'battery': 57626, 'solar': 175267, 'geothermal': 4092, 'biomass': 12508, 'other': 1711}
- `10:52:00` added 12m {'gas': 6782, 'battery': 17387, 'oil': 30, 'hydro': 4, 'solar': 29201, 'wind': 10632, 'biomass': 11, 'geothermal': 43} retiring 24m {'gas': 6470, 'coal': 12529, 'hydro': 6, 'oil': 194, 'biomass': 24, 'wind': 80, 'solar': 9, 'battery': 1} planned 24m {}
- `10:52:00` coverage {'generators': 28646, 'plants': 14922, 'mapped': 12077, 'years': ['2008-12', '2009-12', '2010-12', '2011-12', '2012-12', '2013-12', '2014-12', '2015-12', '2016-12', '2017-12', '2018-12', '2019-12', '2020-12', '2021-12', '2022-12', '2023-12', '2024-12', '2025-12']}
- `10:52:00` outline states 49, points 12077
- `10:52:00` gas: US plants can liquefy 14.1 billion cubic feet of gas a day for export; 7.8 more are being built; exports in the last 12 months: 6332 billion cubic feet (+25% on the year before); pipelines between states can carry 517 billion cubic feet a day (2025).
- `10:52:00` operating 14.09 building 7.82 Bcf/d
- `10:52:00` plants [('Sabine Pass', 'LA', 3.56, 0.0, '2016-02'), ('Rio Grande LNG Phase 1', 'TX', 0.0, 2.16, '2027-06'), ('Golden Pass', 'TX', 0.0, 2.03, '2026-06'), ('Freeport', 'TX', 1.98, 0.0, '2019-09'), ('Corpus Christi', 'TX', 1.79, 0.0, '2018-12'), ('Cameron', 'LA', 1.78, 0.0, '2019-05'), ('Port Arthur LNG Phase 1', 'TX', 0.0, 1.58, '2027-06'), ('Calcasieu Pass', 'LA', 1.32, 0.0, '2022-03'), ('Corpus Christi Liquefaction Stage 3', 'TX', 1.32, 0.0, '2025-02'), ('Plaquemines LNG Phase 1', 'LA', 1.32, 0.0, '2024-12'), ('Plaquemines LNG Phase 2', 'LA', 0.0, 1.32, '2025-09'), ('Woodside Louisiana LNG Phase 1', 'LA', 0.0, 0.73, '2029-06'), ('Cove Point', 'MD', 0.69, 0.0, '2018-03'), ('Elba Island', 'GA', 0.33, 0.0, '2019-09')]
- `10:52:00` points 14 of 14 plants: ['Sabine Pass', 'Rio Grande LNG Phase 1', 'Golden Pass', 'Freeport', 'Corpus Christi', 'Cameron', 'Port Arthur LNG Phase 1', 'Calcasieu Pass', 'Corpus Christi Liquefaction Stage 3', 'Plaquemines LNG Phase 1', 'Plaquemines LNG Phase 2', 'Woodside Louisiana LNG Phase 1', 'Cove Point', 'Elba Island']
- `10:52:00` capacity years [[2016, 1.19, 1.19, 0], [2017, 2.37, 1.19, 0], [2018, 4.25, 1.88, 0], [2019, 7.52, 3.27, 0], [2020, 9.53, 2.01, 0], [2021, 10.12, 0.59, 0], [2022, 11.44, 1.32, 0], [2023, 11.44, 0, 0], [2024, 12.76, 1.32, 0], [2025, 14.08, 1.32, 1.32], [2026, 14.08, 0, 1.35], [2027, 14.08, 0, 3.7], [2028, 14.08, 0, 0.72], [2029, 14.08, 0, 0.73]]
- `10:52:00` exports months 129, first ['2016-01', 0.0] last ['2026-09', 532.5]
- `10:52:00` countries [['Egypt', 1281.3], ['Netherlands', 1259.0], ['Italy', 957.1], ['France', 887.2], ['Spain', 760.2], ['Germany', 758.2], ['United Kingdom', 756.9], ['Turkey', 658.8], ['South Korea', 646.5], ['Japan', 624.7], ['India', 584.9], ['Taiwan', 536.6], ['Poland', 481.2], ['Thailand', 351.2], ['Belgium', 342.6], ['Greece', 216.6]]
- `10:52:00` statuses [('Calcasieu Pass', 1.32, 0.0), ('Cameron', 1.78, 0.0), ('Corpus Christi', 1.79, 0.0), ('Corpus Christi Liquefaction Stage 3', 1.32, 0.0), ('Cove Point', 0.69, 0.0), ('Elba Island', 0.33, 0.0), ('Freeport', 1.98, 0.0), ('Golden Pass', 0.0, 2.03), ('Plaquemines LNG Phase 1', 1.32, 0.0), ('Plaquemines LNG Phase 2', 0.0, 1.32), ('Port Arthur LNG Phase 1', 0.0, 1.58), ('Rio Grande LNG Phase 1', 0.0, 2.16), ('Sabine Pass', 3.56, 0.0), ('Woodside Louisiana LNG Phase 1', 0.0, 0.73)]
- `10:52:00` pipe years [[1990, 242729, 149, None], [1994, 264219, 151, 21490], [1995, 268291, 152, 4072], [2022, 509699, 165, 897], [2023, 511487, 165, 1788], [2024, 515610, 165, 4123], [2025, 517358, 165, 1748]]
- `10:52:00` links 70, top [[20962, 'LA', 'MS'], [20438, 'MS', 'AL'], [18941, 'TX', 'LA'], [12596, 'TN', 'KY'], [11625, 'PA', 'NJ'], [11411, 'AR', 'MS'], [10188, 'KY', 'TN'], [10029, 'MS', 'TN']]
- `10:52:00` flows [['MS', 43341, 42266, 1075], ['LA', 31446, 33305, -1859], ['TN', 24728, 23940, 788], ['TX', 17543, 30688, -13145], ['PA', 15780, 32110, -16330], ['AL', 26038, 21475, 4563], ['KY', 23924, 22623, 1301], ['OH', 23519, 21877, 1642]]
- `10:52:00` ✅ gas read back: 14 plants, 14 placed, 14.09 Bcf/d, 33 pipeline years, 129 export months
- `10:52:00` refineries: 124 US refineries can run 18.16 million barrels of crude a day (January 2026); -263 thousand on the year before; 176 refineries in 1994; closed since a year earlier: Wilmington (CA).
- `10:52:00` placed 114, not placed ['WILMINGTON REFINERY, CA', 'PRINCETON, LA', 'WILMINGTON ASPHALT PLANT, CA', 'KERN, CA'], years missing [1996, 1998]
- `10:52:00` ✅ refineries read back: 124 refineries, 31 years, 114 placed
- `10:52:00` ✅ map read back
- `10:52:00` installing playwright
- `10:52:13` desktop {"states":49,"plants":12077,"years":19,"flows":9,"st":51,"first":"TX1,116208 GWgas","tiles":"US power plant capacity1423 GWGas share41%Started in the last 12 months64.1 GWPlanned to retire within 2 years19.3 GW","status":"EIA generator list for 2026-10 · 14,922 plants, 12,077 on the map · built 2026-12-30 10:47 UTC","read":"US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.","nan":false,"wide":0}
- `10:52:13` ✅ desktop: 49 state shapes, 12077 plants, 19 years, 51 states (first TX1,116208 GWgas)
- `10:52:14` ✅ desktop: nuclear filter (nuclear 56)
- `10:52:15` desktop refineries {"layer":"ref","refs":114,"plants":0,"years":31,"owners":30,"list":124,"first":"Marathon PetroleumMPC112,748k b/d15.1%","tiles":"Oil refineries, January 2026124Crude they can run18.16 mb/dChange on the year before-263k b/dRefineries in 1994176Idle34k b/d","ch":"SpreadsheetCopyWhatRefineryStateOwnerCrude capacity changeClosedWilmingtonCAPhillips 66-139k b/dBiggerCorpus Christi WestTXFlint Hills Resources+22k b/dBiggerLindenNJPhillips 66+17k b/d","shown":true,"nan":false}
- `10:52:15` ✅ desktop: refinery layer 114 dots, 31 years, 30 owners, 124 refineries
- `10:52:15` desktop gas {"layer":"gas","plants":14,"links":70,"power":0,"cap":14,"months":129,"ctry":25,"pipes":33,"list":14,"tiles":"LNG export capacity14.1 Bcf/dBeing built7.8 Bcf/dLNG exports, last 12 months6,332 Bcf +25%Pipelines between states, 2025517 Bcf/d","shown":true,"nan":false}
- `10:52:15` ✅ desktop: gas layer 14 plants, 70 pipeline links, 33 years of pipelines, 129 export months, 25 countries
- `10:52:17` phone {"states":49,"plants":12077,"years":19,"flows":9,"st":51,"first":"TX1,116208 GWgas","tiles":"US power plant capacity1423 GWGas share41%Started in the last 12 months64.1 GWPlanned to retire within 2 years19.3 GW","status":"EIA generator list for 2026-10 · 14,922 plants, 12,077 on the map · built 2026-12-30 10:47 UTC","read":"US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.","nan":false,"wide":0}
- `10:52:17` ✅ phone: 49 state shapes, 12077 plants, 19 years, 51 states (first TX1,116208 GWgas)
- `10:52:18` phone refineries {"layer":"ref","refs":114,"plants":0,"years":31,"owners":30,"list":124,"first":"Marathon PetroleumMPC112,748k b/d15.1%","tiles":"Oil refineries, January 2026124Crude they can run18.16 mb/dChange on the year before-263k b/dRefineries in 1994176Idle34k b/d","ch":"SpreadsheetCopyWhatRefineryStateOwnerCrude capacity changeClosedWilmingtonCAPhillips 66-139k b/dBiggerCorpus Christi WestTXFlint Hills Resources+22k b/dBiggerLindenNJPhillips 66+17k b/d","shown":true,"nan":false}
- `10:52:18` ✅ phone: refinery layer 114 dots, 31 years, 30 owners, 124 refineries
- `10:52:18` phone gas {"layer":"gas","plants":14,"links":70,"power":0,"cap":14,"months":129,"ctry":25,"pipes":33,"list":14,"tiles":"LNG export capacity14.1 Bcf/dBeing built7.8 Bcf/dLNG exports, last 12 months6,332 Bcf +25%Pipelines between states, 2025517 Bcf/d","shown":true,"nan":false}
- `10:52:18` ✅ phone: gas layer 14 plants, 70 pipeline links, 33 years of pipelines, 129 export months, 25 countries
- `10:52:19` ✅ energy map gas live
