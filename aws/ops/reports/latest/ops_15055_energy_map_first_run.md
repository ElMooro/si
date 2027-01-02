- `10:13:44` log: EIA: months 2008-01 to 2026-10, columns ['nameplate-capacity-mw', 'net-summer-capacity-mw', 'net-winter-capacity-mw', 'operating-year-month', 'planned-retirement-year-month', 'planned-derate-year-month', 'planned-derate-summer-cap-mw', 'planned-uprate-year-month', 'planned-uprate-summer-cap-mw', 'co
- `10:13:44` log: newest month 2026-10: 28646 generator rows
**Status:** success  
**Duration:** 14.5s  
**Finished:** 2026-12-30T10:13:49+00:00  

## Log
- `10:13:44` log: S&P 500 members read: 503 (XOM True)
- `10:13:44` log: refineries not placed: ['WILMINGTON REFINERY, CA', 'PRINCETON, LA', 'WILMINGTON ASPHALT PLANT, CA', 'KERN, CA']
- `10:13:44` log: wrote 269851 bytes in 8.3 s
- `10:13:44` log: REPORT RequestId: 8db8843a-a9e7-408e-b962-3aac112e98c4	Duration: 8373.02 ms	Billed Duration: 8374 ms	Memory Size: 1536 MB	Max Memory Used: 214 MB	
- `10:13:44` run 1 in 8 s: {"engine": "justhodl-energy-map", "version": "1.1.3", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 269851, "refineries": 124, "refinery_years": 31, "elapsed_seconds": 8.3}
- `10:13:44` period 2026-10 total 1423040 MW, read: US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.
- `10:13:44` by fuel {'oil': 32031, 'wind': 168006, 'hydro': 102284, 'gas': 584169, 'coal': 181648, 'nuclear': 103698, 'battery': 57626, 'solar': 175267, 'geothermal': 4092, 'biomass': 12508, 'other': 1711}
- `10:13:44` added 12m {'gas': 6782, 'battery': 17387, 'oil': 30, 'hydro': 4, 'solar': 29201, 'wind': 10632, 'biomass': 11, 'geothermal': 43} retiring 24m {'gas': 6470, 'coal': 12529, 'hydro': 6, 'oil': 194, 'biomass': 24, 'wind': 80, 'solar': 9, 'battery': 1} planned 24m {}
- `10:13:44` coverage {'generators': 28646, 'plants': 14922, 'mapped': 12077, 'years': ['2008-12', '2009-12', '2010-12', '2011-12', '2012-12', '2013-12', '2014-12', '2015-12', '2016-12', '2017-12', '2018-12', '2019-12', '2020-12', '2021-12', '2022-12', '2023-12', '2024-12', '2025-12']}
- `10:13:44` history [['2008-12', 1104485], ['2009-12', 1121685], ['2010-12', 1138563], ['2011-12', 1153147], ['2012-12', 1167995], ['2013-12', 1164023], ['2014-12', 1172577], ['2015-12', 1167365], ['2016-12', 1177184], ['2017-12', 1186943], ['2018-12', 1196488], ['2019-12', 1197917], ['2020-12', 1212241], ['2021-12', 1241578], ['2022-12', 1253748], ['2023-12', 1280555], ['2024-12', 1324740], ['2025-12', 1376741], ['2026-10', 1423040]]
- `10:13:44` states [['TX', 1116, 207923], ['CA', 1956, 110423], ['FL', 348, 81967], ['IL', 696, 53658], ['PA', 286, 53350], ['AZ', 209, 46074], ['NY', 1188, 44469], ['GA', 269, 43573], ['NC', 936, 40233], ['OK', 153, 37777], ['MI', 294, 36352], ['OH', 222, 36131]]
- `10:13:44` top [['Grand Coulee', 'WA', 'hydro', 6809.0, 33, None], ['Vogtle', 'GA', 'nuclear', 4658.0, 4, None], ['West County Energy Center', 'FL', 'gas', 4263.0, 12, None], ['Palo Verde', 'AZ', 'nuclear', 4209.6, 3, None], ['W A Parish', 'TX', 'coal', 4008.4, 9, None], ['Browns Ferry', 'AL', 'nuclear', 3854.0, 3, None], ['Bowen', 'GA', 'coal', 3498.6, 4, None], ['Crystal River', 'FL', 'gas', 3449.0, 8, '2034-06'], ['Barry', 'AL', 'gas', 3343.5, 12, None], ['Gibson', 'IN', 'coal', 3339.5, 5, None]]
- `10:13:44` outline states 49, points 12077
- `10:13:44` ✅ map read back
- `10:13:46` desktop {"states":49,"plants":12077,"years":19,"flows":9,"st":51,"first":"TX1,116208 GWgas","tiles":"US power plant capacity1423 GWGas share41%Started in the last 12 months64.1 GWPlanned to retire within 2 years19.3 GW","status":"EIA generator list for 2026-10 · 14,922 plants, 12,077 on the map · built 2026-12-30 10:10 UTC","read":"US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.","nan":false,"wide":0}
- `10:13:46` ✅ desktop: 49 state shapes, 12077 plants, 19 years, 51 states (first TX1,116208 GWgas)
- `10:13:47` ✅ desktop: nuclear filter (nuclear 56)
- `10:13:49` phone {"states":49,"plants":12077,"years":19,"flows":9,"st":51,"first":"TX1,116208 GWgas","tiles":"US power plant capacity1423 GWGas share41%Started in the last 12 months64.1 GWPlanned to retire within 2 years19.3 GW","status":"EIA generator list for 2026-10 · 14,922 plants, 12,077 on the map · built 2026-12-30 10:10 UTC","read":"§8US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.","nan":false,"wide":0}
- `10:13:49` ✅ phone: 49 state shapes, 12077 plants, 19 years, 51 states (first TX1,116208 GWgas)
- `10:13:49` ✅ energy map live
