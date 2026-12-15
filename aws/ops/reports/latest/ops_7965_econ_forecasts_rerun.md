# ops 7965 - economic forecasts rerun, schedules

**Status:** success  
**Duration:** 372.4s  
**Finished:** 2026-12-15T04:21:38+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## justhodl-commodity-monitor: schedule

- `04:15:26` ✅ schedule justhodl-commodity-monitor-daily: cron(47 22 * * ? *) ENABLED
## justhodl-econ-forecasts: deployed

- `04:21:07` code of 2026-12-15T04:20:51; 1024 MB, 600 s
- `04:21:07` ✅ deployed code is the repository's
- `04:21:07` ✅ schedule justhodl-econ-forecasts-daily: cron(23 11 * * ? *) ENABLED
## justhodl-econ-forecasts: run by hand

- `04:21:38` ✅ run finished in 31 s
- `04:21:38` state: {"at": "2026-12-15T04:21:08Z", "rows": 227, "notes": [], "elapsed": 25.1}
- `04:21:38` ✅ data/econ-forecasts.json public (134087 bytes)
- `04:21:38` ✅ history public
- `04:21:38` notes: ['IMF figures for 2026 onward are forecasts; 2025 may still be an estimate. The IMF publishes a new outlook each April and October, with updates in January and July; the change column fills in once a new outlook arrives after this desk started keeping them.', "Fed projections are the median of the participants' figures for the end of each year; the funds rate is the midpoint of the target range.", "Forecasters' figures for a year are taken from the first-quarter survey of that year, and from the first-quarter survey a year before."]
- `04:21:38` IMF source: {"kind": "imf", "status": {"NGDP_RPCH": "live", "PCPIPCH": "live", "LUR": "live", "GGXWDG_NGDP": "live", "GGXCNL_NGDP": "live", "BCA_NGDPD": "live", "PPPGDP": "live", "countries": "live", "groups": "live", "regions": "live"}}
- `04:21:38` ✅ IMF outlook read from the IMF (or its kept copy)
- `04:21:38` first rows: [('USA', 'United States', 'country', True, 32642.0), ('WEOWORLD', 'World', 'group', True, 224262.0), ('ADVEC', 'Advanced economies', 'group', True, 87742.0), ('OEMDC', 'Emerging market and developing economies', 'group', True, 136520.0), ('EURO', 'Euro area', 'group', True, None), ('EU', 'European Union', 'group', True, 30929.0), ('MAE', 'Major advanced economies (G7)', 'group', True, 62872.0), ('DA', 'Emerging and Developing Asia', 'group', True, 79762.0), ('AS5', 'ASEAN-5', 'group', True, 11744.0), ('WE', 'Latin America and the Caribbean', 'group', True, 15841.0), ('MECA', 'Middle East and Central Asia', 'group', True, 16026.0), ('EDE', 'Emerging and Developing Europe', 'group', True, 16771.0), ('SSQ', 'Sub-Saharan Africa (Region) ', 'group', True, 8308.0), ('SSA', 'Sub-Saharan Africa', 'group', True, 8120.0), ('CHN', "China, People's Republic of", 'country', True, 44555.0), ('IND', 'India', 'country', True, 19193.0), ('RUS', 'Russian Federation', 'country', True, 7543.0), ('JPN', 'Japan', 'country', True, 7324.0), ('DEU', 'Germany', 'country', True, 6551.0), ('IDN', 'Indonesia', 'country', True, 5483.0)]
- `04:21:38` ✅ United States first
- `04:21:38` ✅ 195 economies
- `04:21:38` US: {'NGDP_RPCH': {'prev': 2.3, 'now': 2.3, 'next': 2.3, 'far': 1.8}, 'PCPIPCH': {'prev': 2.7, 'now': 3.6, 'next': 2.8, 'far': 1.9}, 'LUR': {'prev': 4.3, 'now': 4.2, 'next': 4.0, 'far': 3.9}, 'GGXWDG_NGDP': {'prev': 124.4, 'now': 126.8, 'next': 128.7, 'far': 145.0}, 'GGXCNL_NGDP': {'prev': -7.1, 'now': -8.5, 'next': -7.8, 'far': -8.4}, 'BCA_NGDPD': {'prev': -3.8, 'now': -3.9, 'next': -3.8, 'far': -3.5}}
- `04:21:38` ✅ US growth this year 2.3
- `04:21:38` Fed ff: median [['2026-01-01', 4.1], ['2027-01-01', 4.6], ['2028-01-01', 4.1], ['2029-01-01', 3.6]] | range [['2026-01-01', 4.1], ['2027-01-01', 3.6], ['2028-01-01', 3.6], ['2029-01-01', 3.1]]..[['2026-01-01', 4.1], ['2027-01-01', 4.9], ['2028-01-01', 4.9], ['2029-01-01', 4.1]] | 39 paths, last ['2026-12-09', {'2027': 4.6, '2028': 4.1}] | longer run [['2026-12-09', 3.4]]
- `04:21:38` Fed gdp: median [['2026-01-01', 2.9], ['2027-01-01', 2.5], ['2028-01-01', 2.2], ['2029-01-01', 2.3]] | range [['2026-01-01', 2.7], ['2027-01-01', 1.5], ['2028-01-01', 1.6], ['2029-01-01', 1.8]]..[['2026-01-01', 3.2], ['2027-01-01', 2.7], ['2028-01-01', 2.6], ['2029-01-01', 2.5]] | 42 paths, last ['2026-12-09', {'2026': 2.9, '2027': 2.5, '2029': 2.3}] | longer run [['2026-12-09', 2.2]]
- `04:21:38` Fed ur: median [['2026-01-01', 4.1], ['2027-01-01', 4.2], ['2028-01-01', 4.2], ['2029-01-01', 4.2]] | range [['2026-01-01', 4.0], ['2027-01-01', 4.0], ['2028-01-01', 3.9], ['2029-01-01', 3.8]]..[['2026-01-01', 4.2], ['2027-01-01', 4.6], ['2028-01-01', 4.7], ['2029-01-01', 4.5]] | 43 paths, last ['2026-12-09', {'2027': 4.2, '2028': 4.2, '2029': 4.2}] | longer run [['2026-12-09', 4.2]]
- `04:21:38` Fed pce: median [['2026-01-01', 3.7], ['2027-01-01', 2.4], ['2028-01-01', 2.2], ['2029-01-01', 2.0]] | range [['2026-01-01', 3.2], ['2027-01-01', 2.0], ['2028-01-01', 2.0], ['2029-01-01', 2.0]]..[['2026-01-01', 3.8], ['2027-01-01', 2.6], ['2028-01-01', 2.4], ['2029-01-01', 2.1]] | 42 paths, last ['2026-12-09', {'2027': 2.4, '2028': 2.2}] | longer run [['2026-12-09', 2.0]]
- `04:21:38` Fed core: median [['2026-01-01', 3.3], ['2027-01-01', 2.7], ['2028-01-01', 2.3], ['2029-01-01', 2.0]] | range [['2026-01-01', 3.1], ['2027-01-01', 2.2], ['2028-01-01', 2.1], ['2029-01-01', 2.0]]..[['2026-01-01', 3.6], ['2027-01-01', 3.0], ['2028-01-01', 2.4], ['2029-01-01', 2.1]] | 41 paths, last ['2026-12-09', {'2026': 3.3, '2027': 2.7, '2028': 2.3}] | longer run []
- `04:21:38` ✅ 39 funds-rate projections since 2015
- `04:21:38` actual: {'ff': {'value': 4.25, 'date': '2026-12-14', 'what': 'upper end of the target range'}, 'gdp': {'value': 2.29, 'date': '2026-07-01', 'what': 'change from a year before, latest quarter'}, 'ur': {'value': 4.0, 'date': '2026-11-01', 'what': 'latest month'}, 'pce': {'value': 3.845, 'date': '2026-10-01', 'what': 'change from a year before, latest month'}, 'core': {'value': 3.261, 'date': '2026-10-01', 'what': 'change from a year before, latest month'}}
- `04:21:38` survey: {'unemployment': [{'year': 2024, 'q1': 3.9, 'year_ahead': 4.2, 'actual': 4.0, 'miss': 0.1}, {'year': 2025, 'q1': 4.19, 'year_ahead': 4.09, 'actual': 4.3, 'miss': 0.11}, {'year': 2026, 'q1': 4.47, 'year_ahead': 4.23, 'actual': None, 'miss': None}], 'ten_year': [{'year': 2024, 'q1': 3.93, 'year_ahead': 3.52, 'actual': 4.21, 'miss': 0.28}, {'year': 2025, 'q1': 4.4, 'year_ahead': 3.7, 'actual': 4.29, 'miss': -0.11}, {'year': 2026, 'q1': 4.07, 'year_ahead': 4.2, 'actual': None, 'miss': None}], 'cpi10': [['2026-Q2', 2.4], ['2026-Q3', 2.3], ['2026-Q4', 2.49]], 'rgdp10': [['2024-Q1', 2.0], ['2025-Q1', 2.1], ['2026-Q1', 2.1]], 'cpi_next4': [['2026-Q2', 2.4], ['2026-Q3', 2.37], ['2026-Q4', 2.39]], 'latest_survey': '2026-Q4', 'recession_next_q': [['2026-Q2', 25.05], ['2026-Q3', 19.97], ['2026-Q4', 17.38]], 'recession_this_q': [['2026-Q2', 17.86], ['2026-Q3', 13.29], ['2026-Q4', 11.53]]}
- `04:21:38` ✅ 31 years of unemployment forecasts against outcomes
- `04:21:38` ✅ 141 quarters of 10-year inflation expectations
- `04:21:38` ✅ 233 quarters of recession odds
