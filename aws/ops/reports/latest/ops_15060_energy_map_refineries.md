- `08:29:24` log: refineries 2019: 132 from archive/2019/refcap19.xls
- `08:29:24` log: refineries 2020: 133 from archive/2020/refcap20.xls
**Status:** failure  
**Duration:** 1311.0s  
**Finished:** 2026-12-30T08:44:01+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_15060_energy_map_refineries.py", line 121, in <module>
    page.click("[data-em-layer='ref']")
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
  - waiting for locator("[data-em-layer='ref']")


```

## Log
- `08:29:24` log: refineries 2021: 127 from archive/2021/refcap21.xls
- `08:29:24` log: refineries 2022: 128 from archive/2022/refcap22.xls
- `08:29:24` log: refineries 2023: 126 from archive/2023/refcap23.xls
- `08:29:24` log: refineries: 'NoneType' object is not subscriptable
- `08:29:24` log: wrote 264123 bytes in 210.6 s
- `08:29:24` log: REPORT RequestId: 4088e56d-f079-402d-8637-81d00a050335	Duration: 210676.96 ms	Billed Duration: 210820 ms	Memory Size: 1536 MB	Max Memory Used: 226 MB	Init Duration: 142.14 ms	
- `08:29:24` run 1 in 211 s: {"engine": "justhodl-energy-map", "version": "1.1.0", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 264123, "refineries": null, "refinery_years": 0, "elapsed_seconds": 210.6}
- `08:36:21` log: refineries 2019: 132 from archive/2019/refcap19.xls
- `08:36:21` log: refineries 2020: 133 from archive/2020/refcap20.xls
- `08:36:21` log: refineries 2021: 127 from archive/2021/refcap21.xls
- `08:36:21` log: refineries 2022: 128 from archive/2022/refcap22.xls
- `08:36:21` log: refineries 2023: 126 from archive/2023/refcap23.xls
- `08:36:21` log: refineries: 'NoneType' object is not subscriptable
- `08:36:21` log: wrote 264123 bytes in 417.4 s
- `08:36:21` log: REPORT RequestId: ccf93c7e-b7d6-44e1-bcda-0233e1e9b6c3	Duration: 417401.03 ms	Billed Duration: 417402 ms	Memory Size: 1536 MB	Max Memory Used: 228 MB	
- `08:36:21` run 2 in 417 s: {"engine": "justhodl-energy-map", "version": "1.1.0", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 264123, "refineries": null, "refinery_years": 0, "elapsed_seconds": 417.4}
- `08:39:54` log: refineries 2019: 132 from archive/2019/refcap19.xls
- `08:39:54` log: refineries 2020: 133 from archive/2020/refcap20.xls
- `08:39:54` log: refineries 2021: 127 from archive/2021/refcap21.xls
- `08:39:54` log: refineries 2022: 128 from archive/2022/refcap22.xls
- `08:39:54` log: refineries 2023: 126 from archive/2023/refcap23.xls
- `08:39:54` log: refineries: 'NoneType' object is not subscriptable
- `08:39:54` log: wrote 264123 bytes in 212.2 s
- `08:39:54` log: REPORT RequestId: 1e5e91c1-6848-4fdf-8725-1ec6d0057b0f	Duration: 212255.14 ms	Billed Duration: 212256 ms	Memory Size: 1536 MB	Max Memory Used: 229 MB	
- `08:39:54` run 3 in 212 s: {"engine": "justhodl-energy-map", "version": "1.1.0", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 264123, "refineries": null, "refinery_years": 0, "elapsed_seconds": 212.2}
- `08:43:23` log: refineries 2019: 132 from archive/2019/refcap19.xls
- `08:43:23` log: refineries 2020: 133 from archive/2020/refcap20.xls
- `08:43:23` log: refineries 2021: 127 from archive/2021/refcap21.xls
- `08:43:23` log: refineries 2022: 128 from archive/2022/refcap22.xls
- `08:43:23` log: refineries 2023: 126 from archive/2023/refcap23.xls
- `08:43:23` log: refineries: 'NoneType' object is not subscriptable
- `08:43:23` log: wrote 264123 bytes in 208.8 s
- `08:43:23` log: REPORT RequestId: fe5c0894-d472-4820-9da9-23ac841863f4	Duration: 208842.22 ms	Billed Duration: 208843 ms	Memory Size: 1536 MB	Max Memory Used: 235 MB	
- `08:43:23` run 4 in 209 s: {"engine": "justhodl-energy-map", "version": "1.1.0", "ok": true, "period": "2026-10", "plants": 14922, "mapped": 12077, "years": 18, "left": 0, "doc_bytes": 264123, "refineries": null, "refinery_years": 0, "elapsed_seconds": 208.8}
- `08:43:23` period 2026-10 total 1423040 MW, read: US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.
- `08:43:23` by fuel {'oil': 32031, 'wind': 168006, 'hydro': 102284, 'gas': 584169, 'coal': 181648, 'nuclear': 103698, 'battery': 57626, 'solar': 175267, 'geothermal': 4092, 'biomass': 12508, 'other': 1711}
- `08:43:23` added 12m {'gas': 6782, 'battery': 17387, 'oil': 30, 'hydro': 4, 'solar': 29201, 'wind': 10632, 'biomass': 11, 'geothermal': 43} retiring 24m {'gas': 6470, 'coal': 12529, 'hydro': 6, 'oil': 194, 'biomass': 24, 'wind': 80, 'solar': 9, 'battery': 1} planned 24m {}
- `08:43:23` coverage {'generators': 28646, 'plants': 14922, 'mapped': 12077, 'years': ['2008-12', '2009-12', '2010-12', '2011-12', '2012-12', '2013-12', '2014-12', '2015-12', '2016-12', '2017-12', '2018-12', '2019-12', '2020-12', '2021-12', '2022-12', '2023-12', '2024-12', '2025-12']}
- `08:43:23` history [['2008-12', 1104485], ['2009-12', 1121685], ['2010-12', 1138563], ['2011-12', 1153147], ['2012-12', 1167995], ['2013-12', 1164023], ['2014-12', 1172577], ['2015-12', 1167365], ['2016-12', 1177184], ['2017-12', 1186943], ['2018-12', 1196488], ['2019-12', 1197917], ['2020-12', 1212241], ['2021-12', 1241578], ['2022-12', 1253748], ['2023-12', 1280555], ['2024-12', 1324740], ['2025-12', 1376741], ['2026-10', 1423040]]
- `08:43:23` states [['TX', 1116, 207923], ['CA', 1956, 110423], ['FL', 348, 81967], ['IL', 696, 53658], ['PA', 286, 53350], ['AZ', 209, 46074], ['NY', 1188, 44469], ['GA', 269, 43573], ['NC', 936, 40233], ['OK', 153, 37777], ['MI', 294, 36352], ['OH', 222, 36131]]
- `08:43:23` top [['Grand Coulee', 'WA', 'hydro', 6809.0, 33, None], ['Vogtle', 'GA', 'nuclear', 4658.0, 4, None], ['West County Energy Center', 'FL', 'gas', 4263.0, 12, None], ['Palo Verde', 'AZ', 'nuclear', 4209.6, 3, None], ['W A Parish', 'TX', 'coal', 4008.4, 9, None], ['Browns Ferry', 'AL', 'nuclear', 3854.0, 3, None], ['Bowen', 'GA', 'coal', 3498.6, 4, None], ['Crystal River', 'FL', 'gas', 3449.0, 8, '2034-06'], ['Barry', 'AL', 'gas', 3343.5, 12, None], ['Gibson', 'IN', 'coal', 3339.5, 5, None]]
- `08:43:23` outline states 49, points 12077
- `08:43:23` refineries: None
- `08:43:23` refinery history []
- `08:43:23` by padd None
- `08:43:23` owners []
- `08:43:23` changes None
- `08:43:23` placed None, not placed None, years missing None
- `08:43:23` largest []
- `08:43:23` ✗ refineries read back: None refineries, 0 years, None placed
- `08:43:23` ✗ map read back
- `08:43:23` installing playwright
- `08:43:30` desktop {"states":49,"plants":12077,"years":19,"flows":9,"st":51,"first":"TX1,116208 GWgas","tiles":"US power plant capacity1423 GWGas share41%Started in the last 12 months64.1 GWPlanned to retire within 2 years19.3 GW","status":"EIA generator list for 2026-10 · 14,922 plants, 12,077 on the map · built 2026-12-30 08:39 UTC","read":"US power plants hold 1,423 GW of capacity (gas 41%, coal 13%, solar 12%); 64.1 GW started in the last 12 months, mostly solar (29.2 GW); 19.3 GW is planned to retire in the next two years.","nan":false,"wide":0}
- `08:43:30` ✅ desktop: 49 state shapes, 12077 plants, 19 years, 51 states (first TX1,116208 GWgas)
- `08:43:31` ✗ desktop: nuclear filter (all 12077)
