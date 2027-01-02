# ops 7566 - unemployment: the engine's fix deployed and run, then the page on the live site

**Status:** failure  
**Duration:** 529.1s  
**Finished:** 2026-12-12T05:02:43+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7566_unemployment_page_live_proof.py", line 291, in main
    snap(page, "11-phone", quality=55)
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7566_unemployment_page_live_proof.py", line 171, in snap
    shots[name] = page.screenshot(type="jpeg", quality=quality)
                  ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 20506, in screenshot
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 125, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/page.py", line 1058, in screenshot
    result = await self._channel.screenshot(
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 410, in _mapped
    return mapper(await awaitable)
                  ^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 394, in finish
    raise e from None
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 353, in finish
    result = await zone.run_async(lambda: awaitable)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 58, in run_async
    return await func()
           ^^^^^^^^^^^^
playwright._impl._errors.Error: Page.screenshot: Protocol error (Page.captureScreenshot): Unable to capture screenshot
Call log:
  - taking page screenshot
  - waiting for fonts to load...
  - fonts loaded


```

## Log
## 0. the engine

- `04:58:27` code of 2026-12-12T04:58:20
- `04:58:27` ✅ deployed code is the repository's
- `05:02:12` ran in 225 s: {"ok": true, "data_month": "2026-11", "counts": {"countries": 195, "monthly": 49, "quarterly": 20, "yearly": 126, "states": 52, "us_measures": 60}, "signals": 0, "rising": ["Mexico", "Bulgaria", "Malta", "Poland", "Cyprus", "Germany", "Norway", "Australia", "Dominican Republic", "Switzerland", "Puerto Rico", "Costa Rica"]}
- `05:02:12` ✅ the run answered ok
- `05:02:12` ✅ Kosovo is one row (1)
- `05:02:12` ✅ every country has its name
- `05:02:12` data month 2026-11; counts {"countries": 195, "monthly": 49, "quarterly": 20, "yearly": 126, "states": 52, "us_measures": 60}
## 1. the site serves the page

- `05:02:12` ✅ the site serves unemployment.html, its script, the state outlines and the chart engine with the Unemployment button
- `05:02:13` installing playwright
## 2. the page

- `05:02:17` status: US unemployment is 4.0% in November 2026 (−0.5 points on the year, falling). 195 countries (49 monthly, 20 quarterly, 126 yearly) and 52 states. Rising on the year: Mexico, Bulgaria, Malta, Poland, Cyprus, Germany, Norway, Australia and 17 more. States past the Sahm-style 0.50 line: Hawaii, Alabama, Oklahoma, Minnesota, New Mexico, Arizona, Connecticut, Puerto Rico. Built 2026-12-12 04:58 UTC.
- `05:02:17`    tile: UNITED STATES 4.0% Nov 2026 · −0.1 on the month · −0.5 on the year · Falling
- `05:02:17`    tile: SAHM RULE, REAL TIME −0.03 Nov 2026 · 0.50 or more has marked every US recession since 1970
- `05:02:17`    tile: U-6, THE BROADEST RATE 7.5% Adds discouraged workers and part-timers who want full time · −1.2 on the year
- `05:02:17`    tile: JOB OPENINGS PER UNEMPLOYED 1.09 Oct 2026 · above 1 means more openings than people looking
- `05:02:17`    tile: INITIAL JOBLESS CLAIMS 193k Week to Dec 5, 2026 · 4-week average 192k · −13.9% on a year ago
- `05:02:17`    tile: CONTINUING CLAIMS 1.66m Week to Nov 28, 2026 · 4-week average 1.71m · −11.2% on a year ago
- `05:02:17`    tile: EURO AREA 6.6% Oct 2026 · +0.3 on the year · Rising · Eurostat
- `05:02:17`    tile: EUROPEAN UNION 6.2% Oct 2026 · +0.2 on the year · Steady · Eurostat
- `05:02:17`    tile: OECD 5.0% Oct 2026 · −0.0 on the year · Steady · OECD harmonised
- `05:02:17`    tile: G7 4.5% Oct 2026 · −0.1 on the year · Steady · OECD harmonised
- `05:02:17`    tile: HONG KONG 3.8% Oct 2026 · 0.0 on the year · Steady · Hong Kong C&SD (seasonally adjusted, 3 months)
- `05:02:17`    tile: CHILE 9.9% Sep 2026 · +1.5 on the year · Rising fast · OECD harmonised
- `05:02:17`    tile: PERU (LIMA) 4.4% Oct 2026 · −1.6 on the year · Falling · BCRP, Lima Metropolitana (3 months)
- `05:02:17`    tile: SOUTH KOREA 2.5% Oct 2026 · −0.2 on the year · Steady · OECD harmonised
- `05:02:17` ✗ 14 tiles, the United States first
- `05:02:17` ✅ the world map draws 173 shapes; layers: ['Hide the map', 'Unemployment rate', 'Change on the year', 'Youth rate', 'Sahm-style gap', 'World', 'Europe', 'Asia Pacific', 'Americas', 'Middle East and Africa', 'Red / green', 'Orange / blue', 'Show all 15', 'Show all 15', 'Show all 15', 'Show all 15', '▸\nEvery country in a table\n195 countries · sorts both ways on every column · CSV']
- `05:02:17` ✅ every country: the United States, then the aggregates: ['USA', 'EA', 'EU', 'OECD', 'G7', 'QAT']
- `05:02:17` ✅ then 191 countries lowest rate first ([0.1, 0.3, 0.4] ... [34.2, 60.6])
- `05:02:17` ✅ 52 states lowest rate first ([2, 2.2, 2.5] ... [5.4, 6.1])
- `05:02:17` ✅ the state map: 51 shapes, 51 labels
- `05:02:17` ✅ every US measure: 56 rows in 8 groups; 4 weekly claims rows
- `05:02:17` ✅ Hong Kong, Chile, Peru, Korea: ['HKG', 'CHL', 'PER', 'KOR'] (9 chart lines)
- `05:02:17` ✅ Europe: 36 rows
- `05:02:17` ✅ charts drawn: {'us': 2, 'sahm': 1, 'claims': 2, 'pick': 1, 'state': 4, 'country': 2}
- `05:02:17` ✗ sources: U.S. Bureau of Labor Statistics and U.S. Department of Labor, through FRED (Federal Reserve Bank of St. Louis) Eurostat, Unemployment by sex and age, monthly data (une_rt_m) OECD, Monthly unemployment rates (harmonised) International Labour Organization, ILOSTAT Census and Statistics Department, Hong Kong (table 210-06101) Banco Central de Reserva del Perú, BCRPData (Lima Metropolitana employment)
- `05:02:17` ✗ nothing off the side (46 px), no sign-in gate
- `05:02:20` world map layers: [('rate', 171), ('chg', 171), ('youth', 173), ('gap', 171)]
- `05:02:23` ✅ each state layer redraws: [('chg', 51), ('gap', 51), ('claims', 51), ('rate', 51)]
- `05:02:27` ✅ each span redraws the charts: [('5', 2), ('all', 2), ('10', 2)]
- `05:02:28` ✗ pickers redraw: CALIFORNIA AGAINST THE US / GERMANY: MONTH BY MONTH / U-6 RATE (UNEMPLOYED + MARGINALLY ATTACHED + PART TIME FOR ECONOMIC REASONS)
- `05:02:29` ✗ clicking Texas in the table charts it: TEXAS AGAINST THE US
- `05:02:29` ✅ no script error on the page
## 3. the chart's Unemployment button

- `05:02:30` ✅ the Unemployment button sits right after Industries (67 desk buttons)
- `05:02:42` ✅ the button opens the page in the chart's workspace (/unemployment.html)
- `05:02:42` ✅ inside the chart the page draws, the United States first: {'rows': 199, 'first': 'USA'}
- `05:02:42` ✅ no script error on the chart
## 4. a phone's width

- `05:02:43` ✗ on a phone nothing runs off the side (381 px; tables scroll inside their boxes)
