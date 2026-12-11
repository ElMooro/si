# ops 7472 - month-by-month charts on the Taiwan, global cycle and Korea pages, in a real browser (read only)

**Status:** failure  
**Duration:** 19.7s  
**Finished:** 2026-12-11T21:23:21+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7472_month_charts_browser_proof.py", line 183, in main
    snap(page, key + "-2-phone", P["section"], quality=55)
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7472_month_charts_browser_proof.py", line 118, in snap
    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 17106, in evaluate
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 125, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/page.py", line 895, in evaluate
    return await self._main_frame.evaluate(expression=expression, arg=arg)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/frame.py", line 380, in evaluate
    result = await self._channel.evaluateExpression(
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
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
playwright._impl._errors.Error: Page.evaluate: Execution context was destroyed, most likely because of a navigation

```

## Log
- `21:23:01` Taiwan reading: version 1.1.0, month 2026-11, history 155 months from 2014-01
- `21:23:02` Global cycle history: engine 3.0.5, 276 months, last 2026-12 cli 98.69
## 1. the site serves the pages

- `21:23:03` ✅ the site serves the three pages, the chart kit, and the chart engine with the Korea chips button
- `21:23:03` installing playwright
## 2. /taiwan-revenue.html

- `21:23:07` status: November 2026 is the last whole month: 1,990 companies, history from January 2013. Revenue as each company filed it, in New Taiwan dollars. Source: Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies (Open Gove
- `21:23:07`    tw-sales: {"lines": 2, "bands": 0, "credit": "Source: Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies (Open Government Data License, version 1.0 (Taiwan))", "links": [], "end": ["NT$6.80tn Nov 26", "NT$6.79tn Nov 26"]}
- `21:23:07`    tw-cycle: {"lines": 4, "bands": 3, "credit": "Source: Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies (Open Government Data License, version 1.0 (Taiwan))", "links": [], "end": ["+69.7% Nov 26", "+64.2% Nov 26", "+64.1% Nov 26", "+49.1% Nov 26"]}
- `21:23:07`    tw-mix: {"lines": 3, "bands": 0, "credit": "Source: Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies (Open Government Data License, version 1.0 (Taiwan))", "links": [], "end": ["NT$4.35tn Nov 26", "NT$1.73tn Nov 26", "NT$1.07tn Nov 26"]}
- `21:23:07`    tw-breadth: {"lines": 2, "bands": 0, "credit": "Source: Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies (Open Government Data License, version 1.0 (Taiwan))", "links": [], "end": ["98.1% Nov 26", "71.0% Nov 26"]}
- `21:23:07` ✅ all four charts are drawn: {'tw-sales': 2, 'tw-cycle': 4, 'tw-mix': 3, 'tw-breadth': 2}
- `21:23:07` ✅ every chart names its source (Source: Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies (Open Gove)
- `21:23:07` ✅ the chart kit is styled and offers three spans: ['5', '10*', 'all']
- `21:23:09` ✅ each span redraws the charts: [('5', True, ['5*', '10', 'all']), ('all', True, ['5', '10', 'all*']), ('10', True, ['5', '10*', 'all'])]
- `21:23:10` ✅ moving over a chart shows that month's figures: February 2024 Each month NT$2.83tn Three-month average NT$3.19tn
- `21:23:10` ✅ Open the whole history: 155 rows (was 24); 155 of 155 months
- `21:23:10` ✅ the Taiwan charts run on the engine's whole history (155 months), the cycle chart with its four groups
- `21:23:10` ✅ nothing off the side (0 px)
- `21:23:10` ✅ no script error
- `21:23:12` ✅ on a phone the charts draw and nothing runs off the side (0 px)
- `21:23:12` ✅ no script error on the phone
## 3. /global-cycle.html

- `21:23:13` status: 276 months, January 2004 to December 2026 · world index 98.69 in December 2026, −0.56 in three months · written 2026-12-11 12:02 UTC
- `21:23:13`    gc-world: {"lines": 1, "bands": 5, "credit": "Source: JustHodl global business cycle model, engine version 3.0.5, synthetic, from public survey, activity, financial, trade and equity series \u00b7 2026-12-11", "links": [], "end": ["98.7 Dec 26"]}
- `21:23:13`    gc-breadth: {"lines": 2, "bands": 0, "credit": "Source: JustHodl global business cycle model, engine version 3.0.5, synthetic, from public survey, activity, financial, trade and equity series \u00b7 2026-12-11", "links": [], "end": ["46.6% Dec 26", "41.2% Dec 26"]}
- `21:23:13`    gc-regions: {"lines": 4, "bands": 0, "credit": "Source: JustHodl global business cycle model, engine version 3.0.5, synthetic, from public survey, activity, financial, trade and equity series \u00b7 2026-12-11", "links": [], "end": ["100.4 Dec 26", "100.1 Dec 26", "100.1 Dec 26", "96.1 Dec 26"]}
- `21:23:13`    gc-phases: {"lines": 4, "bands": 0, "credit": "Source: JustHodl global business cycle model, engine version 3.0.5, synthetic, from public survey, activity, financial, trade and equity series \u00b7 2026-12-11", "links": [], "end": ["36.0% Dec 26", "30.8% Dec 26", "17.4% Dec 26", "15.8% Dec 26"]}
- `21:23:13` ✅ all four charts are drawn: {'gc-world': 1, 'gc-breadth': 2, 'gc-regions': 4, 'gc-phases': 4}
- `21:23:13` ✅ every chart names its source (Source: JustHodl global business cycle model, engine version 3.0.5, synthetic, from public survey, activity, financial, trade and equity series · 2026-12-11)
- `21:23:13` ✅ the chart kit is styled and offers three spans: ['5', '10*', 'all']
- `21:23:15` ✅ each span redraws the charts: [('5', True, ['5*', '10', 'all']), ('all', True, ['5', '10', 'all*']), ('10', True, ['5', '10*', 'all'])]
- `21:23:16` ✅ moving over a chart shows that month's figures: July 2023 World, GDP-weighted 94.00
- `21:23:17` ✅ Open the whole history: 276 rows (was 24); 276 of 276 months
- `21:23:17` ✅ the global charts cover every month since 2004: 276 months, January 2004 to December 2026 · world index 98.69 in December 2026, −0.56 in three months · written 2026-12-11 12:02 UTC
- `21:23:17` ✅ the world index's months under 100 are shaded
- `21:23:17` ✅ nothing off the side (0 px)
- `21:23:17` ✅ no script error
- `21:23:18` ✅ on a phone the charts draw and nothing runs off the side (0 px)
- `21:23:19` ✅ no script error on the phone
## 4. /korea-trade.html

- `21:23:20` status: November 2026 is the newest month released, on 1 December 2026 · Korea exported $121.6bn in 2026-11, +100.2% on the year; semiconductors $63.0bn, +264.9%, 51.8% of the total · Checked 11 December 2026.
- `21:23:20`    kt-chips: {"lines": 4, "bands": 0, "credit": "Source: Ministry of Trade, Industry and Resources, Republic of Korea, monthly exports and imports releases, through November 2026 \u00b7 the ministry's press board", "links": ["https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"], "end": ["$63.0bn Nov 26", "$58.7bn Nov 26"]}
- `21:23:20`    kt-growth: {"lines": 4, "bands": 0, "credit": "Source: Ministry of Trade, Industry and Resources, Republic of Korea, monthly exports and imports releases, through November 2026 \u00b7 the ministry's press board", "links": ["https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"], "end": ["+264.9% Nov 26", "+100.2% Nov 26"]}
- `21:23:20`    kt-share: {"lines": 2, "bands": 0, "credit": "Source: Ministry of Trade, Industry and Resources, Republic of Korea, monthly exports and imports releases, through November 2026 \u00b7 the ministry's press board", "links": ["https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"], "end": ["51.8% Nov 26"]}
- `21:23:20`    kt-memory: {"lines": 2, "bands": 0, "credit": "Source: Ministry of Trade, Industry and Resources, Republic of Korea, monthly exports and imports releases, through November 2026 \u00b7 the ministry's press board", "links": ["https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"], "end": ["$51.0 Nov 26", "$28.2 Nov 26"]}
- `21:23:20` ✅ all four charts are drawn: {'kt-chips': 4, 'kt-growth': 4, 'kt-share': 2, 'kt-memory': 2}
- `21:23:20` ✅ every chart names its source (Source: Ministry of Trade, Industry and Resources, Republic of Korea, monthly exports and imports releases, through November 2026 · the ministry's press board)
- `21:23:20` ✅ each chart links the ministry's own press board (4 links)
- `21:23:20` ✅ Open the whole history: 27 rows (was 18); 27 of 27 months
- `21:23:20` ✅ nothing off the side (0 px)
- `21:23:20` ✅ no script error
- `21:23:21` ✅ on a phone the charts draw and nothing runs off the side (0 px)
