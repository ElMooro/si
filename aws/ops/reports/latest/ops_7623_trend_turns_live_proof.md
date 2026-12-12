# ops 7623 - the trend turns page, live, in a real browser (read only)

**Status:** failure  
**Duration:** 17.3s  
**Finished:** 2026-12-12T19:22:50+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7623_trend_turns_live_proof.py", line 181, in main
    link = page.evaluate("() => !!document.querySelector('.jlh-lede a[href=\"/trend-turns.html\"]')")
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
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

## Data

| econ | generated | markets | month |
|---|---|---|---|
| 63.0 | 2026-12-12T19:20:37.990275+00:00 | 24.3 | 2026-10 |

## Log
## 1. the site serves the page, its module and the document

- `19:22:33` ✅ the site serves trend-turns.html, jh-trend-turns.js, the long view with its link, and data/trend-turns.json
- `19:22:34` installing playwright
## 2. desktop width

- `19:22:40` status: 141 of 141 measures read. Latest full month Oct 2026 (Nov 2026 has 21 measures so far; Dec 2026 has 9 measures so far, so it is not counted yet). Updated 2026-12-12 19:20 UTC.
- `19:22:40`    tile: S&P 500, YEAR CHANGE +3.2% Dec 2026; year change above zero but moving back for 6 months
- `19:22:40`    tile: ECONOMY IMPROVING 63% of 54 economic measures in Oct 2026 (three months earlier 41%). When it sat at 50 to 65%, the S&P 500 rose 85% of the time over the next year, +11.9% on average.
- `19:22:40`    tile: MARKETS IMPROVING 24% of market prices and spreads in Oct 2026
- `19:22:40`    tile: TURNS IN THE LAST SIX MONTHS 4 good · 7 bad held three months; 5 more in yields, currencies and oil
- `19:22:40`    tile: WAITING AND LOSING STEAM 24 · 23 crossed zero in the last three months · moving back toward zero for three months or more
- `19:22:40` rows: recent 41, board 173, losing steam 23, gaining 4; chart years ['1996', '2024']
- `19:22:40` ✅ 5 tiles
- `19:22:40` ✅ both charts drawn
- `19:22:40` ✅ the breadth chart starts in 1996
- `19:22:40` ✅ firstRecent: the S&P 500 first (spx)
- `19:22:40` ✅ firstBoard: the S&P 500 first (spx)
- `19:22:40` ✅ firstLosing: the S&P 500 first (spx)
- `19:22:40` ✅ the board lists 173 rows
- `19:22:40` ✅ no broken values on the page
- `19:22:40` ✅ nothing off the side (0 px)
- `19:22:40` ✅ pointing at the chart shows a month: Sep 2011
economy improving
43%
markets
6%
measures above a year ago, good way
53%
- `19:22:43` buttons: [('[data-tt-span="2016-01"]', 1, 173, 41, 'spx'), ('[data-tt-mkt]', 1, 173, 41, 'spx'), ('[data-tt-board="economy"]', 1, 131, 41, 'spx'), ('[data-tt-board="waiting"]', 1, 42, 41, 'spx'), ('[data-tt-recent="12"]', 1, 42, 71, 'spx'), ('[data-tt-board="all"]', 1, 173, 71, 'spx')]
- `19:22:43` ✅ spans, markets and board filters redraw with the S&P 500 on top
- `19:22:45` ✅ a click on gbp opens its long view next to the S&P 500 (2 cards, 2 drawn)
- `19:22:45` ✅ no script error
## 3. a phone's width

- `19:22:48` ✅ on a phone the page draws and nothing runs off the side (0 px)
- `19:22:49` ✅ no script error on the phone
## 4. the long view on an engine page links here

