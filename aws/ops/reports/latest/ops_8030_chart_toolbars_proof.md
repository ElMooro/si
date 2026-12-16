- `16:41:08` installing playwright
- `16:41:41` main chart live after 1 load(s)
**Status:** failure  
**Duration:** 76.5s  
**Finished:** 2026-12-16T16:42:24+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8030_chart_toolbars_proof.py", line 114, in main
    page.click("#jhcs [data-go=pro]")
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
  - waiting for locator("#jhcs [data-go=pro]")
    - locator resolved to <button type="button" data-go="pro" role="menuitem">…</button>
  - attempting click action
    2 × waiting for element to be visible, enabled and stable
      - element is visible, enabled and stable
      - scrolling into view if needed
      - done scrolling
      - <button class="tab " data-id="QQQ">…</button> from <div id="tabbar" class="tabs">…</div> subtree intercepts pointer events
    - retrying click action
    - waiting 20ms
    2 × waiting for element to be visible, enabled and stable
      - element is visible, enabled and stable
      - scrolling into view if needed
      - done scrolling
      - <button class="tab " data-id="QQQ">…</button> from <div id="tabbar" class="tabs">…</div> subtree intercepts pointer events
    - retrying click action
      - waiting 100ms
    58 × waiting for element to be visible, enabled and stable
       - element is visible, enabled and stable
       - scrolling into view if needed
       - done scrolling
       - <button class="tab " data-id="QQQ">…</button> from <div id="tabbar" class="tabs">…</div> subtree intercepts pointer events
     - retrying click action
       - waiting 500ms


```

## Log
- `16:41:41` main facts: {"qb": true, "qbRect": [360, 842, 687, 32], "quick": 18, "afterRanges": true, "clock": "16:41:41 UTC", "sw": true, "swRect": [254, 9, 118, 34], "swText": "Main chart\nSaved\n\u25be", "look": true, "kit": true, "rail": 22}
- `16:41:42` rail after quick fib: Fib / Gann
- `16:41:50` search chips: ['all:rgb(0, 0, 0)', 'stocks:rgb(0, 229, 255)', 'funds:rgb(179, 136, 255)', 'futures:rgb(255, 176, 0)', 'forex:rgb(100, 255, 218)', 'crypto:rgb(255, 145, 0)', 'indices:rgb(255, 64, 129)', 'bonds:rgb(255, 234, 0)', 'economy:rgb(118, 255, 3)', 'options:rgb(224, 64, 251)', 'datasets:rgb(64, 196, 255)', 'files:rgb(158, 158, 158)']
