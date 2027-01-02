## 1. site serves the new files

**Status:** failure  
**Duration:** 17.1s  
**Finished:** 2026-12-19T16:17:14+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_12000_tool_icons_drag_live.py", line 91, in <module>
    page.evaluate("() => { try { localStorage.removeItem('jh_navicons'); } catch (e) {} }")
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
- `16:16:57` ✅ justhodl.ai serves jh-tool-cats.js and the side drawer with the icon tiles
- `16:16:57` installing playwright
## desktop

- `16:17:09` ✅ desktop: the side drawer opens
- `16:17:09` ✅ desktop: under GO sit Chart and the six tools category icons, in order: ['home', 't-risk', 't-timing', 't-picks', 't-score', 't-alloc', 't-turns']
- `16:17:10` ✅ desktop: Picking models opens its pages: {'title': 'Picking models×', 'links': 11}
- `16:17:11` ✅ desktop: a mouse drag moves Turns & cycles to the first place and keeps it: ['t-turns', 'home', 't-risk', 't-timing', 't-picks', 't-score', 't-alloc'], saved {'order': ['t-turns', 'home', 't-risk', 't-timing', 't-picks', 't-score', 't-alloc'], 'ts': 1797697031177}, still on the page True
- `16:17:12` ✅ desktop: after a reload the icons stay where they were put: ['t-turns', 'home', 't-risk', 't-timing', 't-picks', 't-score', 't-alloc']
- `16:17:13` ✅ desktop: Default icon order puts every icon back: ['home', 't-risk', 't-timing', 't-picks', 't-score', 't-alloc', 't-turns']
- `16:17:13` ✅ desktop: no page errors []
## phone-390

