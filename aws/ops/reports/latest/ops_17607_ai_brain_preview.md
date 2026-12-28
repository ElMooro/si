- `16:10:36` installing playwright
- `16:10:43` desktop test wide 0 errors [] bad []
**Status:** failure  
**Duration:** 38.9s  
**Finished:** 2026-12-28T16:11:15+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17607_ai_brain_preview.py", line 75, in main
    shots["%s-%s-%s" % (label, which, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=58 if scale == 1 else 36)
                                            ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 13267, in screenshot
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 125, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 394, in finish
    raise e from None
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 353, in finish
    result = await zone.run_async(lambda: awaitable)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 58, in run_async
    return await func()
           ^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/locator.py", line 728, in screenshot
    return await self._with_element(
           ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/locator.py", line 175, in _with_element
    return await task(handle, deadline - monotonic_time() if deadline else 0)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/element_handle.py", line 456, in screenshot
    result = await self._element_channel.screenshot(
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 410, in _mapped
    return mapper(await awaitable)
                  ^^^^^^^^^^^^^^^
playwright._impl._errors.TimeoutError: Locator.screenshot: Timeout 29978.751999999993ms exceeded.
Call log:
  - taking element screenshot
  - waiting for fonts to load...
  - fonts loaded
  - attempting scroll into view action
    2 × waiting for element to be stable
      - element is not visible
    - retrying scroll into view action
    - waiting 20ms
    2 × waiting for element to be stable
      - element is not visible
    - retrying scroll into view action
      - waiting 100ms
    58 × waiting for element to be stable
       - element is not visible
     - retrying scroll into view action
       - waiting 500ms


```

## Log
- `16:10:43` {"s-brain": "What your brain taught it\nIt has read your whole brain: 892 notes, 20,760 words.\n\n292 of them say that one thing leads to another. That gave 229 different ideas, and 20 of the 173 it could test held up on JustHodl\u2019s data. New notes are read four times a day.\n\nNotes read\n892\n300 are about markets but say nothing it can test, 300 are about other things\nIdeas found\n229\n55 stand in more than one note\nHeld up\n20\nonly these may touch a prediction\nRead today\n900\n200 new ideas\nWhat your notes say moves what\n\nEach number is how many times your notes say that the row moves the column. The more often, the stronger the color.\n\nWHEN THIS MOVES\tTHE S&P 500\tA MARKET CRASH\tBITCOIN\tINFLATION\tTHE FED FUNDS RATE\tLONG TREASURIES\tBANK RESERVES\tA RECESSION\tEMERGING MARKET STOCKS\tGOLD\tTHE DOLLAR\tREPO ABOVE THE FED FUNDS RATE\nTHE TREASURY'S CASH\t2\t\t2\t5\t5\t7\t1\t\t\t3\t\t\nTHE 10-YEAR MINUS 2-YEAR CURVE\t3\t1\t3\t1\t2\t1\t3\t3\t"}
- `16:10:45` desktop live wide 0 errors [] bad []
- `16:10:45` {"s-brain": "What your brain taught it\n  What your notes say moves what\n  Your ideas, tested on history\n  Giving your brain more weightUnderstood, but JustHodl can\u2019t test it yet"}
