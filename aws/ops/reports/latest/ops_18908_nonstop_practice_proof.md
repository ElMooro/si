- `18:30:50` ✅ the page's file counts computers and names none: ['computers', 'day', 'on', 'open', 'speed']
- `18:30:50` desk {"day": 24, "open": 236, "on": 0, "computers": 1, "speed": 0}; web rules 36; to read 24; news 0
**Status:** failure  
**Duration:** 9.8s  
**Finished:** 2026-12-27T18:31:00+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_18908_nonstop_practice_proof.py", line 47, in main
    if page.evaluate("() => document.documentElement.getAttribute('data-cd-ready')") == "1":
       ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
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
- `18:30:50` installing playwright
- `18:30:59` ✅ desktop: whole, no sideways scroll, no script error []
- `18:30:59` ✅ desktop, practice at home: §7Nonstop practice on your computers
None of your computers is practicing now.

24 answers came from your computers in the last day. The switch is on this page in the Windows app, one for each computer.
- `18:30:59` desktop, web: §13What it reads on the web 36 rules noted

It reads official documentation, release notes and open textbooks that may be reused, and notes short rules in its own words. A rule is used only after it helped in trials.

Day	For	The rule, in its own words	Read in	In use
Dec 27	PHP	Callback registered with CURLOPT_READFUNCTION now throws a ValueError for non-zero integer returns.	PHP's own upgrade notes
PHP licence	waits for trials
Dec 27	PHP	COM objects cannot be cloned due to ill-defined cloning behavior.	PHP's own upgrade notes
PHP licence	waits for trials
Dec 27	PHP	By-reference foreach loops may now visit previously skipped elements after array compaction.	PHP's own upgrade notes
PHP licence	waits for trials
Dec 27	Tables of data (pandas)	Different data types use different sentinel values for missing data, which can change the original data type.	pandas' own documentation
BSD 3-Clause	waits for trials
Dec 27	Tables of data (pandas)	Be aware that `None` is considered a missing value by `isna` and `notna`.	pandas' own documentation
BSD 3-Clause	waits for trials
Dec 27	Tables of data (
