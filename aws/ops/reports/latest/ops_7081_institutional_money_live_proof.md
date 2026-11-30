# 7081 - Institutional money on the live site, in a real browser, 2026-11-30T05:26+00:00

**Status:** failure  
**Duration:** 36.9s  
**Finished:** 2026-11-30T05:26:55+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7081_institutional_money_live_proof.py", line 167, in main
    page.click('[data-im-toggle="i-bought"]')
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 16300, in click
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 124, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/page.py", line 1125, in click
    return await self._main_frame.click(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/frame.py", line 587, in click
    return await self._channel.click(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 387, in finish
    raise e from None
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 352, in finish
    result = await zone.run_async(lambda: awaitable)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 58, in run_async
    return await func()
           ^^^^^^^^^^^^
playwright._impl._errors.TimeoutError: Page.click: Timeout 30000ms exceeded.
Call log:
  - waiting for locator("[data-im-toggle=\"i-bought\"]")


```

## Log
- `05:26:19` in the bucket: institutions 2026-06-30 against 2026-03-31, generated 2026-11-30T04:22:55+00:00 (8857 managers); funds as of 2026-11-27, generated 2026-11-30T05:21:33+00:00 (7392 funds)
## 1. What the site serves

- `05:26:19` ✅ the page is served (after 0 s) and names its script at ['/jh-institutional-money.js?v=4db74c69']; chart.html carries the new cache tag
- `05:26:19` ✅ the script as served kept its data colours (61518 bytes): the site build did not recolour it
- `05:26:20` ✅ the site hands out the two engines' documents of 2026-11-30T04:22:55+00:00 and 2026-11-30T05:21:33+00:00
- `05:26:20` installing playwright
## 2. Institutions

- `05:26:25` script as loaded: ['https://justhodl.ai/jh-institutional-money.js?v=4db74c69']
- `05:26:25` as of: 
- `05:26:25` tiles: []
- `05:26:25` ✗ the totals on the page are the document's: 8,857 managers, $74.97T held, $5.97T bought, $5.24T sold, +$729B net
- `05:26:25` ✗ 0 cards, every list named (0 of 21); the sector picture draws 0 solid bars (bought) and 0 hatched (sold); nothing overflows; no page error []
