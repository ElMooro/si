## A. series for search and charts

**Status:** failure  
**Duration:** 29.0s  
**Finished:** 2026-12-22T17:15:12+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15606_alts_vs_btc_proof.py", line 100, in main
    x = page.evaluate(STATE_JS)
        ^^^^^^^^^^^^^^^^^^^^^^^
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
playwright._impl._errors.Error: Page.evaluate: Execution context was destroyed, most likely because of a navigation.

```

## Log
- `17:14:53` ✅ altsbtc: 96 series, [('Altcoin breadth', 29), ('Gauges', 5), ('Market value', 6), ('Dominance', 29), ('Crypto ratios', 9), ('Macro ratios', 18)]
- `17:14:53` ✅ cryptovenues: 203 series, [('Liquidations', 203)]
- `17:14:53` ✅ defillama: 173 series, [('Value locked (TVL)', 1), ('Value locked by chain', 40), ('Value locked by protocol', 30), ('Stablecoins', 32), ('Stablecoins by coin', 25), ('Volume, fees and revenue', 5), ('DEX volume by chain', 40)]
## B. the page

- `17:14:54` ✅ justhodl.ai serves the page
- `17:14:54` installing playwright
