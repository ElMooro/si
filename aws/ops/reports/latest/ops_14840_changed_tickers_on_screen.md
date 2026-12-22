# ops 14840 - changed tickers on the live site

**Status:** failure  
**Duration:** 97.9s  
**Finished:** 2026-12-22T16:28:48+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_14840_changed_tickers_on_screen.py", line 90, in main
    asyncio.run(look(r, bad))
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/asyncio/runners.py", line 195, in run
    return runner.run(main)
           ^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/asyncio/runners.py", line 118, in run
    return self._loop.run_until_complete(task)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/asyncio/base_events.py", line 691, in run_until_complete
    return future.result()
           ^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_14840_changed_tickers_on_screen.py", line 55, in look
    await pg.click('.wl-row[data-id="NYSE:BK"] .wl-tk', timeout=8000)
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/async_api/_generated.py", line 16379, in click
    await self._impl_obj.click(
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
playwright._impl._errors.TimeoutError: Page.click: Timeout 8000ms exceeded.
Call log:
  - waiting for locator(".wl-row[data-id=\"NYSE:BK\"] .wl-tk")
    - locator resolved to <span class="wl-tk">…</span>
  - attempting click action
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
    - waiting 20ms
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 100ms
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 500ms
      - waiting for element to be visible, enabled and stable
    - element was detached from the DOM, retrying
      - locator resolved to <span class="wl-tk">…</span>
    - attempting click action
      - waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 20ms
      - waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 100ms
      - waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 100ms
      - waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 500ms
      - waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 500ms
    4 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 500ms
    - waiting for element to be visible, enabled and stable
  - element was detached from the DOM, retrying
    - locator resolved to <span class="wl-tk">…</span>
  - attempting click action
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
    - waiting 20ms
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 100ms
    - waiting for element to be visible, enabled and stable
    - element is not visible
  - retrying click action
    - waiting 500ms
    - waiting for element to be visible, enabled and stable
  - element was detached from the DOM, retrying
    - locator resolved to <span class="wl-tk">…</span>
  - attempting click action
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
    - waiting 20ms
    2 × waiting for element to be visible, enabled and stable
      - element is not visible
    - retrying click action
      - waiting 100ms


```

## Log
- `16:27:10` justhodl-data-proxy.raafouis.workers.dev/data/ticker-changes.json: ['schema', 'engine', 'version', 'generated_at']
- `16:27:11` justhodl-data-proxy.raafouis.workers.dev/data/tv-watchlists.json: ['generated_at', 'source', 'n_lists', 'lists']
- `16:27:11` justhodl.ai/data/ticker-changes.json: ['schema', 'engine', 'version', 'generated_at']
- `16:27:14` AMEX:AMOM > AIED series to ['2026-12-22', 54.238] None
- `16:27:15` AMEX:CLTL > TBLL series to ['2026-12-22', 105.3526] None
- `16:27:16` AMEX:FILL > POWR series to ['2026-12-22', 24.1282] None
- `16:27:17` AMEX:GBF > AGGM series to ['2026-12-22', 100.11827] None
- `16:27:18` AMEX:HYXU > EUHY series to ['2026-12-22', 51.2] None
- `16:27:19` AMEX:NUSI > QQQH series to ['2026-12-22', 51.575] None
- `16:27:20` AMEX:PBS > GGME series to ['2026-12-22', 61.545] None
- `16:27:21` AMEX:PHB > IFLN series to ['2026-12-22', 16.93] None
- `16:27:21` AMEX:PIN > IMVP series to ['2026-12-22', 20.6288] None
- `16:27:22` AMEX:RGI > RSPN series to ['2026-12-22', 60.42] None
- `16:27:23` AMEX:SFIG > QSIG series to ['2026-12-22', 47.55] None
- `16:27:24` AMEX:STLG > GARP series to ['2026-12-22', 75.2722] None
- `16:27:25` AMEX:WFHY > QHY series to ['2026-12-22', 44.085] None
- `16:27:25` AMEX:WFIG > QIG series to ['2026-12-22', 42.71] None
- `16:27:26` CBOE:FIBR > SYSB series to ['2026-12-22', 84.4901] None
- `16:27:26` CBOE:HYXU > EUHY series to ['2026-12-22', 51.2] None
- `16:27:27` NASDAQ:AMRK > GOLD series to ['2026-12-22', 37.84] None
- `16:27:28` NASDAQ:BJK > GENZ series to ['2026-12-22', 37.96] None
- `16:27:29` NASDAQ:GXTG > GXDW series to ['2026-12-22', 23.68] None
- `16:27:30` NASDAQ:PLW > GOVI series to ['2026-12-22', 25.8501] None
- `16:27:31` NASDAQ:PSKY > SKYD series to ['2026-10-05', 9.775] None
- `16:27:32` NASDAQ:RNLC > SHRY series to ['2026-12-22', 46.755] None
- `16:27:32` NASDAQ:RNSC > FSGS series to ['2026-12-22', 31.7] None
- `16:27:33` NYSE:BK > BNY series to ['2026-12-22', 140.24] None
- `16:27:34` NYSE:CEIX > CNR series to ['2026-12-22', 78.4839] None
- `16:27:35` NYSE:EQR > VMRK series to ['2026-12-22', 66.39] None
- `16:27:35` series lane current: 25
- `16:28:40` rows: ['NYSE:BK = BBKnow BNY140.12+0.0683+0.05%397K×']
- `16:28:40` ✅ a changed ticker says so in the watchlist
