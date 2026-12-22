# ops 14840 - changed tickers on the live site

**Status:** failure  
**Duration:** 124.0s  
**Finished:** 2026-12-22T16:52:45+00:00  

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
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_14840_changed_tickers_on_screen.py", line 63, in look
    r.log("chart opened on PSKY: %s" % await pg.evaluate("() => [document.title, (document.body.innerText.match(/PSKY[^\n]{0,120}/) || [''])[0]]"))
                                       ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/async_api/_generated.py", line 16939, in evaluate
    await self._impl_obj.evaluate(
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
playwright._impl._errors.Error: Page.evaluate: SyntaxError: Invalid regular expression: missing /
    at eval (<anonymous>)
    at UtilityScript.evaluate (<anonymous>:377:30)
    at UtilityScript.<anonymous> (<anonymous>:1:47)

```

## Log
- `16:50:42` justhodl-data-proxy.raafouis.workers.dev/data/ticker-changes.json: ['schema', 'engine', 'version', 'generated_at']
- `16:50:42` justhodl-data-proxy.raafouis.workers.dev/data/tv-watchlists.json: ['generated_at', 'source', 'n_lists', 'lists']
- `16:50:42` justhodl.ai/data/ticker-changes.json: ['schema', 'engine', 'version', 'generated_at']
- `16:50:44` AMEX:AMOM > AIED series to ['2026-12-22', 54.238] None
- `16:50:44` AMEX:CLTL > TBLL series to ['2026-12-22', 105.3526] None
- `16:50:45` AMEX:FILL > POWR series to ['2026-12-22', 24.1282] None
- `16:50:45` AMEX:GBF > AGGM series to ['2026-12-22', 100.11827] None
- `16:50:46` AMEX:HYXU > EUHY series to ['2026-12-22', 51.2] None
- `16:50:47` AMEX:NUSI > QQQH series to ['2026-12-22', 51.575] None
- `16:50:47` AMEX:PBS > GGME series to ['2026-12-22', 61.545] None
- `16:50:48` AMEX:PHB > IFLN series to ['2026-12-22', 16.93] None
- `16:50:49` AMEX:PIN > IMVP series to ['2026-12-22', 20.6288] None
- `16:50:49` AMEX:RGI > RSPN series to ['2026-12-22', 60.42] None
- `16:50:50` AMEX:SFIG > QSIG series to ['2026-12-22', 47.55] None
- `16:50:50` AMEX:STLG > GARP series to ['2026-12-22', 75.2722] None
- `16:50:50` AMEX:WFHY > QHY series to ['2026-12-22', 44.085] None
- `16:50:51` AMEX:WFIG > QIG series to ['2026-12-22', 42.71] None
- `16:50:51` CBOE:FIBR > SYSB series to ['2026-12-22', 84.4901] None
- `16:50:52` CBOE:HYXU > EUHY series to ['2026-12-22', 51.2] None
- `16:50:52` NASDAQ:AMRK > GOLD series to ['2026-12-22', 37.84] None
- `16:50:53` NASDAQ:BJK > GENZ series to ['2026-12-22', 37.96] None
- `16:50:53` NASDAQ:GXTG > GXDW series to ['2026-12-22', 23.68] None
- `16:50:54` NASDAQ:PLW > GOVI series to ['2026-12-22', 25.8501] None
- `16:50:55` NASDAQ:PSKY > SKYD series to ['2026-10-05', 9.775] None
- `16:50:55` NASDAQ:RNLC > SHRY series to ['2026-12-22', 46.755] None
- `16:50:56` NASDAQ:RNSC > FSGS series to ['2026-12-22', 31.7] None
- `16:50:56` NYSE:BK > BNY series to ['2026-12-22', 140.24] None
- `16:50:57` NYSE:CEIX > CNR series to ['2026-12-22', 78.4839] None
- `16:50:57` NYSE:EQR > VMRK series to ['2026-12-22', 66.39] None
- `16:50:57` series lane current: 25
- `16:52:21` rows: ['NYSE:BK = BBKnow BNY139.76-0.2899-0.21%585K×']
- `16:52:21` ✅ a changed ticker says so in the watchlist
- `16:52:30` after a press on the BK row: #s=BNY&tf=1d&k=candles&m=price&th=d
