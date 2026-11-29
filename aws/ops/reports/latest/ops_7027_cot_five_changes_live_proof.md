# 7027 - the five COT changes on the live site, in a real browser, 2026-11-29T01:28+00:00

**Status:** failure  
**Duration:** 56.6s  
**Finished:** 2026-11-29T01:29:34+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7027_cot_five_changes_live_proof.py", line 183, in main
    page.click("#btn-cot")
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
  - waiting for locator("#btn-cot")
    - locator resolved to <button id="btn-cot" class="wsico wsdesk" title="COT extremes · who is positioned how in every futures market, against their own history">…</button>
  - attempting click action
    2 × waiting for element to be visible, enabled and stable
      - element is visible, enabled and stable
      - scrolling into view if needed
      - done scrolling
      - element is outside of the viewport
    - retrying click action
    - waiting 20ms
    2 × waiting for element to be visible, enabled and stable
      - element is visible, enabled and stable
      - scrolling into view if needed
      - done scrolling
      - element is outside of the viewport
    - retrying click action
      - waiting 100ms
    2 × waiting for element to be visible, enabled and stable
      - element is visible, enabled and stable
      - scrolling into view if needed
      - done scrolling
      - element is outside of the viewport
    - retrying click action
      - waiting 500ms
    - waiting for element to be visible, enabled and stable
    - element is not stable
  49 × retrying click action
       - waiting 500ms
       - waiting for element to be visible, enabled and stable
       - element is visible, enabled and stable
       - scrolling into view if needed
       - done scrolling
       - element is outside of the viewport
  - retrying click action
    - waiting 500ms


```

## Log
- `01:28:39` the document: cot-desk.v1 3.1.0, report 2026-11-17, built 2026-11-29T01:26:50; next report due 2026-11-30 (moved by ['Thanksgiving Day']); the first publication is 3.1.0
- `01:28:39` ✅ both documents are the 3.1.0 engine's
- `01:28:39` installing playwright
## 1. When the next report is due

- `01:28:51` script as served: ['https://justhodl.ai/jh-cot-desk.js?v=8ca7f76c']
- `01:28:51` status line: Positions at the close of Tue Nov 17, 2026, published Fri Nov 20, 2026 · 12 days old. Next: positions of Tue Nov 24, 2026, due Mon Nov 30, 2026 at 3:30 pm New York (Thanksgiving Day moves it from the Friday). Until then this is the newest report there is. Prices to Nov 27, 2026.
- `01:28:51` ✅ the report is the current one: the line names the due date (Mon Nov 30, 2026) and is not marked late
- `01:28:51` ✅ it says why the date is not a Friday: ['Thanksgiving Day']
- `01:28:51` ✅ no section badge sits on the status line
## 2. A price for every leader

- `01:28:51` ✅ 62 of 62 leaders carry a price in the document; the page draws 62 tiles and 60 dots on positioning against price (it drew at most 53 before)
- `01:28:51` ✅ the Ultra bond's sheet names its stand-in: The price here is 30-year bond futures, nearest month. The Ultra bond contract's own price is not in the warehouse; the 30-year bond future stands in. Same direction, about two thirds of the movement. It is drawn and counted under its own name, and no dollar f
- `01:28:51` ✅ its price tile and price panel are drawn under the stand-in's own name: ['30-YEAR BOND FUTURES, NEAREST MONTH | 106.94 | +1.2% since the report · 13 weeks −2.1% · report week: new selling']
- `01:28:51` ✅ its dollars are face value, as for every Treasury: ['LARGE SPECULATORS, NET | −369,643 | −15.1% of open interest · −$37.0bn']
- `01:28:53` ✅ the S&P MidCap 400 is priced by its own index - no stand-in note - and has a dollar figure for the first time: ['LARGE SPECULATORS, NET | +4,921 | +11.3% of open interest · +$1.8bn']
- `01:28:55` ✅ MSCI EAFE is drawn by the fund that tracks it, said so, with no dollar figure: ['LARGE SPECULATORS, NET | +26,297 | +5.1% of open interest']
## 3. What followed: windows that hold a roll

- `01:28:57` ✅ crude oil: 9 marks, and the note under the table explains them: This price is the nearest futures contract as banked, not adjusted for the roll from one contract month to the next: it shows what the front price did, not what a position held through the rolls earned. † A one-day move of more than 25% in this futures price falls inside the window — a contract roll
- `01:28:59` ✅ the VIX is a cash index: no marks (a large day in it is the market itself)
- `01:28:59` ✅ no script error on any of the five sheets: []
## 4. Ranks again on the first COT page and on desk.html

- `01:29:01` the first publication: 36 contracts, 35 with status ok, report 2026-11-17; the first page shows {'n': 36, 'ranked': 35, 'states': {'ok': 35, 'stale_report': 1}}
- `01:29:01` ✅ Previous view shows a rank for 35 of 36 contracts (it showed none on 2026-11-28, the report being over ten days old)
- `01:29:02` ✅ desk.html's COT panel: Contracts processed | 35/36 | At extreme | 3 | Category clusters | 0 | EXTREMES: | 6E Euro FX | currency | 0.4p ↓ | NG Natural Gas | energy | 0.8p ↓ | ZB 30-Year T-Bond | treasury | 95.4p ↑
## 5. chart.html: the COT extremes button

- `01:29:04` ✅ the bar has one COT extremes button, shown, between Risk Map and Treasury Auctions (47 desk buttons): "COT extremes · who is positioned how in every futures market, against their own history" / "COT COT EXTREMES"
- `01:29:04` ✅ 13F and Leaders are still neighbours, EVA still follows Value: nothing moved
