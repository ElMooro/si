- `20:12:11` ✅ justhodl-debt-due is deployed
- `20:12:48` ✅ run ended without an error: {"statusCode": 200, "body": "{\"ok\": false, \"companies\": 295, \"test_months\": 202, \"verdict\": \"fails\", \"seconds\": 36.2}"}
**Status:** failure  
**Duration:** 48.2s  
**Finished:** 2026-12-23T20:12:59+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_15019_debt_due_first_run.py", line 108, in <module>
    page.evaluate("(id) => { const e = document.getElementById(id); if (e) e.scrollIntoView({block:'start'}); }", sec)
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

| beat | counts | invoke | lag | months | seconds | sp500 |
|---|---|---|---|---|---|---|
|  |  | {"statusCode": 200, "body": "{\"ok\": false, \"companies\": 295, \"test_months\": 202, \"verdict\": \"fails\", \"seconds\": 36.2}"} |  |  | 37 |  |
|  | {"companies": 295, "squeeze": 8, "tight": 13, "held": 2, "test_months": 202} |  |  |  |  | {"due": 423182568000, "have": 5110008213000, "cover": 12.075185982140928, "n": 294, "squeeze": 8, "tight": 13} |
| 0.437 |  |  | -0.00019 | 202 |  |  |

## Log
- `20:12:48` SBAC   SBA Communications             Real Estate            due 3557467000 have 1741644000 cover 0.49 int 6.4 sq True held False q 2026-09-30
- `20:12:48` ZBRA   Zebra Technologies             Technology             due 2077000000 have 1250000000 cover 0.6 int 9.8 sq True held False q 2026-10-03
- `20:12:48` BG     Bunge Global                   Consumer Defensive     due 1331000000 have 890000000 cover 0.67 int None sq True held False q 2026-09-30
- `20:12:48` DPZ    Domino's                       Consumer Cyclical      due 1326786000 have 989442000 cover 0.75 int 5.0 sq True held False q 2026-09-06
- `20:12:48` DE     Deere & Company                Industrials            due 15102000000 have 13189000000 cover 0.87 int 4.5 sq True held False q 2026-11-01
- `20:12:48` CPAY   Corpay                         Technology             due 5161372000 have 4602009000 cover 0.89 int 5.1 sq True held False q 2026-09-30
- `20:12:48` IFF    International Flavors & Fragra Basic Materials        due 1538000000 have 1410000000 cover 0.92 int -1.6 sq True held False q 2026-09-30
- `20:12:48` CCI    Crown Castle                   Real Estate            due 2238000000 have 2099000000 cover 0.94 int 2.2 sq True held False q 2026-09-30
- `20:12:48` PH     Parker Hannifin                Industrials            due 4744000000 have 5054968000 cover 1.07 int 11.9 sq False held False q 2026-09-30
- `20:12:48` AMT    American Tower                 Real Estate            due 5363500000 have 7598000000 cover 1.42 int 3.5 sq False held False q 2026-09-30
- `20:12:48` IP     International Paper            Consumer Cyclical      due 2203000000 have 3196000000 cover 1.45 int 2.0 sq False held False q 2026-09-30
- `20:12:48` COO    Cooper Companies (The)         Healthcare             due 601400000 have 888100000 cover 1.48 int 6.5 sq False held False q 2026-10-31
- `20:12:48` KDP    Keurig Dr Pepper               Consumer Defensive     due 2840000000 have 4222000000 cover 1.49 int 6.0 sq False held False q 2026-09-30
- `20:12:48` SOLV   Solventum                      Healthcare             due 507000000 have 761000000 cover 1.5 int None sq False held False q 2026-09-30
- `20:12:48` WAB    Wabtec                         Industrials            due 1714000000 have 2576000000 cover 1.5 int 7.0 sq False held False q 2026-09-30
- `20:12:48` HCA    HCA Healthcare                 Healthcare             due 8093000000 have 12198000000 cover 1.51 int None sq False held False q 2026-09-30
- `20:12:48` IRM    Iron Mountain                  Real Estate            due 1232903000 have 1891792000 cover 1.53 int 1.7 sq False held False q 2026-09-30
- `20:12:48` BDX    Becton Dickinson               Healthcare             due 2923000000 have 4854000000 cover 1.66 int 4.0 sq False held False q 2026-09-30
- `20:12:48` CHRW   C.H. Robinson                  Industrials            due 425818000 have 727140000 cover 1.71 int None sq False held False q 2026-09-30
- `20:12:48` ZBH    Zimmer Biomet                  Healthcare             due 1287700000 have 2297900000 cover 1.78 int 3.8 sq False held False q 2026-09-30
- `20:12:48` ITW    Illinois Tool Works            Industrials            due 2219000000 have 4071000000 cover 1.83 int 14.3 sq False held False q 2026-09-30
- `20:12:48` VZ     Verizon                        Communication Services due 23889000000 have 43895000000 cover 1.84 int 3.8 sq False held False q 2026-09-30
- `20:12:48` MKC    McCormick & Company            Consumer Defensive     due 771900000 have 1471900000 cover 1.91 int 4.6 sq False held False q 2026-08-31
- `20:12:48` YUM    Yum! Brands                    Consumer Cyclical      due 2146000000 have 4123000000 cover 1.92 int 7.9 sq False held False q 2026-09-30
- `20:12:48` ROP    Roper Technologies             Industrials            due 1415100000 have 2931200000 cover 2.07 int 5.8 sq False held False q 2026-09-30
- `20:12:48` PG     Procter & Gamble               Consumer Defensive     due 17028000000 have 35280000000 cover 2.07 int 22.0 sq False held False q 2026-09-30
- `20:12:48` FIS    Fidelity National Information  Technology             due 1732000000 have 3681000000 cover 2.13 int 3.0 sq False held False q 2026-09-30
- `20:12:48` AEE    Ameren                         Utilities              due 1524000000 have 3263000000 cover 2.14 int 2.6 sq False held False q 2026-06-30
- `20:12:48` NRG    NRG Energy                     Utilities              due 1079000000 have 2316000000 cover 2.15 int 2.4 sq False held False q 2026-09-30
- `20:12:48` HON    Honeywell                      Industrials            due 3783000000 have 8133000000 cover 2.15 int 8.9 sq False held False q 2026-09-30
- `20:12:48` LITE   Lumentum Holdings Inc.         Technology             due 1360300000 have 2940800000 cover 2.16 int 47.5 sq False held False q 2026-09-26
- `20:12:48` CRH    CRH plc                        Basic Materials        due 4699000000 have 10294000000 cover 2.19 int 6.3 sq False held False q 2026-09-30
- `20:12:48` GEN    Gen Digital                    Technology             due 1080000000 have 2369000000 cover 2.19 int 4.3 sq False held False q 2026-10-02
- `20:12:48` NI     NiSource                       Utilities              due 1101800000 have 2439600000 cover 2.21 int 2.4 sq False held False q 2026-09-30
- `20:12:48` PNW    Pinnacle West                  Utilities              due 825000000 have 1840345000 cover 2.23 int 2.5 sq False held False q 2026-09-30
- `20:12:48` OTIS   Otis Worldwide                 Industrials            due 1182000000 have 2700000000 cover 2.28 int 9.6 sq False held False q 2026-09-30
- `20:12:48` MLM    Martin Marietta Materials      Basic Materials        due 720000000 have 1665000000 cover 2.31 int 4.2 sq False held False q 2026-09-30
- `20:12:48` NCLH   Norwegian Cruise Line Holdings Consumer Cyclical      due 1134959000 have 2661978000 cover 2.35 int 53.1 sq False held False q 2026-09-30
- `20:12:48` HUBB   Hubbell Incorporated           Industrials            due 613800000 have 1461500000 cover 2.38 int None sq False held False q 2026-09-30
- `20:12:48` GIS    General Mills                  Consumer Defensive     due 984300000 have 2369500000 cover 2.41 int -0.7 sq False held False q 2026-11-29
- `20:12:48` HELD MSTR cover 5.648 squeeze False due 1045669000 have 5905913000
- `20:12:48` HELD NVDA cover None squeeze False due 0 have 237074000000
- `20:12:48` RECORD avoid fails cuts False | After costs, 2011 on: 13.0% a year against 13.0% for the field (t 0.36), worst fall -26.0% against -26.1%; costs took 0.0% a year. Whole record t 0.34 (luck bar 3.0). Data: some names missing in early years. | early {"from": "2010-01", "to": "2010-12", "months": 12, "net_ann": 0.2475, "base_ann": 0.2468, "net_excess_m": 6e-05, "t": 0.09, "turnover_m": 0.1369, "cost_ann": 0.0033, "net_worst": -0.1116, "base_worst": -0.1112} | whole {"from": "2010-01", "to": "2026-10", "months": 202, "net_ann": 0.1364, "base_ann": 0.1362, "net_excess_m": 2e-05, "t": 0.34, "turnover_m": 0.0257, "cost_ann": 0.0004, "net_worst": -0.2602, "base_worst": -0.2611}
- `20:12:48` RECORD squeezed fails cuts False | After costs, 2011 on: 6.7% a year against 8.5% for the field (t -0.26), worst fall -35.0% against -29.3%; costs took 0.8% a year. Whole record t -0.45 (luck bar 3.0). Data: some names missing in early years. | early null | whole {"from": "2010-01", "to": "2026-10", "months": 104, "net_ann": 0.0864, "base_ann": 0.109, "net_excess_m": -0.00119, "t": -0.45, "turnover_m": 0.6346, "cost_ann": 0.0084, "net_worst": -0.3505, "base_worst": -0.2932}
- `20:12:48` history [["2010-01", 131, 26, 35, 0.1985, 3.763, null], ["2011-01", 168, 14, 17, 0.0833, 6.218, -0.1151], ["2012-01", 188, 1, 9, 0.0053, 7.76, -0.078], ["2013-01", 201, 5, 12, 0.0249, 7.998, 0.0196], ["2014-01", 205, 1, 6, 0.0049, 8.37, -0.02], ["2015-01", 212, 5, 9, 0.0236, 7.926, 0.0187], ["2016-01", 231, 6, 8, 0.026, 8.136, 0.0024], ["2017-01", 242, 4, 12, 0.0165, 7.713, -0.0094], ["2018-01", 260, 7, 16, 0.0269, 7.184, 0.0104], ["2019-01", 264, 10, 20, 0.0379, 7.894, 0.011], ["2020-01", 276, 7, 27, 0.0254, 6.992, -0.0125], ["2021-01", 276, 0, 2, 0.0, 10.947, -0.0254], ["2022-01", 291, 3, 9, 0.0103, 11.588, 0.0103], ["2023-01", 289, 10, 22, 0.0346, 8.242, 0.0243], ["2024-01", 292, 4, 16, 0.0137, 9.609, -0.0209], ["2025-01", 302, 1, 10, 0.0033, 8.441, -0.0104], ["2026-01", 302, 1, 9, 0.0033, 9.214, 0.0]]
- `20:12:48` ✗ 295 companies on the board
- `20:12:48` ✅ the rule has a record
- `20:12:48` installing playwright
- `20:12:59` desktop {"rows":9,"first":"S&P 500","sectors":10,"hist":true,"rec":2} url https://justhodl.ai/debt-due.html?nocache=1798056777945
- `20:12:59` ✅ desktop: board (S&P 500 first), sectors, history and record draw
