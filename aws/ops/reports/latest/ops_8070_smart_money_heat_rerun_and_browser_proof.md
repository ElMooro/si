# ops 8070 - smart money heat maps: engine 1.0.1 rerun and the live desk in a real browser

**Status:** failure  
**Duration:** 465.4s  
**Finished:** 2026-12-16T03:00:44+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8070_smart_money_heat_rerun_and_browser_proof.py", line 218, in main
    click(page, '#smh-crowd-stocks [data-smh-link]')
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8070_smart_money_heat_rerun_and_browser_proof.py", line 152, in click
    page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.click(); } }", sel)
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
playwright._impl._errors.Error: Page.evaluate: TypeError: e.click is not a function
    at eval (eval at evaluate (:377:30), <anonymous>:1:97)
    at UtilityScript.evaluate (<anonymous>:384:18)
    at UtilityScript.<anonymous> (<anonymous>:1:47)

```

## Data

| as_of | missing | seconds |
|---|---|---|
| 2026-12-14 | none | 13.2 |

## Log
## 0. engine rerun

- `02:59:32` deployed 2026-12-16T02:59:28.000+0000
- `02:59:32` ✅ the 1.0.1 deploy landed
- `02:59:53` ✅ engine 1.0.1 wrote data/smart-money-heat.json
- `02:59:53` risk w1 -55.2 RISK OFF: 64.3 of every $100 to stocks vs size 81.5 (against fund sizes and the last three months)
- `02:59:53` risk w5 -63.9 RISK OFF: 62.1 of every $100 to stocks vs size 81.5 (against fund sizes and the last three months)
- `02:59:53` risk w20 -13.7 BALANCED: 72.9 of every $100 to stocks vs size 81.5 (against fund sizes and the last three months)
- `02:59:53` risk w60 -48.4 RISK OFF: 70.9 of every $100 to stocks vs size 81.5 (against stock funds' share of fund assets)
- `02:59:53` z1 Money market funds: 31 years 1996..2026; last 3: [{"y": 2024, "flow_b": 885.6, "level_b": 7243.2, "pct": 13.93, "yoy_b": -248.9}, {"y": 2025, "flow_b": 947.1, "level_b": 8190.2, "pct": 13.08, "yoy_b": 61.4}, {"y": 2026, "flow_b": 339.6, "level_b": 8385.2, "pct": 4.15, "yoy_b": -607.5, "quarters": 3}]
- `02:59:53` z1 Bond funds: 31 years 1996..2026; last 3: [{"y": 2024, "flow_b": 655.6, "level_b": 7167.8, "pct": 9.99, "yoy_b": 311.0}, {"y": 2025, "flow_b": 747.6, "level_b": 8106.9, "pct": 10.43, "yoy_b": 92.0}, {"y": 2026, "flow_b": 1262.2, "level_b": 8623.9, "pct": 15.57, "yoy_b": 514.5, "quarters": 3}]
- `02:59:53` z1 Stock funds: 31 years 1996..2026; last 3: [{"y": 2024, "flow_b": 325.7, "level_b": 23999.0, "pct": 1.6, "yoy_b": 244.9}, {"y": 2025, "flow_b": -116.3, "level_b": 27875.4, "pct": -0.48, "yoy_b": -442.0}, {"y": 2026, "flow_b": 329.8, "level_b": 31355.7, "pct": 1.18, "yoy_b": 446.1, "quarters": 3}]
- `02:59:53` z1 Risk tilt (stocks minus cash and bonds): 31 years 1996..2026; last 3: [{"y": 2024, "flow_b": -1215.5, "pct": -3.16, "verdict": "RISK OFF", "yoy_b": 182.8}, {"y": 2025, "flow_b": -1811.0, "pct": -4.1, "verdict": "RISK OFF", "yoy_b": -595.5}, {"y": 2026, "flow_b": -1272.0, "pct": -2.63, "verdict": "RISK OFF", "yoy_b": 539.0}]
- `02:59:53` ✅ money market fund flows by year from 1996
- `02:59:53` board stocks buying 60: TMO(30.2), DHR(28.0), LMT(28.6), FTNT(25.5), MRNA(29.4), HON(29.8), AEP(33.8), FERG(35.6), YUM(40.1), MSCI(29.4)
- `02:59:53` board stocks selling 60: GOOG(-26.6), MSFT(-25.9), NVDA(-27.3), JPM(-37.2), JNJ(-29.3), BAC(-39.5), IBM(-29.7), MS(-26.9), NFLX(-29.1), CAT(-25.6)
- `02:59:53` board stocks accumulating 60: TMO(30.2), DHR(28.0), LMT(28.6), FTNT(25.5), FERG(35.6), BIIB(27.5), SKYD(43.3), SN(39.4), AWK(29.0), VLTO(33.0)
- `02:59:53` board stocks distributing 60: BAC(-39.5), IBM(-29.7), MS(-26.9), NFLX(-29.1), GS(-33.3), AXP(-33.4), C(-40.5), UBER(-31.1), BA(-27.6), COF(-35.8)
- `02:59:53` board stocks starting 51: MRNA(29.4), OKTA(7.9), ILMN(13.8), SPCX(23.4), ZS(13.0), BSBR(18.1), CBRS(2.8), GFL(11.9), SAIL(11.9), CHYM(12.6)
- `02:59:53` board etfs buying 60: BND(30.2), SGOV(79.0), QQQM(26.3), BIL(73.6), TLT(56.0), IUSB(50.6), BSV(30.1), VGIT(37.0), JPST(26.9), SOXX(33.0)
- `02:59:53` board etfs selling 60: IVV(-40.7), SPY(-68.5), VGT(-26.2), GLD(-26.3), IWM(-27.3), SMH(-31.1), IAU(-29.8), XLF(-38.8), IVE(-30.4), XLV(-46.5)
- `02:59:53` board etfs accumulating 60: SGOV(79.0), QQQM(26.3), BIL(73.6), TLT(56.0), IUSB(50.6), SOXX(33.0), LQD(40.6), IDEV(77.1), IGIB(48.7), ACWX(76.5)
- `02:59:53` board etfs distributing 60: GLD(-26.3), XLF(-38.8), XLV(-46.5), QUAL(-28.9), MBB(-37.6), IQMM(-39.8), MTUM(-31.2), IWO(-25.7), EMB(-78.4), IGV(-72.8)
- `02:59:53` board etfs starting 37: IEI(13.2), IWS(30.1), PBUS(59.6), RWL(12.0), IJT(32.6), XMHQ(26.7), RSPT(0.9), SLYG(6.7), BSCR(16.1), USRT(48.7)
- `02:59:53` ✅ stock boards hold no company under $2bn
## 1. the site serves the page

- `02:59:53` ✅ the site serves etf-holdings-desk.html with the heat map section and its script
- `02:59:53` installing playwright
## 2. desktop width, every tab

- `03:00:07` status: BALANCED over the last month by fund flows. 13F holdings as of Sep 30, 2026 (8,908 managers), fund flows and smart money scores as of Dec 14, 2026, futures positioning week of Dec 8, 2026. Updated Dec 16, 2026.
- `03:00:07` risk: LAST 1 DAY RISK OFF −55 64 of every $100 that moved went to stock funds; their size alone would give 82. Read against fund sizes and the last three months. Stock funds $9.3bn (+0.08%) · bond funds $3.5bn (+0.15%) · money market and T-bill funds $1.7bn (+0.37%) LAST 1 WEEK RISK OFF −64 62 of every $100 that moved went to stock funds; their size alone would give 82. Read against fund sizes and the last three months. Stock funds $20.3bn (+0.17%) · bond funds $7.7bn (+0.33%) · money market and T-bill funds $4.7bn (+1.03%) LAST 1 MONTH BALANCED −14 73 of every $100 that moved went to stock funds; their size alone would give 82. Read against fund sizes and the last three months. Stock funds $110bn (+0.91%) · bond funds $24.9bn (+1.08%) · money market and T-bill funds $16.1bn (+3.51%) LAST 3 MONTHS RISK OFF −48 71 of every $100 that moved went to stock funds; their size alone would give 82. Rea
- `03:00:07` ✅ risk on / risk off tiles for a day, week, month and 3 months
- `03:00:07` ✅ flow heat grid: 48 rows, stocks first with the S&P 500 funds: ['Stocks 2584 $12.14tn $9.3bn +0.08% $20.3bn +0.17% $110bn +0.', 'S&P 500 funds VOO IVV 106 $3.23tn $5.0bn +0.15% −$16.5bn −0.', 'US large caps and broad market VTI QQQ 914 $3.51tn $2.4bn +0']
- `03:00:07` ✅ Fed fund flow years start 1996: ['NET BUYING, $BN A YEAR', '1996', '1997', '1998'] ... 32 columns, 4 rows
- `03:00:07` quarters rows 3; money funds: MONEY FUND ASSETS, WEEK (ICI) NOV 24 DEC 2 DEC 9 Change in the week +97 +15 US stock funds (mutual funds and ETFs) +7.0 Bond funds −10.2 MONEY FUND ASSETS, MONTH (SEC FILINGS) DEC 24 JAN 25 FEB 25 MAR
- `03:00:38` ✗ year-change view switches: CHANGE VS THE YEAR BEFORE
- `03:00:39` ✅ crowded stocks treemap: 150 tiles, first ['MSFT · Microsoft Corporation · held by 7', 'AMZN · Amazon.com, Inc. · held by 69.8% ', 'AAPL · Apple Inc. · held by 69.4% of 13F', 'NVDA · NVIDIA Corporation · held by 68.0']; held by ETFs 150 tiles; grid 40 rows
- `03:00:41` ✅ crowded funds treemap: 150 tiles, first ['SPY · State Street SPDR S&P 500 ETF · he', 'IVV · iShares Core S&P 500 ETF · held by', 'VOO · Vanguard S&P 500 ETF · held by 46.', 'QQQ · Invesco QQQ Trust, Series 1 · held']; grid 40 rows
- `03:00:41` stock boards: [["buying", 60, ["BRK-B \u00b7 Berkshire Hathaway Inc", "SKHY \u00b7 SK hynix Inc. \u00b7 smart m", "TMO \u00b7 Thermo Fisher Scientific"]], ["selling", 60, ["GOOG \u00b7 Alphabet Inc. \u00b7 smart m", "MSFT \u00b7 Microsoft Corporation \u00b7", "NVDA \u00b7 NVIDIA Corporation \u00b7 sm"]], ["accumulating", 60, ["TMO \u00b7 Thermo Fisher Scientific", "SHOP \u00b7 Shopify Inc. \u00b7 smart mo", "DHR \u00b7 Danaher Corporation \u00b7 sm"]], ["distributing", 60, ["BRK-A \u00b7 Berkshire Hathaway Inc", "BAC \u00b7 Bank of America Corporat", "IBM \u00b7 International Business M"]], ["starting", 51, ["SPCX \u00b7 Space Exploration Techn", "MRNA \u00b7 Moderna, Inc. \u00b7 smart m", "ZS \u00b7 Zscaler, Inc. \u00b7 smart mon"]]]
- `03:00:41` ✅ five stock boards: buying, selling, accumulating, distributing, just starting
- `03:00:43` fund boards: [["buying", 60, ["BND \u00b7 Vanguard Total Bond Mark", "SGOV \u00b7 iShares 0-3 Month Treas", "QQQM \u00b7 Invesco NASDAQ 100 ETF "]], ["selling", 60, ["IVV \u00b7 iShares Core S&P 500 ETF", "SPY \u00b7 SPDR S&P 500 ETF Trust \u00b7", "VGT \u00b7 Vanguard Information Tec"]], ["accumulating", 60, ["SGOV \u00b7 iShares 0-3 Month Treas", "QQQM \u00b7 Invesco NASDAQ 100 ETF ", "BIL \u00b7 SPDR Bloomberg 1-3 Month"]], ["distributing", 60, ["GLD \u00b7 SPDR Gold Shares \u00b7 smart", "XLF \u00b7 Financial Select Sector ", "XLV \u00b7 Health Care Select Secto"]], ["starting", 37, ["IEI \u00b7 iShares 3-7 Year Treasur", "IWS \u00b7 iShares Russell Mid-Cap ", "PBUS \u00b7 Invesco MSCI USA ETF \u00b7 "]]]
- `03:00:43` ✅ five fund boards drawn
- `03:00:43` ✅ every market heat grid: 409 cells, MARKET SCORE FUTURES POSITIONING (CFTC) FUND FLOWS TAPE 13F MANAGERS EXCHANGE FLOWS Stocks S&P 500 −19 +12 −13 −58 −51 N
