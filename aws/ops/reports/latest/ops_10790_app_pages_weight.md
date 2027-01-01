## chart

**Status:** success  
**Duration:** 234.5s  
**Finished:** 2027-01-01T19:10:31+00:00  

## Data

| canvases | dl_mb | docs | dom_s | errors | files | frames | heap_mb | heap_total_mb | idle_busy_pct | idle_layouts | idle_paints | iframes | intervals | listeners | nodes | page | ready_s | scripts | unpacked_mb |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | 1.7 | 2 | 6.2 | 0 | 250 | 2 | 241 | 290 | 10.4 | 35 | 159 | 0 | 0 | 5142 | 19944 | chart | 16.4 | 118 | 7.5 |
| 0 | 0.7 | 1 | 49.6 | 0 | 47 | 1 | 37 | 57 | 36.2 | 690 | 690 | 0 | 0 | 741 | 120959 | engines | None | 35 | 1.6 |
| 0 | 0.9 | 1 | 0.9 | 0 | 52 | 1 | 6 | 7 | 2.2 | 378 | 378 | 0 | 0 | 838 | 7032 | market-map | None | 39 | 2.1 |

## Log
- `19:07:30` chart largest files (unpacked KB, downloaded KB, ms): /_door/p/ohlc 935/174 235ms; /jh-chart-provider-browser.js 933/102 91ms; /_door/p/ohlc 826/150 225ms; /jh-chart-engine.js 634/182 99ms; /data/symbol-map.json 591/49 179ms; /data/tv-watchlists.json 561/126 168ms; /data/tv-watchlists.json 561/126 61ms; /jh-chart-tvwatch.js 211/50 137ms; /jh-chart-drawpro.js 178/53 141ms; /jh-tv-watchlist.js 173/51 141ms; /jh-chart-quant.js 147/44 76ms; /jh-chart-bbgo.js 116/32 141ms; /jh-chart-tvsearch.js 98/27 126ms; /jh-uni-search.js 92/28 134ms; /jh-chart-catalog.js 89/19 96ms
- `19:07:30` chart memory held by script (MB, sampled): /jh-chart-engine.js 107.0; (native) 13.4; unpkg.com/lightweight-charts@4.2.3/dist/lightweight-charts.standalone. 11.4; /jh-chart-dock-plus.js 9.2; /jh-etf-desk-research.js 2.8; /jh-uni-search.js 2.6; /jh-chart-inst.js 2.5; /jh-chart-evr.js 2.5; /jh-chart-stock-desk.js 1.9; /jh-tv-signals.js 1.3; /jh-tv-watchlist.js 1.0; /jh-chart-tvwatch.js 1.0; /jh-stock-desk-research.js 0.9; /_door/shim.js 0.3; /jh-chart-quality.js 0.3
- `19:07:30` chart idle processor time by function (%): (idle) 61.7; (program) 16.5; /jh-chart-engine.js asDaily 4.6; /jh-tv-signals.js dayOf 3.4; (garbage collector) 1.8; fetch 1.4; /jh-chart-stock-desk.js update 1.4; /jh-chart-engine.js stripMixInBars 1.4; /jh-tv-signals.js (anon) 1.3; /jh-chart-engine.js roundBar 0.7; /jh-chart-engine.js (anon) 0.6; /jh-chart-engine.js klines 0.4; /_door/shim.js window.fetch 0.4; /jh-tv-signals.js closes 0.3
## engines

- `19:09:01` ⚠ engines did not become ready: Page.wait_for_function: EvalError: Evaluating a string as JavaScript violates the following Content Security Policy dire
- `19:09:54` engines largest files (unpacked KB, downloaded KB, ms): /data/tool-verdicts.json 166/25 34ms; /jh-engine-pages.js 145/28 27ms; /jh-engine-view.js 94/31 63ms; /nav-manifest.json 71/18 163ms; /fonts/sans/IBMPlexSans-SemiBold.woff2 67/67 1640ms; /jh-tool-cats.js 64/20 54ms; /jh-long-history.js 63/19 32ms; /fonts/sans/IBMPlexSans-Regular.woff2 63/63 38ms; /fonts/sans/IBMPlexSans-Bold.woff2 63/63 987ms; /jh-post-x-rules.js 62/8 75ms; /data/stock-order.json 59/29 263ms; /jh-nav-drawer.js 54/17 97ms; /jh-post-x.js 51/18 50ms; /fonts/mono/IBMPlexMono-SemiBold.woff2 50/50 32ms; /fonts/mono/IBMPlexMono-Medium.woff2 50/50 959ms
- `19:09:54` engines memory held by script (MB, sampled): /jh-sections.js 3.9; (native) 0.9; /engines.html 0.6; /jh-nav-drawer.js 0.4; /jh-leaders-first.js 0.2; /jh-post-x.js 0.1; /jh-long-history.js 0.1; /jh-engine-view.js 0.1; static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e072 0.1; /jh-tool-verdicts.js 0.1; /jh-data-inspector.js 0.1
- `19:09:54` engines idle processor time by function (%): (idle) 41.4; matches 10.4; /jh-sections.js bigChildren 7.2; querySelectorAll 5.8; getBoundingClientRect 4.9; /jh-sections.js visible 4.8; querySelector 4.7; nextNode 3.6; /jh-leaders-first.js first 3.2; (program) 3.1; /jh-sections.js findAxis 2.5; /jh-sections.js text 2.4; /jh-sections.js acceptNode 1.7; (garbage collector) 0.8
## market-map

- `19:09:56` ⚠ market-map did not become ready: Page.wait_for_function: EvalError: Evaluating a string as JavaScript violates the following Content Security Policy dire
- `19:10:31` market-map largest files (unpacked KB, downloaded KB, ms): /data/watch-barometers/topics.json 348/90 69ms; /data/tool-verdicts.json 166/25 23ms; /jh-engine-pages.js 145/28 30ms; /jh-engine-view.js 94/31 26ms; /data/market-map.json 90/25 26ms; /nav-manifest.json 71/18 39ms; /fonts/sans/IBMPlexSans-SemiBold.woff2 67/67 39ms; /jh-tool-cats.js 64/20 38ms; /jh-long-history.js 63/19 25ms; /fonts/sans/IBMPlexSans-Regular.woff2 63/63 26ms; /fonts/sans/IBMPlexSans-Bold.woff2 63/63 26ms; /jh-post-x-rules.js 62/8 23ms; /data/stock-order.json 59/29 28ms; /jh-nav-drawer.js 54/17 78ms; /jh-post-x.js 51/18 41ms
- `19:10:31` market-map memory held by script (MB, sampled): (native) 1.4; /jh-nav-drawer.js 0.3; static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e072 0.1; /jh-long-history.js 0.1; /jh-sections.js 0.1; /jh-leaders-first.js 0.1; /jh-tool-cats.js 0.1; /jh-watch-edge.js 0.1; /jh-tool-verdicts.js 0.1; /market-map.html 0.1; /jh-page-ai.js 0.1; /jh-engine-view.js 0.1
- `19:10:31` market-map idle processor time by function (%): (idle) 91.2; (program) 3.4; get clientWidth 0.7; /jh-sections.js visible 0.6; getBoundingClientRect 0.6; matches 0.6; /jh-sections.js bigChildren 0.5; querySelectorAll 0.4; querySelector 0.4; (garbage collector) 0.3; /jh-sections.js findAxis 0.1; nextNode 0.1; getComputedStyle 0.1; /jh-nav-drawer.js jt 0.1
