## chart

**Status:** success  
**Duration:** 169.4s  
**Finished:** 2027-01-01T19:43:24+00:00  

## Data

| canvases | dl_mb | docs | dom_s | errors | files | frames | heap_mb | heap_total_mb | idle_busy_pct | idle_layouts | idle_paints | iframes | intervals | listeners | nodes | page | ready_s | scripts | unpacked_mb |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | 2.0 | 2 | 2.6 | 0 | 250 | 2 | 176 | 241 | 5.9 | 29 | 163 | 0 | 0 | 5185 | 20830 | chart | None | 119 | 7.6 |
| 0 | 0.7 | 1 | 21.7 | 0 | 47 | 1 | 9 | 11 | 4.7 | 20 | 20 | 0 | 0 | 693 | 120960 | engines | 49.5 | 35 | 1.6 |
| 0 | 0.9 | 1 | 0.5 | 0 | 52 | 1 | 4 | 5 | 1.3 | 41 | 41 | 0 | 0 | 767 | 6929 | market-map | 1.1 | 39 | 2.1 |

## Log
- `19:40:42` ⚠ chart did not become ready: Page.wait_for_function: EvalError: Evaluating a string as JavaScript violates the following Content Security Policy dire
- `19:40:57` chart loads jh-sections: False
- `19:41:18` chart largest files (unpacked KB, downloaded KB, ms): /jh-chart-provider-browser.js 933/102 102ms; /jh-chart-engine.js 649/188 85ms; /data/symbol-map.json 591/49 660ms; /data/tv-watchlists.json 561/126 737ms; /data/tv-watchlists.json 561/126 529ms; /data/tv-watchlists.json 561/126 72ms; /_door/p/ohlc 489/99 882ms; /jh-chart-tvwatch.js 211/50 251ms; /jh-chart-drawpro.js 178/53 120ms; /data/warm/tv-bars/universe/US__SPY.json.gz 173/173 30ms; /jh-tv-watchlist.js 173/51 120ms; /jh-chart-quant.js 147/44 63ms; /jh-chart-bbgo.js 116/32 110ms; /jh-chart-tvsearch.js 98/27 107ms; /jh-chart-spx.js 98/30 229ms
- `19:41:18` chart memory held by script (MB, sampled): /jh-chart-engine.js 42.7; (native) 14.9; unpkg.com/lightweight-charts@4.2.3/dist/lightweight-charts.standalone. 11.6; /jh-chart-dock-plus.js 8.2; /jh-etf-desk-research.js 3.0; /jh-chart-evr.js 2.6; /jh-chart-inst.js 2.4; /jh-chart-stock-desk.js 2.1; /jh-uni-search.js 1.8; /jh-stock-desk-research.js 0.9; /jh-tv-watchlist.js 0.8; /jh-chart-tvwatch.js 0.8; /jh-tv-signals.js 0.7; /jh-chart-provider-browser.js 0.4; /jh-chart-quality.js 0.3
- `19:41:18` chart idle processor time by function (%): (idle) 77.6; (program) 10.7; /jh-tv-signals.js (anon) 2.6; /jh-chart-engine.js asDaily 1.5; /jh-chart-stock-desk.js update 1.2; fetch 0.6; (garbage collector) 0.6; /jh-chart-engine.js roundBar 0.6; /jh-chart-engine.js stripMixInBars 0.3; /jh-chart-engine.js klines 0.3; /_door/shim.js window.fetch 0.2; /jh-chart-engine.js (anon) 0.2; /jh-chart-engine.js roundTick 0.2; /jh-chart-engine.js wDel 0.2
## engines

- `19:42:27` engines loads jh-sections: True
- `19:42:47` engines largest files (unpacked KB, downloaded KB, ms): /data/tool-verdicts.json 166/25 26ms; /jh-engine-pages.js 145/28 20ms; /jh-engine-view.js 95/32 26ms; /nav-manifest.json 71/18 32ms; /fonts/sans/IBMPlexSans-SemiBold.woff2 67/67 1164ms; /jh-tool-cats.js 64/20 44ms; /jh-long-history.js 63/19 29ms; /fonts/sans/IBMPlexSans-Regular.woff2 63/63 28ms; /fonts/sans/IBMPlexSans-Bold.woff2 63/63 709ms; /jh-post-x-rules.js 62/8 22ms; /data/stock-order.json 59/29 115ms; /jh-nav-drawer.js 54/17 55ms; /jh-post-x.js 51/18 63ms; /fonts/mono/IBMPlexMono-SemiBold.woff2 50/50 30ms; /fonts/mono/IBMPlexMono-Medium.woff2 50/50 795ms
- `19:42:47` engines memory held by script (MB, sampled): /jh-sections.js 3.6; (native) 1.0; /jh-nav-drawer.js 0.4; /jh-leaders-first.js 0.2; /jh-long-history.js 0.2; /engines.html 0.2; /jh-engine-view.js 0.1; /jh-post-x-rules.js 0.1; /_door/shim.js 0.1; static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e072 0.1; /private-artifacts.js 0.0
- `19:42:47` engines idle processor time by function (%): (idle) 81.4; (program) 4.1; (garbage collector) 3.5; querySelectorAll 3.4; /jh-leaders-first.js first 3.0; querySelector 2.9; /jh-leaders-first.js plain 0.9; /jh-leaders-first.js spxRow 0.3; /jh-leaders-first.js rowsOf 0.1; /jh-nav-drawer.js jt 0.1; /jh-leaders-first.js apply 0.0; /jh-leaders-first.js (anon) 0.0; /jh-leaders-first.js isSpx 0.0; /jh-leaders-first.js tickerOf 0.0
## market-map

- `19:43:03` market-map loads jh-sections: True
- `19:43:24` market-map largest files (unpacked KB, downloaded KB, ms): /data/watch-barometers/topics.json 348/89 33ms; /data/tool-verdicts.json 166/25 53ms; /jh-engine-pages.js 145/28 27ms; /jh-engine-view.js 95/32 27ms; /data/market-map.json 90/25 525ms; /nav-manifest.json 71/18 49ms; /fonts/sans/IBMPlexSans-SemiBold.woff2 67/67 65ms; /jh-tool-cats.js 64/20 34ms; /jh-long-history.js 63/19 23ms; /fonts/sans/IBMPlexSans-Regular.woff2 63/63 61ms; /fonts/sans/IBMPlexSans-Bold.woff2 63/63 28ms; /jh-post-x-rules.js 62/8 20ms; /data/stock-order.json 59/29 23ms; /jh-nav-drawer.js 54/17 54ms; /jh-post-x.js 51/18 40ms
- `19:43:24` market-map memory held by script (MB, sampled): (native) 1.1; /jh-nav-drawer.js 0.5; /jh-watch-edge.js 0.2; /jh-engine-data.js 0.1; static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e072 0.1; /jh-sections.js 0.1; /market-map.html 0.1; /jh-post-x-rules.js 0.1; /jh-engine-view.js 0.1; /jh-data-inspector.js 0.1; /jh-post-x.js 0.1; /jh-tool-row.js 0.1; /jh-long-history.js 0.1; /jh-market-tape.js 0.1; /jh-page-ai.js 0.1
- `19:43:24` market-map idle processor time by function (%): (idle) 95.1; (program) 2.2; getBoundingClientRect 0.4; /jh-sections.js visible 0.3; querySelector 0.3; (garbage collector) 0.3; querySelectorAll 0.3; matches 0.2; /jh-sections.js bigChildren 0.2; /jh-sections.js findAxis 0.1; /jh-nav-drawer.js jt 0.1; /jh-leaders-first.js first 0.1; nextNode 0.1; /jh-leaders-first.js bar 0.0
