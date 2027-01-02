# ops 7977 - dry memory runs (no writes)

**Status:** success  
**Duration:** 676.1s  
**Finished:** 2026-12-15T10:38:29+00:00  

## Log
## justhodl-provider-series: what the next run rebuilds

- `10:27:23` due (signature changed or not built): atlantafed, banxico, bcb, boe, census-us, chicagofed, defillama, deribit, dtcc, eba-risk-dashboard, epu, esma-ratings, fao-food-price-index, fdic-bankfind, fed-board, fhfa-hpi, korea-trade, nasa, nyfed, nyfed-cmdi, nyfed-hhdc, nyfed-research, peru-copper, risk, sentiment-surveys, snb, taiwan-moea, taiwan-revenue, te-mirror, world-uncertainty-index, worldbank-wgi
## justhodl-provider-series dry builds

- `10:30:03` ✅ snb new: {"rows": 165685, "shards": 103, "written_mb": 130.4, "ok": true, "peak_mb": 1187, "seconds": 159.8}
- `10:32:29` ⚠ snb old: {"rows": 165685, "shards": 103, "written_mb": 130.4, "ok": true, "peak_mb": 3743, "seconds": 145.3}
- `10:32:42` ✅ atlantafed new: {"rows": 95, "shards": 1, "written_mb": 0.0, "ok": true, "peak_mb": 371, "seconds": 12.9}
- `10:32:43` ✅ banxico new: {"rows": 3, "shards": 1, "written_mb": 0.1, "ok": true, "peak_mb": 70, "seconds": 0.7}
- `10:33:09` ✅ bcb new: {"rows": 3551, "shards": 4, "written_mb": 3.0, "ok": true, "peak_mb": 220, "seconds": 25.7}
- `10:34:15` ✅ boe new: {"rows": 1517, "shards": 19, "written_mb": 33.0, "ok": true, "peak_mb": 617, "seconds": 66.3}
- `10:34:33` ✅ census-us new: {"rows": 123277, "shards": 12, "written_mb": 9.3, "ok": true, "peak_mb": 779, "seconds": 17.9}
- `10:34:46` ✅ chicagofed new: {"rows": 130, "shards": 1, "written_mb": 0.1, "ok": true, "peak_mb": 375, "seconds": 12.7}
- `10:34:47` ✅ defillama new: {"rows": 133, "shards": 2, "written_mb": 1.3, "ok": true, "peak_mb": 110, "seconds": 1.2}
- `10:34:48` ✅ deribit new: {"rows": 9, "shards": 1, "written_mb": 0.1, "ok": true, "peak_mb": 62, "seconds": 0.5}
- `10:35:42` ✅ cftc new: {"rows": 51559, "shards": 104, "written_mb": 83.0, "ok": true, "peak_mb": 676, "seconds": 53.7}
- `10:36:06` ✅ coinmetrics new: {"rows": 11382, "shards": 65, "written_mb": 74.1, "ok": true, "peak_mb": 769, "seconds": 23.8}
- `10:37:17` ✅ fed-board new: {"rows": 53673, "shards": 99, "written_mb": 64.5, "ok": true, "peak_mb": 572, "seconds": 71.0}
## justhodl-eia-series dry builds

- `10:37:37` ✅ /aeo/2015 new: {"pages": 486, "n": 10, "k": 1, "series": 82638, "values": 2381120, "listed": 82638, "written_mb": 14.3, "ok": true, "peak_mb": 533, "seconds": 20.5}
- `10:37:59` ⚠ /aeo/2015 old: {"pages": 486, "n": 10, "k": 1, "series": 82638, "values": 2381120, "listed": 82638, "written_mb": 14.3, "ok": true, "peak_mb": 2576, "seconds": 20.9}
- `10:38:13` ✅ /seds new: {"pages": 515, "n": 11, "k": 1, "series": 48358, "values": 2570000, "listed": 48358, "written_mb": 9.7, "ok": true, "peak_mb": 457, "seconds": 14.1}
- `10:38:29` ✅ /seds old: {"pages": 515, "n": 11, "k": 1, "series": 48358, "values": 2570000, "listed": 48358, "written_mb": 9.7, "ok": true, "peak_mb": 835, "seconds": 15.6}
