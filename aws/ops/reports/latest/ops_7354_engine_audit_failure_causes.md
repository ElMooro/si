# ops 7354 - why the failing or silent engines fail (read-only)

**Status:** success  
**Duration:** 7.3s  
**Finished:** 2026-12-11T01:40:47+00:00  

## Log
## justhodl-estimate-revisions

- `01:40:42` [ERROR] ValueError: Original received calendar required Traceback (most recent call last): File "/var/task/lambda_function.py", line 440, in lambda_handler cale
- `01:40:42` newest REPORT: REPORT RequestId: <tok> Duration: 568.51 ms Billed Duration: 569 ms Memory Size: 512 MB Max Memory Used: 130 MB XRAY TraceId: <tok> SegmentId: 8fddfd9b7d4bb23e Sampled: true
## justhodl-signal-genealogy

- `01:40:42` [ERROR] ValueError: <tok> Traceback (most recent call last): File "/var/task/lambda_function.py", line 33, in lambda_handler result=run(client,client,cutoff,Pat
- `01:40:42` newest REPORT: REPORT RequestId: <tok> Duration: 307725.32 ms Billed Duration: 307726 ms Memory Size: 2048 MB Max Memory Used: 571 MB XRAY TraceId: <tok> SegmentId: 54fc659ac155310c Sampled: true
## justhodl-outcome-checker

- `01:40:42` [PRICE-AT] ACLX@2026-09-20: HTTP Error 404: Not Found
- `01:40:42` [PRICE-AT] ACLX@2026-09-30: HTTP Error 404: Not Found
- `01:40:42` [PRICE-AT] CCMP@2026-10-02: HTTP Error 404: Not Found
- `01:40:42` [PRICE-AT] CCMP@2026-09-25: HTTP Error 404: Not Found
- `01:40:42` [PRICE-AT] CCMP@2026-10-18: HTTP Error 404: Not Found
- `01:40:42` [PRICE-AT] PKK@2026-09-13: HTTP Error 404: Not Found
- `01:40:42` newest REPORT: REPORT RequestId: <tok> Duration: 900000.00 ms Billed Duration: 900000 ms Memory Size: 1024 MB Max Memory Used: 411 MB Status: timeout XRAY TraceId: <tok> SegmentId: a4d87a16147341b4 Sampled: true
## justhodl-data-census

- `01:40:42` no error lines in the newest three streams
- `01:40:42` newest REPORT: REPORT RequestId: <tok> Duration: 900000.00 ms Billed Duration: 900000 ms Memory Size: 3008 MB Max Memory Used: 2178 MB Status: timeout XRAY TraceId: <tok> SegmentId: 44f3be79ff106ed3 Sampled: true
## justhodl-campaign-scan

- `01:40:42` [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold Traceback (most recent call last): File "/var/task
- `01:40:42` [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold Traceback (most recent call last): File "/var/task
- `01:40:42` [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold Traceback (most recent call last): File "/var/task
- `01:40:42` newest REPORT: REPORT RequestId: <tok> Duration: 315.69 ms Billed Duration: 316 ms Memory Size: 2048 MB Max Memory Used: 128 MB XRAY TraceId: <tok> SegmentId: bbc4b8382331b2f4 Sampled: true
## justhodl-forensic-screen

- `01:40:42` no error lines in the newest three streams
- `01:40:42` newest REPORT: REPORT RequestId: <tok> Duration: 94477.57 ms Billed Duration: 94845 ms Memory Size: 1024 MB Max Memory Used: 572 MB Init Duration: 367.04 ms XRAY TraceId: <tok> SegmentId: 01a8dca416b4dec9 Sampled: t
## justhodl-stock-volatility

- `01:40:43` [ERROR] RuntimeError: SPY's last banked bar is 2026-12-08, the manifest says 2026-12-07: the bank is mid-fold Traceback (most recent call last): File "/var/task
- `01:40:43` [ERROR] RuntimeError: SPY's last banked bar is 2026-12-09, the manifest says 2026-12-08: the bank is mid-fold Traceback (most recent call last): File "/var/task
- `01:40:43` [ERROR] RuntimeError: SPY's last banked bar is 2026-12-10, the manifest says 2026-12-09: the bank is mid-fold Traceback (most recent call last): File "/var/task
- `01:40:43` newest REPORT: REPORT RequestId: <tok> Duration: 285.93 ms Billed Duration: 286 ms Memory Size: 2048 MB Max Memory Used: 127 MB XRAY TraceId: <tok> SegmentId: 8c533050be8b18ea Sampled: true
## justhodl-systemic-stress

- `01:40:43` [systemic-stress] composite 75.9/100 (STRESSED) | euro CISS pct 38.3 | frag 99.1 (ACUTE FRAGMENTATION) | ciss=4 sov=7 errors=8
- `01:40:43` [systemic-stress] composite 75.2/100 (STRESSED) | euro CISS pct 38.3 | frag 96.3 (ACUTE FRAGMENTATION) | ciss=8 sov=11 errors=0
- `01:40:43` newest REPORT: REPORT RequestId: <tok> Duration: 150000.00 ms Billed Duration: 150000 ms Memory Size: 256 MB Max Memory Used: 103 MB Status: timeout XRAY TraceId: <tok> SegmentId: 51dfa646edf455f5 Sampled: true
## justhodl-port-cargo

- `01:40:43` [ERROR] ValueError: Complete provider query failed Traceback (most recent call last): File "/var/task/lambda_function.py", line 536, in lambda_handler return ca
- `01:40:43` newest REPORT: REPORT RequestId: <tok> Duration: 70591.30 ms Billed Duration: 71139 ms Memory Size: 1536 MB Max Memory Used: 344 MB Init Duration: 547.50 ms XRAY TraceId: <tok> SegmentId: 71156bfaca6458fa Sampled: t
## justhodl-esma-ratings

- `01:40:43` [ERROR] RuntimeError: GET <url> failed: HTTPError: HTTP Error 502: Bad Gateway Traceback (most recent call last): File "/var/task/lambda_function.py", line 310,
- `01:40:43` newest REPORT: REPORT RequestId: <tok> Duration: 300320.79 ms Billed Duration: 300503 ms Memory Size: 1024 MB Max Memory Used: 110 MB Init Duration: 181.86 ms XRAY TraceId: <tok> SegmentId: f81bd37a7d6978e0 Sampled:
## justhodl-sector-rotation

- `01:40:43` [ERROR] RuntimeError: Native sector publication failed; inspect reviewed request evidence Traceback (most recent call last): File "/var/task/lambda_function.py"
- `01:40:43` newest REPORT: REPORT RequestId: <tok> Duration: 274.31 ms Billed Duration: 275 ms Memory Size: 1024 MB Max Memory Used: 244 MB XRAY TraceId: <tok> SegmentId: d0d4d57653f46875 Sampled: true
## justhodl-credit-before-equity

- `01:40:44` [WARNING] 2026-12-10T22:36:01.489Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.490Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.497Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.498Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.505Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.508Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.525Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` [WARNING] 2026-12-10T22:36:01.550Z <tok> Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `01:40:44` newest REPORT: REPORT RequestId: <tok> Duration: 27920.91 ms Billed Duration: 28352 ms Memory Size: 3008 MB Max Memory Used: 752 MB Init Duration: 430.95 ms XRAY TraceId: <tok> SegmentId: f6a31f9ba8082cbd Sampled: t
## justhodl-cycle-clock

- `01:40:44` no error lines in the newest three streams
- `01:40:44` newest REPORT: REPORT RequestId: <tok> Duration: 48071.88 ms Billed Duration: 48443 ms Memory Size: 512 MB Max Memory Used: 387 MB Init Duration: 370.75 ms XRAY TraceId: <tok> SegmentId: 2632f90941631eaf Sampled: tr
## justhodl-macro-nowcast

- `01:40:44` no error lines in the newest three streams
- `01:40:44` newest REPORT: REPORT RequestId: <tok> Duration: 11649.66 ms Billed Duration: 11928 ms Memory Size: 512 MB Max Memory Used: 160 MB Init Duration: 277.61 ms XRAY TraceId: <tok> SegmentId: 89a50b9c725cc1ec Sampled: tr
## bls-labor-agent

- `01:40:44` no error lines in the newest three streams
- `01:40:44` newest REPORT: REPORT RequestId: <tok> Duration: 6755.08 ms Billed Duration: 7266 ms Memory Size: 512 MB Max Memory Used: 109 MB Init Duration: 510.58 ms XRAY TraceId: <tok> SegmentId: cd74b23dbdcc8378 Sampled: true
## justhodl-freight-pulse

- `01:40:45` no error lines in the newest three streams
- `01:40:45` newest REPORT: REPORT RequestId: <tok> Duration: 11686.03 ms Billed Duration: 12219 ms Memory Size: 512 MB Max Memory Used: 104 MB Init Duration: 532.87 ms XRAY TraceId: <tok> SegmentId: 89d3698302585afd Sampled: tr
## justhodl-dealer-gex

- `01:40:45` no error lines in the newest three streams
- `01:40:45` newest REPORT: REPORT RequestId: <tok> Duration: 4872.81 ms Billed Duration: 5322 ms Memory Size: 2048 MB Max Memory Used: 101 MB Init Duration: 448.91 ms XRAY TraceId: <tok> SegmentId: 2909935f01939fb3 Sampled: tru
## justhodl-miss-detector

- `01:40:45` [massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here
- `01:40:45` [massive-standin] Massive is off: nothing held for /v2/aggs/grouped/locale/us/market/stocks/<day> - refused here
- `01:40:45` [miss] http_get fail <url> HTTP Error 403: Forbidden
- `01:40:45` newest REPORT: REPORT RequestId: <tok> Duration: 649.84 ms Billed Duration: 1033 ms Memory Size: 1024 MB Max Memory Used: 97 MB Init Duration: 382.33 ms XRAY TraceId: <tok> SegmentId: 99b2dbbc5ed4f421 Sampled: true
## justhodl-world-data

- `01:40:45` UNCHANGED {"version": "1.0.0", "bank_indicators": 29468, "waiting": 0, "converted": 0, "left": 0, "empty": 0, "errors": 0, "to_try_again": 0, "imf": {"read": fa
- `01:40:45` newest REPORT: REPORT RequestId: <tok> Duration: 711.93 ms Billed Duration: 1194 ms Memory Size: 3008 MB Max Memory Used: 153 MB Init Duration: 481.53 ms XRAY TraceId: <tok> SegmentId: 1275f6797ed7fb2d Sampled: true
## justhodl-capital-inflows-countries

- `01:40:45` no error lines in the newest three streams
- `01:40:45` newest REPORT: REPORT RequestId: <tok> Duration: 201.53 ms Billed Duration: 715 ms Memory Size: 1024 MB Max Memory Used: 94 MB Init Duration: 513.15 ms XRAY TraceId: <tok> SegmentId: 65286060278c536e Sampled: true
## justhodl-equity-ftd

- `01:40:46` [ftd] 202612b: HTTP Error 404: Not Found
- `01:40:46` [ftd] 202612a: HTTP Error 404: Not Found
- `01:40:46` [ftd] 202611b: HTTP Error 404: Not Found
- `01:40:46` newest REPORT: REPORT RequestId: <tok> Duration: 9040.97 ms Billed Duration: 9561 ms Memory Size: 512 MB Max Memory Used: 192 MB Init Duration: 519.76 ms XRAY TraceId: <tok> SegmentId: 516d2dd535d8ae2d Sampled: true
## justhodl-sec-10kq

- `01:40:46` SEC Atom publication refused: ValueError
- `01:40:46` newest REPORT: REPORT RequestId: <tok> Duration: 4131.93 ms Billed Duration: 4449 ms Memory Size: 768 MB Max Memory Used: 145 MB Init Duration: 316.37 ms XRAY TraceId: <tok> SegmentId: 7b1c865d5c3e8396 Sampled: true
## treasury-api

- `01:40:46` no error lines in the newest three streams
- `01:40:46` newest REPORT: REPORT RequestId: <tok> Duration: 2.33 ms Billed Duration: 521 ms Memory Size: 512 MB Max Memory Used: 93 MB Init Duration: 518.15 ms XRAY TraceId: <tok> SegmentId: 7b2078f618fe3a35 Sampled: true
## macro-financial-intelligence

- `01:40:46` no error lines in the newest three streams
- `01:40:46` newest REPORT: REPORT RequestId: <tok> Duration: 133.10 ms Billed Duration: 681 ms Memory Size: 512 MB Max Memory Used: 89 MB Init Duration: 547.43 ms XRAY TraceId: <tok> SegmentId: 2d195d891e8e3b4e Sampled: true
## justhodl-symbology-master

- `01:40:47` {"ok": true, "n_tickers": 10341, "n_ciks": 7952, "raw_key": "data/raw/v2/sec/<tok>/<tok>.bin.gz"}
- `01:40:47` newest REPORT: REPORT RequestId: <tok> Duration: 30752.75 ms Billed Duration: 31267 ms Memory Size: 1024 MB Max Memory Used: 309 MB Init Duration: 514.12 ms XRAY TraceId: <tok> SegmentId: f652501c7a7ad9e2 Sampled: t
## justhodl-fund-owners

- `01:40:47` no error lines in the newest three streams
- `01:40:47` newest REPORT: REPORT RequestId: <tok> Duration: 411.75 ms Billed Duration: 754 ms Memory Size: 4096 MB Max Memory Used: 96 MB Init Duration: 341.67 ms XRAY TraceId: <tok> SegmentId: d4457c7b34ac7750 Sampled: true
## justhodl-liquidity-profile

- `01:40:47` no error lines in the newest three streams
- `01:40:47` newest REPORT: REPORT RequestId: <tok> Duration: 20843.41 ms Billed Duration: 21381 ms Memory Size: 1024 MB Max Memory Used: 238 MB Init Duration: 536.76 ms XRAY TraceId: <tok> SegmentId: fec9bac8e3ff0eb4 Sampled: t
## justhodl-equity-research

- `01:40:47` [fmp-bankfirst] first hit: hits=1 own=0 stale=0 misses=0 unshaped=0 passthrough=1 bypassed=0 errors=0 bank_time=0.2s
- `01:40:47` [polygon_get] v3/snapshot/options/CF → HTTP 403
- `01:40:47` [fmp-bankfirst] first hit: hits=1 own=0 stale=0 misses=0 unshaped=0 passthrough=1 bypassed=0 errors=0 bank_time=0.4s
- `01:40:47` [polygon_get] v3/snapshot/options/THG → HTTP 403
- `01:40:47` [fmp-bankfirst] first hit: hits=1 own=0 stale=0 misses=0 unshaped=0 passthrough=1 bypassed=0 errors=0 bank_time=0.3s
- `01:40:47` newest REPORT: REPORT RequestId: <tok> Duration: 3267.70 ms Billed Duration: 3268 ms Memory Size: 1024 MB Max Memory Used: 232 MB XRAY TraceId: <tok> SegmentId: ebe2eca81bca8f25 Sampled: true
- `01:40:47` ✅ read complete
