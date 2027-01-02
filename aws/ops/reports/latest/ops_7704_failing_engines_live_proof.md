# ops 7704 - live proof of the fixed engines

**Status:** success  
**Duration:** 361.5s  
**Finished:** 2026-12-13T19:03:28+00:00  

## Log
## 1. cycle-clock / nowcast replay on the Dec 12 measurements (repo code)

- `18:57:26` justhodl-cycle-clock as of 2026-12-12T18:43:00+00:00
- `18:57:27`   as of 2026-12-12T18:43: data/report-measurements.json -> 2026-12-12T15:37
- `18:57:27`   as of 2026-12-12T18:43: data/cycle-clock.json -> 2026-12-10T23:31
- `18:57:27`   as of 2026-12-12T18:43: data/cycle-clock-history.json -> 2026-09-20T23:31
- `18:57:27`   as of 2026-12-12T18:43: data/aaii-sentiment.json -> 2026-12-12T16:44
- `18:57:27`   as of 2026-12-12T18:43: data/activity-nowcast.json -> 2026-12-12T12:30
- `18:57:27`   as of 2026-12-12T18:43: data/bank-stress.json -> 2026-12-11T15:01
- `18:57:27`   as of 2026-12-12T18:43: data/bea-economic.json -> 2026-12-12T16:10
- `18:57:27`   as of 2026-12-12T18:43: data/bls-labor.json -> 2026-12-12T16:10
- `18:57:28`   as of 2026-12-12T18:43: data/bond-vol.json -> 2026-12-12T14:17
- `18:57:28`   as of 2026-12-12T18:43: data/bottleneck-boom.json -> 2026-12-12T13:32
- `18:57:28`   as of 2026-12-12T18:43: data/breadth-thrust.json -> 2026-12-11T21:47
- `18:57:28`   as of 2026-12-12T18:43: data/census-economic.json -> 2026-12-12T16:10
- `18:57:28`   as of 2026-12-12T18:43: data/china-liquidity.json -> 2026-12-11T14:31
- `18:57:28`   as of 2026-12-12T18:43: data/ciss-stress.json -> 2026-12-12T07:12
- `18:57:28`   as of 2026-12-12T18:43: data/coinbase-premium.json -> 2026-12-12T10:57
- `18:57:28`   as of 2026-12-12T18:43: data/commodity-curves.json -> 2026-12-11T21:48
- `18:57:28`   as of 2026-12-12T18:43: data/consumer-pulse.json -> 2026-12-12T12:40
- `18:57:29`   as of 2026-12-12T18:43: data/correlation-breaks.json -> 2026-12-11T22:00
- `18:57:29`   as of 2026-12-12T18:43: data/credit-equity-divergence.json -> 2026-12-11T21:00
- `18:57:29`   as of 2026-12-12T18:43: data/credit-stress.json -> 2026-12-11T20:01
- `18:57:29`   as of 2026-12-12T18:43: data/crisis-canaries.json -> 2026-12-12T13:32
- `18:57:29`   as of 2026-12-12T18:43: data/crisis-composite.json -> 2026-12-12T15:47
- `18:57:29`   as of 2026-12-12T18:43: data/cross-asset-regime.json -> 2026-12-11T20:35
- `18:57:29`   as of 2026-12-12T18:43: data/crypto-basis.json -> 2026-12-12T02:25
- `18:57:29`   as of 2026-12-12T18:43: data/crypto-cot.json -> 2026-12-11T21:59
- `18:57:29`   as of 2026-12-12T18:43: data/crypto-dvol.json -> 2026-12-12T01:15
- `18:57:29`   as of 2026-12-12T18:43: data/crypto-etf-flows.json -> 2026-12-11T21:50
- `18:57:29`   as of 2026-12-12T18:43: data/crypto-exchange-flows.json -> 2026-12-11T21:55
- `18:57:30`   as of 2026-12-12T18:43: data/crypto-funding.json -> 2026-09-09T04:43
- `18:57:30`   as of 2026-12-12T18:43: data/crypto-gex.json -> 2026-12-12T05:37
- `18:57:30`   as of 2026-12-12T18:43: data/crypto-liquidity.json -> 2026-12-11T22:01
- `18:57:30`   as of 2026-12-12T18:43: data/crypto-miners.json -> 2026-12-12T12:30
- `18:57:30`   as of 2026-12-12T18:43: data/crypto-options-surface.json -> 2026-12-12T01:20
- `18:57:30`   as of 2026-12-12T18:43: data/crypto-stablecoin-peg.json -> 2026-12-12T01:45
- `18:57:30`   as of 2026-12-12T18:43: data/dollar-radar.json -> 2026-12-11T19:16
- `18:57:30`   as of 2026-12-12T18:43: data/eps-revision-velocity.json -> 2026-12-12T11:01
- `18:57:30`   as of 2026-12-12T18:43: data/eurodollar-plumbing.json -> 2026-12-12T12:03
- `18:57:31`   as of 2026-12-12T18:43: data/fed-nlp.json -> 2026-12-12T04:28
- `18:57:31`   as of 2026-12-12T18:43: data/fed-speak.json -> 2026-12-12T11:01
- `18:57:31`   as of 2026-12-12T18:43: data/fedwatch.json -> 2026-12-11T23:00
- `18:57:31`   as of 2026-12-12T18:43: data/firm-stress.json -> 2026-12-12T03:00
- `18:57:31`   as of 2026-12-12T18:43: data/fomc-reaction.json -> 2026-12-11T21:46
- `18:57:31`   as of 2026-12-12T18:43: data/global-business-cycle.json -> 2026-12-12T12:02
- `18:57:31`   as of 2026-12-12T18:43: data/global-liquidity.json -> 2026-12-11T14:00
- `18:57:31`   as of 2026-12-12T18:43: data/global-stress.json -> 2026-12-11T19:35
- `18:57:31`   as of 2026-12-12T18:43: data/gold-equity-rotation.json -> 2026-12-11T22:45
- `18:57:32`   as of 2026-12-12T18:43: data/historical-analogs.json -> 2026-12-11T22:36
- `18:57:32`   as of 2026-12-12T18:43: data/hyperliquid-perps.json -> 2026-12-12T03:10
- `18:57:32`   as of 2026-12-12T18:43: data/labor-leading.json -> 2026-12-12T16:44
- `18:57:32`   as of 2026-12-12T18:43: data/liquidity-credit-engine.json -> 2026-12-12T18:22
- `18:57:32`   as of 2026-12-12T18:43: data/liquidity-flow.json -> 2026-12-12T16:44
- `18:57:32`   as of 2026-12-12T18:43: data/liquidity-inflection.json -> 2026-12-12T12:10
- `18:57:32`   as of 2026-12-12T18:43: data/liquidity-pulse.json -> 2026-12-12T16:03
- `18:57:32`   as of 2026-12-12T18:43: data/macro-leads.json -> 2026-12-12T12:20
- `18:57:33`   as of 2026-12-12T18:43: data/macro-nowcast.json -> 2026-12-10T18:43
- `18:57:33`   as of 2026-12-12T18:43: data/macro-surprise.json -> 2026-12-11T21:49
- `18:57:33`   as of 2026-12-12T18:43: data/move-index.json -> 2026-12-12T13:20
- `18:57:33`   as of 2026-12-12T18:43: data/onchain-ratios.json -> 2026-12-12T15:31
- `18:57:33`   as of 2026-12-12T18:43: data/regime-composite.json -> 2026-12-12T17:00
- `18:57:33`   as of 2026-12-12T18:43: data/regime-map.json -> 2026-12-11T21:01
- `18:57:33`   as of 2026-12-12T18:43: data/regime-playbook.json -> 2026-12-12T14:30
- `18:57:33`   as of 2026-12-12T18:43: data/regime.json -> 2026-12-12T13:05
- `18:57:33`   as of 2026-12-12T18:43: data/retail-sentiment.json -> 2026-12-11T19:10
- `18:57:33`   as of 2026-12-12T18:43: data/risk-regime.json -> 2026-12-11T22:08
- `18:57:34`   as of 2026-12-12T18:43: data/sector-rotation.json -> 2026-12-12T18:38
- `18:57:34`   as of 2026-12-12T18:43: data/settlement-fails.json -> 2026-12-11T21:30
- `18:57:34`   as of 2026-12-12T18:43: data/skew-tail-hedging.json -> 2026-12-11T22:31
- `18:57:34`   as of 2026-12-12T18:43: data/sovereign-fiscal.json -> 2026-12-12T07:11
- `18:57:34`   as of 2026-12-12T18:43: data/stress-scenarios.json -> 2026-12-12T15:42
- `18:57:34`   as of 2026-12-12T18:43: data/systemic-stress.json -> 2026-12-12T12:08
- `18:57:34`   as of 2026-12-12T18:43: data/tail-risk.json -> 2026-12-11T21:55
- `18:57:34`   as of 2026-12-12T18:43: data/tic-flows.json -> 2026-12-11T21:45
- `18:57:34`   as of 2026-12-12T18:43: data/treasury-noise.json -> 2026-12-12T13:30
- `18:57:34`   as of 2026-12-12T18:43: data/us-cycle.json -> 2026-12-12T12:20
- `18:57:34`   as of 2026-12-12T18:43: data/vix-curve.json -> 2026-12-11T23:01
- `18:57:35`   as of 2026-12-12T18:43: data/vol-regime.json -> 2026-12-12T17:00
- `18:57:35`   as of 2026-12-12T18:43: data/vvix-vov-regime.json -> 2026-12-11T22:03
- `18:57:35`   as of 2026-12-12T18:43: data/yen-carry.json -> 2026-12-12T12:03
- `18:57:35`   as of 2026-12-12T18:43: data/yield-curve.json -> 2026-12-12T13:53
- `18:57:37` ✅ compile ok in 10.8s
- `18:57:37` justhodl-macro-nowcast as of 2026-12-12T18:43:00+00:00
- `18:57:37`   as of 2026-12-12T18:43: data/report-measurements.json -> 2026-12-12T15:37
- `18:57:38`   as of 2026-12-12T18:43: data/macro-nowcast.json -> 2026-12-10T18:43
- `18:57:38` ✅ compile ok in 0.9s
## 2. one run each

- `18:57:38` justhodl-proven-alpha invoked ($LATEST) status=202
- `18:57:39` justhodl-morning-intelligence invoked ($LATEST) status=202
- `18:57:39` justhodl-portfolio-snapshot invoked (live) status=202
- `18:57:39` justhodl-signal-genealogy invoked ($LATEST) status=202
- `18:58:00` justhodl-portfolio-snapshot: REPORT RequestId: f27e43a9-2873-4a4c-9fd4-3f394d2ef172 Duration: 2282.44 ms Billed Duration: 2854 ms Memory Size: 512 MB Max Memory Used: 112 MB Init Duration: 571.05 ms 
XRAY TraceId: 1-6b1eeaa3-69ce76f9449e243f2bdc37a0 SegmentId: d9f89e620a9b2f3c Sampled: true
- `18:58:21` justhodl-morning-intelligence: REPORT RequestId: a7c9b5e7-ccd6-4cbb-8121-9773e8d96177 Duration: 32529.44 ms Billed Duration: 33208 ms Memory Size: 1536 MB Max Memory Used: 489 MB Init Duration: 677.89 ms 
XRAY TraceId: 1-6b1eeaa2-28f252df2c19dadf76e393a1 SegmentId: ce97c71030198877 Sampled: true
- `19:00:03` justhodl-proven-alpha: REPORT RequestId: 045ddd7b-651b-4aeb-9ef8-89dc926ae221 Duration: 124258.22 ms Billed Duration: 124765 ms Memory Size: 512 MB Max Memory Used: 126 MB Init Duration: 505.93 ms 
XRAY TraceId: 1-6b1eeaa2-42e36951250ada9f3786432e SegmentId: 9683a1e26f2b8222 Sampled: true
- `19:03:28` justhodl-signal-genealogy: [ERROR] ValueError: complete_original_archive_required
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 33, in lambda_handler
    result=run(client,client,cutoff,Path(directory)/'run',guard)
  File "/var/task/genealogy_native_runtime.py", line 108, in run
    ref=public
- `19:03:28` justhodl-signal-genealogy: REPORT RequestId: 13d9b4a0-5554-442d-9b89-72160cf1304d Duration: 327053.13 ms Billed Duration: 327254 ms Memory Size: 2048 MB Max Memory Used: 616 MB Init Duration: 200.00 ms 
XRAY TraceId: 1-6b1eeaa3-47b733955f2656ca38161c99 SegmentId: 78e15a6ca2e0ba19 Sampled: true
- `19:03:28` ✅ justhodl-proven-alpha finished a run
- `19:03:28` ✅ justhodl-morning-intelligence finished a run
- `19:03:28` ✅ justhodl-portfolio-snapshot finished a run
- `19:03:28` ✅ justhodl-signal-genealogy finished a run
## 3. output ages

- `19:03:28` data/proven-alpha.json 0.1 h old, 295009 bytes
- `19:03:28` learning/morning_run_log.json 0.1 h old, 643 bytes
- `19:03:28` ⚠ data/portfolio-snapshot.json: An error occurred (404) when calling the HeadObject operation: Not Found
- `19:03:28` data/cycle-clock.json 0.3 h old, 483854 bytes
- `19:03:28` data/macro-nowcast.json 0.3 h old, 2615115 bytes
- `19:03:28` genealogy data/signal-genealogy-research/artifacts/330fe4686fb56ea2ddb510692ec7586d3c2b80d36ea141d80ba4518150361f95.json 15245927 bytes 1133.5 h old
- `19:03:28` genealogy data/signal-genealogy-research/artifacts/86c62affcdf07e54cee121c867620e8c1ab4eb8e4eba369bf47fe9b3f152476d.json 2349755 bytes 1133.5 h old
- `19:03:28` genealogy data/signal-genealogy-research/artifacts/37cf95f6a401d20e4a82fe72ac9da7b5a795307390e80403efd7e414dd3cc8db.json 66946068 bytes 1116.3 h old
- `19:03:28` genealogy data/signal-genealogy-research/artifacts/4b93e486e64f1509c61ed4e384b6b6e1c529bcc3ee1dc14b7d8a7f08863d0a6b.json 2379424 bytes 1116.3 h old
- `19:03:28` genealogy data/signal-genealogy-research/artifacts/ae284ee547c287a8e54a7b1dc7243952e1c0cc529ce1482d933be18b989287b8.json 15346312 bytes 1116.3 h old
- `19:03:28` genealogy data/signal-genealogy-research/artifacts/99372bc86b0a342aa52fdff00f0d4fd8c4cc911b824f340f255a1f42407fecc2.json 79094 bytes 1109.5 h old
