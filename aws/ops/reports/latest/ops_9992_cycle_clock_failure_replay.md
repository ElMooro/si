# ops 9992 - cycle clock failure replay

**Status:** success  
**Duration:** 30.0s  
**Finished:** 2026-12-23T09:49:04+00:00  

## Log
- `09:48:34` 7ff52f63: status failed, phase snapshot, started 2026-12-21T23:30:31.593165+00:00
- `09:48:34` 1a81dc12: status failed, phase snapshot, started 2026-12-22T23:30:31.409184+00:00
## replay snapshot + compile

- `09:48:37` snapshot data/cycle-clock.json ok
- `09:48:38` snapshot data/cycle-clock-history.json ok
- `09:48:39` snapshot data/aaii-sentiment.json ok
- `09:48:40` snapshot data/activity-nowcast.json ok
- `09:48:41` snapshot data/bank-stress.json ok
- `09:48:41` snapshot data/bea-economic.json ok
- `09:48:42` snapshot data/bls-labor.json ok
- `09:48:43` snapshot data/bond-vol.json ok
- `09:48:44` snapshot data/bottleneck-boom.json ok
- `09:48:44` snapshot data/breadth-thrust.json ok
- `09:48:44` snapshot data/census-economic.json ok
- `09:48:47` snapshot data/china-liquidity.json ok
- `09:48:48` snapshot data/ciss-stress.json ok
- `09:48:48` snapshot data/coinbase-premium.json ok
- `09:48:49` snapshot data/commodity-curves.json ok
- `09:48:49` snapshot data/consumer-pulse.json ok
- `09:48:50` snapshot data/correlation-breaks.json ok
- `09:48:51` snapshot data/credit-equity-divergence.json ok
- `09:48:52` snapshot data/credit-stress.json ok
- `09:48:52` snapshot data/crisis-canaries.json ok
- `09:48:55` snapshot data/crisis-composite.json ok
- `09:48:55` snapshot data/cross-asset-regime.json ok
- `09:48:56` snapshot data/crypto-basis.json ok
- `09:48:56` snapshot data/crypto-cot.json ok
- `09:48:57` snapshot data/crypto-dvol.json ok
- `09:48:57` snapshot data/crypto-etf-flows.json ok
- `09:48:58` snapshot data/crypto-exchange-flows.json ok
- `09:48:58` snapshot data/crypto-funding.json ok
- `09:48:59` snapshot data/crypto-gex.json ok
- `09:48:59` snapshot data/crypto-liquidity.json ok
- `09:49:00` snapshot data/crypto-miners.json ok
- `09:49:00` snapshot data/crypto-options-surface.json ok
- `09:49:01` snapshot data/crypto-stablecoin-peg.json ok
- `09:49:03` snapshot data/dollar-radar.json ok
- `09:49:04` ⚠ snapshot data/eps-revision-velocity.json: ValueError: Research artifact exceeds bound
- `09:49:04` Traceback (most recent call last):
- `09:49:04`   File "/home/runner/work/si/si/aws/ops/STAGED/ops_9992_cycle_clock_failure_replay.py", line 37, in main
- `09:49:04`     legacy[k] = S.snapshot(s3, BUCKET, k)
- `09:49:04`                 ^^^^^^^^^^^^^^^^^^^^^^^^^
- `09:49:04`   File "/home/runner/work/si/si/aws/lambdas/justhodl-cycle-clock/source/cycle_research_store.py", line 59, in snapshot
- `09:49:04`     raw=reader(client,bucket)(key);doc=json.loads(raw)
- `09:49:04`         ^^^^^^^^^^^^^^^^^^^^^^^^^^
- `09:49:04`   File "/home/runner/work/si/si/aws/lambdas/justhodl-cycle-clock/source/cycle_research_store.py", line 43, in read
- `09:49:04`     raw=bounded(client.get_object(Bucket=bucket,Key=REDACTED'Body'])
- `09:49:04`         ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
- `09:49:04`   File "/home/runner/work/si/si/aws/lambdas/justhodl-cycle-clock/source/cycle_research_store.py", line 25, in bounded
- `09:49:04`     if len(raw)>MAX:raise ValueError('Research artifact exceeds bound')
- `09:49:04`                     ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
- `09:49:04` ValueError: Research artifact exceeds bound
- `09:49:04` ⚠ compile failed (see traceback)
