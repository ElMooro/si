# 7059 - trade and shipping map: first light, 2026-11-29T20:36+00:00

**Status:** success  
**Duration:** 9.4s  
**Finished:** 2026-11-29T20:36:35+00:00  

## Data

| as_of | chokepoints | countries | failed_checks | ports | ran |
|---|---|---|---|---|---|
| 2026-11-20 | 28 | 180 | 0 | 2071 | 2026-11-29T20:36:29+00:00 |

## Log
## 1. The function, its code, its schedule

- `20:36:26` justhodl-trade-map: python3.12, 512 MB, 120 s, state Active, last update Successful, code changed 2026-11-29T20:35:39
- `20:36:27` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'tm_build.py']
- `20:36:27` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `20:36:27` ✅ the function and justhodl-trade-map-daily cron(10 13 * * ? *) (UTC, target justhodl-trade-map) match config.json; once a day, no self-retry, no request to any provider
## 2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `20:36:29` ✅ manifest uploaded: 1048 entries + justhodl-trade-map-daily cron(10 13 * * ? *); backup backups/schedule-manifest/20261129T203628Z/ in the private bucket
## 3. First light: one run

- `20:36:33` ✅ ONE run by hand at 20:36:29 UTC, 2.7 s: cargo to 2026-11-20, 2071 ports in 180 countries, 28 of 28 chokepoints placed, 90 ports by vessel calls, 40 notices; 256046 bytes written
## 4. What it wrote

- `20:36:34` ✅ the document is cut from the two documents as they stand now (port-cargo of 2026-11-29T12:40, PortWatch of 2026-11-29T11:20); cargo to 2026-11-20, chokepoints to 2026-11-22
- `20:36:34` ✅ all 2071 ports of the port-cargo engine are in it with that engine's own figures (0 legs differ)
- `20:36:34` ✅ all 28 chokepoints are placed and every vessel-call change is the PortWatch engine's own (118 entities, 0 differ)
- `20:36:34` Strait of Hormuz: {"id": "chokepoint6", "name": "Strait of Hormuz", "last": "2026-11-22", "now": 2.71, "previous_30d": 3.37, "prior_year": 61.86, "yoy": -95.61, "yoy_status": "defined", "preceding": 21.56, "vs_preceding": -87.41, "lon": 56.4, "lat": 26.6}
- `20:36:34` the world: {"export": {"now": 30135600, "before": 30294003, "pct": -0.52, "status": "defined", "ports": 2071}, "import": {"now": 31739861, "before": 32616826, "pct": -2.69, "status": "defined", "ports": 2071}}
- `20:36:34` ✅ nothing in it that should not be published (289695 bytes)
- `20:36:35` ✅ the site hands out the same document (2026-11-29T20:36:30+00:00)
- `20:36:35` ✅ the trade map's document is in the bucket: 2071 ports, 180 countries, 28 chokepoints
