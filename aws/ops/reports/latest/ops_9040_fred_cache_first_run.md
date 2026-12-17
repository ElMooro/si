## 1. deploys and schedule

**Status:** success  
**Duration:** 257.5s  
**Finished:** 2026-12-17T08:01:28+00:00  

## Log
- `07:57:11` justhodl-fred-cache deployed 2026-12-17T07:56:40.878+0000, 512 MB, 600 s
- `07:57:11` ✅ justhodl-fred-cache is deployed
- `07:57:11` justhodl-us-cycle deployed 2026-12-17T07:56:46.000+0000, 768 MB, 600 s
- `07:57:11` ✅ justhodl-us-cycle is redeployed with the new shim
- `07:57:11` ✅ schedule cron(15 22 * * ? *) ENABLED
- `07:57:11` ✅ bucket schedule manifest: added justhodl-fred-cache-daily (backup in the private bucket)
## 2. first run of the cache refresher

- `08:00:43` ✅ the refresher wrote data/fred-cache-status.json
- `08:00:43` status: version 1.0.0, wrote_cache True, counts {"fresh": 207, "kept_old": 0, "missing": 0, "series": 207}, 199.7 s, newest obs 2026-12-17
- `08:00:43` ✅ the refresher rewrote data/fred-cache.json
- `08:00:43` ✅ 207 of 207 series fresh
- `08:00:43` newest point and fetch time: {"DGS10": ["2026-12-15", "2026-12-17T07:58:17.747126+00:00"], "ICSA": ["2026-12-05", "2026-12-17T07:58:53.756189+00:00"], "JTSQUR": ["2026-10-01", "2026-12-17T07:59:03.660866+00:00"], "DRTSCILM": ["2026-10-01", "2026-12-17T07:58:31.238836+00:00"], "DFII10": ["2026-12-15", "2026-12-17T07:58:13.627269+00:00"], "T5YIFR": ["2026-12-16", "2026-12-17T07:59:48.271294+00:00"], "UNRATE": ["2026-11-01", "2026-12-17T07:59:56.580603+00:00"]}
- `08:00:43` ✅ cache points were fetched in this run
- `08:00:43` ✅ 10y yield in the cache is current (2026-12-15)
## 3. US cycle engine reads fresh FRED dates

- `08:01:28` ✅ us-cycle wrote data/us-cycle.json
- `08:01:28` us-cycle 1.1.0 generated 2026-12-17T08:01:20.846946+00:00, score {"score_0_100": 54.9, "level": "WATCH", "components": [{"id": "sahm", "z": -0.12, "w": 0.2}, {"id": "sloos", "z": 0.11, "w": 0.15}, {"id": "claims", "z": -1.02, "w": 0.12}, {"id": "quits", "z": -0.8, "w": 0.1}, {"id": "copper_gold", "z": 0, "w": 0.12}, {"id": "real_10y", "z": 2.46, "w": 0.08}, {"id"
- `08:01:28` sahm               as_of 2026-11-01 value {"value": -0.03, "signal": "NORMAL"}
- `08:01:28` sloos              as_of 2026-10-01 value {"signal": "NORMAL"}
- `08:01:28` claims             as_of 2026-12-05 value {"signal": "NORMAL"}
- `08:01:28` quits              as_of 2026-10-01 value {"signal": "NORMAL"}
- `08:01:28` copper_gold        as_of 2026-12-16 value {"signal": "WATCH"}
- `08:01:28` term_premium       as_of 2026-12-11 value {"signal": "NORMAL"}
- `08:01:28` real_10y           as_of 2026-12-15 value {"signal": "WATCH"}
- `08:01:28` infl_5y5y          as_of 2026-12-16 value {"signal": "NORMAL"}
- `08:01:28` buffett            as_of 2026-07-01 value {"signal": "WATCH"}
- `08:01:28` margin_debt        as_of 2026-07-01 value {"signal": "WATCH"}
- `08:01:28` semis_leadership   as_of 2026-12-17 value {"z": -1.64, "signal": "WATCH"}
- `08:01:28` ✅ sahm as of 2026-11-01 (needs 2026-10-03 or later)
- `08:01:28` ✅ sloos as of 2026-10-01 (needs 2026-05-31 or later)
- `08:01:28` ✅ claims as of 2026-12-05 (needs 2026-11-26 or later)
- `08:01:28` ✅ quits as of 2026-10-01 (needs 2026-09-08 or later)
- `08:01:28` ✅ real_10y as of 2026-12-15 (needs 2026-12-07 or later)
- `08:01:28` ✅ infl_5y5y as of 2026-12-16 (needs 2026-12-07 or later)
- `08:01:28` ✅ term_premium as of 2026-12-11 (needs 2026-11-26 or later)
- `08:01:28` problems: 0
