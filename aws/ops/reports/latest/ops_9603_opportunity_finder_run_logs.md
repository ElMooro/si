# Opportunity finder run logs

**Status:** success  
**Duration:** 1.0s  
**Finished:** 2026-12-17T09:57:02+00:00  

## Log
- `09:57:01` 21 log events in the last 3 hours
## Lines

- `09:57:01` 09:30:08 INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `09:57:01` 09:30:08 START RequestId: f707169b-9825-4a02-9351-34fa428653a4 Version: $LATEST
- `09:57:01` 09:30:09 [of] universe 177 symbols from data/asset-performance.json
- `09:57:01` 09:30:15 [of] prices: 177 of 177 with 400+ days
- `09:57:01` 09:30:15 [ivx] ^RVX: yahoo ^RVX: HTTP Error 404: Not Found
- `09:57:01` 09:30:15 [ivx] ^VXEEM: yahoo ^VXEEM: 13 bars, not daily
- `09:57:01` 09:30:15 [ivx] ^EVZ: yahoo ^EVZ: HTTP Error 404: Not Found
- `09:57:01` 09:30:15 [ivx] ^VXXLE: yahoo ^VXXLE: HTTP Error 404: Not Found
- `09:57:01` 09:30:16 [ivx] ^VXEWZ: yahoo ^VXEWZ: 13 bars, not daily
- `09:57:01` 09:30:16 [ivx] 14 vol indexes, 23 assets
- `09:57:01` 09:30:28 [cot] 31 markets, 39 assets
- `09:57:01` 09:31:29 [fred] IR3TIB01BRM156N: The read operation timed out
- `09:57:01` 09:31:29 [fred] IR3TIB01INM156N: The read operation timed out
- `09:57:01` 09:31:30 [carry] 16 assets
- `09:57:01` 09:31:30 [mood] 1825 points from 1991-12-28, 124 assets
- `09:57:01` 09:31:30 [value] 284 premium points from 1962-01-10 to 2026-12-06, 8 assets
- `09:57:01` 09:31:37 [of] 177 assets with rows, 54976 rows
- `09:57:01` 09:32:10 [of] analog line picked on 1996-2010: 0.5
- `09:57:01` 09:35:58 {"ok": true, "dry_run": false, "as_of": "2026-12-16", "scored": 177, "passed": ["analog", "cheap_opt", "ml", "trend"], "methods": {"cheap_opt": {"in": 48, "out": 257, "edge_out": 0.119, "now": 1}, "analog": {"in": 3771, "out": 7294, "edge_out": 0.021, "now": 2
- `09:57:01` 09:35:58 END RequestId: f707169b-9825-4a02-9351-34fa428653a4
- `09:57:01` 09:35:58 REPORT RequestId: f707169b-9825-4a02-9351-34fa428653a4	Duration: 349865.90 ms	Billed Duration: 350214 ms	Memory Size: 3008 MB	Max Memory Used: 599 MB	Init Duration: 347.67 ms	
XRAY TraceId: 1-6b23aba0-37b18edb239543d406c8d9a7	SegmentId: 2dbda34ac955da01	Sample
## Written

- `09:57:02` data/opportunity-finder: 181 objects
- `09:57:02`   data/opportunity-finder.json 176044 2026-12-17T09:35:53+00:00
- `09:57:02`   data/opportunity-finder/_state.json 190 2026-12-17T09:35:59+00:00
- `09:57:02`   data/opportunity-finder/a/%5EAXJO.json 32043 2026-12-17T09:35:58+00:00
- `09:57:02`   data/opportunity-finder/a/%5EBVSP.json 32917 2026-12-17T09:35:58+00:00
- `09:57:02`   data/opportunity-finder/a/%5EDJI.json 35901 2026-12-17T09:35:54+00:00
- `09:57:02`   data/opportunity-finder/a/%5EFCHI.json 32180 2026-12-17T09:35:58+00:00
- `09:57:02`   data/opportunity-finder/a/%5EFTSE.json 32618 2026-12-17T09:35:58+00:00
- `09:57:02`   data/opportunity-finder/a/%5EGDAXI.json 33302 2026-12-17T09:35:58+00:00
- `09:57:02` opportunity-finder-bank/: 1 objects
- `09:57:02`   opportunity-finder-bank/cache.json.gz 4027688 2026-12-17T09:35:53+00:00
