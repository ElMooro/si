# ops 9996 - portwatch waits out the IMF quota throttle, one live run

**Status:** success  
**Duration:** 45.0s  
**Finished:** 2026-12-23T19:22:37+00:00  

## Data

| body | bytes | chokepoints | content_type | extract | function_error | generated_at | info | item | key | layer | length | max_records | ok | port_cargo_modified | port_cargo_timeout | probe | seconds | service_status | status | worst | written |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| {"published": true, "generated_at": "2026-12-23T19:21:59.208920+00:00", "http_attempts": 41, "throttled_attempts": 0, "portfolio_action": "WAIT"} |  |  |  |  | None |  |  |  |  |  |  |  |  |  |  |  | 36 |  | 200 |  |  |
|  |  | 28 |  |  |  | 2026-12-23T19:21:59.208920+00:00 |  |  |  |  |  |  | True |  |  |  |  |  |  | {"name": "Gibraltar Strait", "status": "NORMAL", "vs_baseline_pct": -16.8, "z": -1.38} | 2026-12-23T19:22:34+00:00 |
|  | 15116999 |  |  |  |  |  |  |  | data/port-cargo.json |  |  |  |  |  |  |  |  |  |  |  | 2026-12-23T12:57:56+00:00 |
|  |  |  |  |  |  |  |  |  |  |  |  |  |  | 2026-12-15T11:11:28.000+0000 | 780 |  |  |  |  |  |  |
|  |  |  |  | Query |  |  |  | 83b1bbc7b3354c5fb1f40673bb8f852e |  | Daily_Ports_Data |  | 1000 |  |  |  |  |  | 200 |  |  |  |
|  |  |  | application/json; charset=utf-8 |  |  |  | {"status": "PagingData", "modified": "2026-12-23T19:22:32.731Z"} |  |  | Daily_Ports_Data | 230 |  |  |  |  | hub_csv |  |  | 202 |  |  |
|  |  |  | application/json; charset=utf-8 |  |  |  | {"status": "PagingData", "modified": "2026-12-23T19:22:32.731Z"} |  |  | Daily_Ports_Data | 230 |  |  |  |  | imf_hub_csv |  |  | 202 |  |  |
|  |  |  | application/json;charset=utf-8 |  |  |  | {"id":"83b1bbc7b3354c5fb1f40673bb8f852e","owner":"IMF-portwatch_imf_dataviz","ownerId":"bacb861676d04bfba3a700f6d755c0b2","orgId":"weJ1QsnbMYJlCHdG","created":1 |  |  | Daily_Ports_Data | None |  |  |  |  | item_info |  |  | 200 |  |  |
|  |  |  |  | Query |  |  |  | 3da2b9ca97684916b75c4013f95d18ab |  | Daily_Chokepoints_Data |  | 10000 |  |  |  |  |  | 200 |  |  |  |
|  |  |  | application/json; charset=utf-8 |  |  |  | {"status": "Completed", "resultUrl": "https://hub.arcgis.com/api/v3/datasets/3da2b9ca97684916b75c4013f95d18ab_0/downloads/data |  |  | Daily_Chokepoints_Data | 241 |  |  |  |  | hub_csv |  |  | 200 |  |  |
|  |  |  | application/json; charset=utf-8 |  |  |  | {"status": "Completed", "resultUrl": "https://hub.arcgis.com/api/v3/datasets/3da2b9ca97684916b75c4013f95d18ab_0/downloads/data |  |  | Daily_Chokepoints_Data | 241 |  |  |  |  | imf_hub_csv |  |  | 200 |  |  |
|  |  |  | application/json;charset=utf-8 |  |  |  | {"id":"3da2b9ca97684916b75c4013f95d18ab","owner":"IMF-portwatch_imf_dataviz","ownerId":"bacb861676d04bfba3a700f6d755c0b2","orgId":"weJ1QsnbMYJlCHdG","created":1 |  |  | Daily_Chokepoints_Data | None |  |  |  |  | item_info |  |  | 200 |  |  |
|  |  |  |  | Query |  |  |  | acc668d199d1472abaaf2467133d4ca4 |  | PortWatch_ports_database |  | 1000 |  |  |  |  |  | 200 |  |  |  |
|  |  |  | application/json; charset=utf-8 |  |  |  | {"status": "Completed", "resultUrl": "https://hub.arcgis.com/api/v3/datasets/acc668d199d1472abaaf2467133d4ca4_0/downloads/data |  |  | PortWatch_ports_database | 241 |  |  |  |  | hub_csv |  |  | 200 |  |  |
|  |  |  | application/json; charset=utf-8 |  |  |  | {"status": "Completed", "resultUrl": "https://hub.arcgis.com/api/v3/datasets/acc668d199d1472abaaf2467133d4ca4_0/downloads/data |  |  | PortWatch_ports_database | 241 |  |  |  |  | imf_hub_csv |  |  | 200 |  |  |
|  |  |  | application/json;charset=utf-8 |  |  |  | {"id":"acc668d199d1472abaaf2467133d4ca4","owner":"IMF-portwatch_imf_dataviz","ownerId":"bacb861676d04bfba3a700f6d755c0b2","orgId":"weJ1QsnbMYJlCHdG","created":1 |  |  | PortWatch_ports_database | None |  |  |  |  | item_info |  |  | 200 |  |  |

## Log
- `19:21:58` ✅ code in place (1353760 bytes), modified 2026-12-23T19:21:53.000+0000
## Live run

- `19:22:34` [portwatch] layer=Daily_Chokepoints_Data rows=14280 chokepoints=28 metric=n_total worst={'name': 'Gibraltar Strait', 'z': -1.38, 'vs_baseline_pct': -16.8, 'status': 'NORMAL'}
- `19:22:34` REPORT RequestId: d383a0a8-cf3f-487e-ab85-825653899fcf	Duration: 34988.07 ms	Billed Duration: 35394 ms	Memory Size: 1024 MB	Max Memory Used: 342 MB	Init Duration: 405.34 ms
## Port cargo, last runs

- `19:22:35` 12-20 12:43 [port-cargo] DONE 0.0s — ports=2071 rows=86982 age=9d status=OK gaps=0
- `19:22:35` 12-20 12:43 REPORT RequestId: b86b27cc-a0de-4769-8641-05dcf4339274	Duration: 168541.33 ms	Billed Duration: 168989 ms	Memory Size: 1536 MB	Max Memory Used: 353 MB	Init Duration: 446.71 ms	
XRAY TraceId: 1-6b27ccc5-0eac20c0337cd917327
## IMF cached download files (read only)

- `19:22:37` ✅ portwatch published live
