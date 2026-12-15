# ops 7971 - port-cargo failure probe

**Status:** success  
**Duration:** 6.5s  
**Finished:** 2026-12-15T09:46:15+00:00  

## Log
## log streams (last 5)

- `09:46:10` stream 2026/12/14/[$LATEST]716c16ed4b394b76abae760ebff2b045
- `09:46:10`   12-14 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:46:10`   12-14 12:40:38 START RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:46:10`   12-14 12:40:40 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py", line 222, in calculate
    result = module._nativ
- `09:46:10`   12-14 12:40:40 END RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274
- `09:46:10`   12-14 12:40:40 REPORT RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274	Duration: 2947.60 ms	Billed Duration: 3471 ms	Memory Size: 1536 MB	Max Memory Used: 186 MB	Init Duration: 522.75 ms	
XRAY TraceId: 1-6b1fe3c5-3abdc7de2ab2b755412ccdd1	SegmentId: 84ef6826317d3aae	Sampled: true
- `09:46:10`   12-14 12:41:40 START RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:46:10`   12-14 12:41:43 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py", line 222, in calculate
    result = module._nativ
- `09:46:10`   12-14 12:41:43 END RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274
- `09:46:10`   12-14 12:41:43 REPORT RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274	Duration: 2958.53 ms	Billed Duration: 2959 ms	Memory Size: 1536 MB	Max Memory Used: 217 MB	
XRAY TraceId: 1-6b1fe3c5-3abdc7de2ab2b755412ccdd1	SegmentId: 3f554525ccc99136	Sampled: true
- `09:46:10`   12-14 12:43:36 START RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:46:10`   12-14 12:43:39 [ERROR] CaptureError: Whole provider acquisition failed
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 536, in lambda_handler
    return cargo_store.run(sys.modules[__name__], event, context)
  File "/var/task/cargo_store.py", line 256, in run
    result = calculate(module, session)
  File "/var/task/cargo_store.py", line 222, in calculate
    result = module._nativ
- `09:46:10`   12-14 12:43:39 END RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274
- `09:46:10`   12-14 12:43:39 REPORT RequestId: b86b1fe3-a0de-4769-8641-05dcf4339274	Duration: 3255.53 ms	Billed Duration: 3256 ms	Memory Size: 1536 MB	Max Memory Used: 246 MB	
XRAY TraceId: 1-6b1fe3c5-3abdc7de2ab2b755412ccdd1	SegmentId: 8500b0b6b5581c36	Sampled: true
- `09:46:10` stream 2026/12/13/[$LATEST]8ec8347a65b647e4857b7dbaebd7d03d
- `09:46:10`   12-13 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:46:10`   12-13 12:40:37 START RequestId: b86b1e92-20de-4769-8641-05dcf4339274 Version: $LATEST
- `09:46:10`   12-13 12:41:45 [port-cargo] DONE 0.0s — ports=2071 rows=86982 age=9d status=OK gaps=0
- `09:46:10`   12-13 12:41:47 END RequestId: b86b1e92-20de-4769-8641-05dcf4339274
- `09:46:10`   12-13 12:41:47 REPORT RequestId: b86b1e92-20de-4769-8641-05dcf4339274	Duration: 69751.94 ms	Billed Duration: 70176 ms	Memory Size: 1536 MB	Max Memory Used: 344 MB	Init Duration: 423.89 ms	
XRAY TraceId: 1-6b1e9245-2826cf0b45dde6e54f78a5f8	SegmentId: f77a5d5cbf80508d	Sampled: true
- `09:46:10` stream 2026/12/12/[$LATEST]20630da42b514bdaad8ed4b1eb62bc45
- `09:46:10`   12-12 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:46:10`   12-12 12:40:37 START RequestId: b86b1d40-a0de-4769-8641-05dcf4339274 Version: $LATEST
- `09:46:10`   12-12 12:41:46 [port-cargo] DONE 0.0s — ports=2071 rows=86982 age=8d status=OK gaps=0
- `09:46:10`   12-12 12:41:47 END RequestId: b86b1d40-a0de-4769-8641-05dcf4339274
- `09:46:10`   12-12 12:41:47 REPORT RequestId: b86b1d40-a0de-4769-8641-05dcf4339274	Duration: 69940.43 ms	Billed Duration: 70481 ms	Memory Size: 1536 MB	Max Memory Used: 344 MB	Init Duration: 539.75 ms	
XRAY TraceId: 1-6b1d40c5-3da8df5014cbb2be3ab40506	SegmentId: 032b7943888aa3fc	Sampled: true
- `09:46:11` stream 2026/12/11/[$LATEST]1cde65a6a5e84b578ba98f0a36fdd108
- `09:46:11`   12-11 12:40:37 INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `09:46:11`   12-11 12:40:37 START RequestId: b86b1bef-20de-4769-8641-05dcf4339274 Version: $LATEST
- `09:46:11`   12-11 12:41:44 [port-cargo] DONE 0.0s — ports=2071 rows=86982 age=7d status=OK gaps=0
- `09:46:11`   12-11 12:41:46 END RequestId: b86b1bef-20de-4769-8641-05dcf4339274
- `09:46:11`   12-11 12:41:46 REPORT RequestId: b86b1bef-20de-4769-8641-05dcf4339274	Duration: 68632.12 ms	Billed Duration: 69155 ms	Memory Size: 1536 MB	Max Memory Used: 344 MB	Init Duration: 522.23 ms	
XRAY TraceId: 1-6b1bef45-37f0b74c3f1e34672188c43f	SegmentId: 9e7a4377eda2a4a6	Sampled: true
## S3 inputs

- `09:46:11` data/port-cargo.json 2026-12-13T12:41:48+00:00 bytes=15119951 etag="d720d1ded24af02e0672b249e057c782"
- `09:46:11` data/warm/portwatch/layer-choice.json 2026-08-11T22:29:24+00:00 bytes=234 etag="df5c7ba271bf75098f3b526c40d96349"
- `09:46:11` data/portwatch.json 2026-12-13T11:21:23+00:00 bytes=9217036 etag="e6a54afa44871473a342b74287cf2803"
- `09:46:11` data/impact/exposure-graph.json 2026-12-15T05:10:32+00:00 bytes=980619 etag="fecd789d2fc167561c0f4ed76989bdcd"
- `09:46:11` data/impact/betas.json 2026-12-15T05:10:34+00:00 bytes=11057 etag="66dd3461f53945d14e5450c6ede84489"
- `09:46:11` layer-choice: {"layer_url": "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0/query", "service": "Daily_Ports_Data", "layer_index": 0, "datefield": "date", "chosen_at": "2026-08-11T22:29:23+00:00"}
## private attempt manifests since Dec 14 00:00 UTC

- `09:46:12` private objects total=4779 since Dec14=8
- `09:46:12` json 2026-12-14T12:40:41+00:00 13256502.bin keys=['error']
- `09:46:12` big 2026-12-14T12:40:41+00:00 86e7145c868f6de8.bin size=11059
- `09:46:12` big 2026-12-14T12:40:41+00:00 0f0fb951aba5d161.bin size=1007284
- `09:46:13` ATTEMPT 2026-12-14T12:40:40.789415+00:00 status=http_response http=200 err=None url=https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0/query?where=1%3D1&outFields=%2A&resultRecordCount=1&f=pjson body= headers={"Content-Length": "266", "Content-Type": "application/json; charset=utf-8", "Date": "Mon, 14 Dec 2026 12:40:40 GMT"}
- `09:46:13`    body(266): 
{
  "error" : 
  {
    "code" : 429, 
    "message" : "Unable to perform query. Too many requests.", 
    "details" : [
      "API calls quota exceeded (9718 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec."
    ]
  }
}
- `09:46:13` json 2026-12-14T12:41:43+00:00 c1b37987.bin keys=['error']
- `09:46:13` ATTEMPT 2026-12-14T12:41:42.854964+00:00 status=http_response http=200 err=None url=https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0/query?where=1%3D1&outFields=%2A&resultRecordCount=1&f=pjson body= headers={"Content-Length": "266", "Content-Type": "application/json; charset=utf-8", "Date": "Mon, 14 Dec 2026 12:41:42 GMT"}
- `09:46:13`    body(266): 
{
  "error" : 
  {
    "code" : 429, 
    "message" : "Unable to perform query. Too many requests.", 
    "details" : [
      "API calls quota exceeded (9408 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec."
    ]
  }
}
- `09:46:13` ATTEMPT 2026-12-14T12:43:39.305427+00:00 status=http_response http=200 err=None url=https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0/query?where=1%3D1&outFields=%2A&resultRecordCount=1&f=pjson body= headers={"Content-Length": "266", "Content-Type": "application/json; charset=utf-8", "Date": "Mon, 14 Dec 2026 12:43:39 GMT"}
- `09:46:13`    body(266): 
{
  "error" : 
  {
    "code" : 429, 
    "message" : "Unable to perform query. Too many requests.", 
    "details" : [
      "API calls quota exceeded (9267 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec."
    ]
  }
}
- `09:46:13` json 2026-12-14T12:43:40+00:00 9b7695b5.bin keys=['error']
- `09:46:13` attempts shown=3
## direct probes of PortWatch layers

- `09:46:14` services directory -> http=200 1.09s bytes=46316 ctype=application/json; charset=utf-8
- `09:46:14`    port-ish services: ['airports_latest', 'Daily_Ports_Data', 'disruptions_ExportFeatures', 'disruptions_with_ports', 'FR24_airports', 'portsfacts', 'PortWatch_boundaries', 'PortWatch_chokepoints_database', 'PortWatch_countries', 'PortWatch_countries_database', 'PortWatch_Countries_Simplified', 'portwatch_disruptions_database', 'PortWatch_ports', 'PortWatch_ports_database', 'PortWatchPorts_globe', 'spillovers_port_level_impact', 'spillovers_port_level_impact_geo', 'spillovers_port_level_impact_geo_v2', 'PortWatch_ports_final_tilelayer']
- `09:46:15` daily meta -> http=200 0.25s bytes=18298 ctype=application/json; charset=utf-8
- `09:46:15`    name=Daily_Ports_Data oid=ObjectId maxRec=1000 editDate=1796734377461 fields=[('date', 'esriFieldTypeDateOnly'), ('year', 'esriFieldTypeInteger'), ('month', 'esriFieldTypeInteger'), ('day', 'esriFieldTypeInteger'), ('portid', 'esriFieldTypeString'), ('portname', 'esriFieldTypeString'), ('country', 'esriFieldTypeString'), ('ISO3', 'esriFieldTypeString'), ('portcalls_container', 'esriFieldTypeInteger'), ('portcalls_dry_bulk', 'esriFieldTypeInteger'), ('portcalls_general_cargo', 'esriFieldTypeInteger'), ('portcalls_roro', 'esriFieldTypeInteger'), ('portcalls_tanker', 'esriFieldTypeInteger'), ('portcalls_cargo', 'esriFieldTypeInteger'), ('portcalls', 'esriFieldTypeInteger'), ('import_container', 'esriFieldTypeInteger'), ('import_dry_bulk', 'esriFieldTypeInteger'), ('import_general_cargo', 'esriFieldTypeInteger'), ('import_roro', 'esriFieldTypeInteger'), ('import_tanker', 'esriFieldTypeInteger'), ('import_cargo', 'esriFieldTypeInteger'), ('import', 'esriFieldTypeInteger'), ('export_container', 'esriFieldTypeInteger'), ('export_dry_bulk', 'esriFieldTypeInteger'), ('export_general_cargo', 'esriFieldTypeInteger'), ('export_roro', 'esriFieldTypeInteger'), ('export_tanker', 'esriFieldTypeInteger'), ('export_cargo', 'esriFieldTypeInteger'), ('export', 'esriFieldTypeInteger'), ('ObjectId', 'esriFieldTypeOID')]
- `09:46:15` catalog meta -> http=200 0.19s bytes=22193 ctype=application/json; charset=utf-8
- `09:46:15`    name=PortWatch_ports_database oid=ObjectId maxRec=1000 editDate=1795221437073 fields=[('portid', 'esriFieldTypeString'), ('portname', 'esriFieldTypeString'), ('country', 'esriFieldTypeString'), ('ISO3', 'esriFieldTypeString'), ('continent', 'esriFieldTypeString'), ('fullname', 'esriFieldTypeString'), ('lat', 'esriFieldTypeDouble'), ('lon', 'esriFieldTypeDouble'), ('vessel_count_total', 'esriFieldTypeInteger'), ('vessel_count_container', 'esriFieldTypeDouble'), ('vessel_count_dry_bulk', 'esriFieldTypeDouble'), ('vessel_count_general_cargo', 'esriFieldTypeDouble'), ('vessel_count_RoRo', 'esriFieldTypeDouble'), ('vessel_count_tanker', 'esriFieldTypeDouble'), ('industry_top1', 'esriFieldTypeString'), ('industry_top2', 'esriFieldTypeString'), ('industry_top3', 'esriFieldTypeString'), ('share_country_maritime_import', 'esriFieldTypeDouble'), ('share_country_maritime_export', 'esriFieldTypeDouble'), ('LOCODE', 'esriFieldTypeString'), ('pageid', 'esriFieldTypeString'), ('countrynoaccents', 'esriFieldTypeString'), ('ObjectId', 'esriFieldTypeOID')]
- `09:46:15` daily probe 1 row -> http=200 0.16s bytes=267 ctype=application/json; charset=utf-8
- `09:46:15`    
{
  "error" : 
  {
    "code" : 429, 
    "message" : "Unable to perform query. Too many requests.", 
    "details" : [
      "API calls quota exceeded (10254 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec."
    ]
  }
}
- `09:46:15` daily latest -> http=200 0.16s bytes=267 ctype=application/json; charset=utf-8
- `09:46:15`    
{
  "error" : 
  {
    "code" : 429, 
    "message" : "Unable to perform query. Too many requests.", 
    "details" : [
      "API calls quota exceeded (10305 request units)! maximum allowed request units (6000) per Minute. Retry after 60 sec."
    ]
  }
}
- `09:46:15` ✅ done 2026-12-15T09:46:09.087092+00:00
