# ops 7972 - PortWatch throttle sample

**Status:** success  
**Duration:** 152.7s  
**Finished:** 2026-12-15T11:03:00+00:00  

## Log
## service item ids

- `11:00:28` Daily_Ports_Data http=200 serviceItemId=83b1bbc7b3354c5fb1f40673bb8f852e
- `11:00:28` PortWatch_ports_database http=200 serviceItemId=acc668d199d1472abaaf2467133d4ca4
## Hub cached download of Daily_Ports_Data

- `11:00:28` https://hub.arcgis.com/api/download/v1/items/83b1bbc7b3354c5fb1f40673bb8f852e/csv?redirect=false&layers=0 -> http=200 {"message":"Download is available at the result url.","status":"Completed","cacheStatus":"ready","resultUrl":"https://hub.arcgis.com/api/v3/datasets/83b1bbc7b3354c5fb1f40673bb8f852e_0/downloads/data?format=csv&spatialRefId=4326&where=1%3D1"}
- `11:00:29`    result HEAD http=200 len=None lastmod=Sat, 12 Dec 2026 21:32:14 GMT type=text/csv
- `11:00:29` https://www.arcgis.com/sharing/rest/content/items/83b1bbc7b3354c5fb1f40673bb8f852e?f=json -> http=200 {"id":"83b1bbc7b3354c5fb1f40673bb8f852e","owner":"IMF-portwatch_imf_dataviz","ownerId":"bacb861676d04bfba3a700f6d755c0b2","orgId":"weJ1QsnbMYJlCHdG","created":1778594317000,"modified":1796126221000,"guid":null,"name":null,"title":"Daily_Ports_Data","type":"Feature Service","typeKeywords":["ArcGIS Server","Data","Feature Access","Feature Service","Service","Singlelayer","Table","Hosted Service"],"description":"<p><strong>Source:<\/strong><\/p><ul><li>Arslanalp, S., Koepke, R., &amp; Verschuur, J. Tracking Trade from Space: An Application to Pacific Island Countries. IMF Working Paper No. 2021/225.<a target='_blank' href='https://www.imf.org/en/Publications/WP/Issues/2021/08/20/Tracking-Trade-
## throttle sample

- `11:00:29` 11:00:29 engine_probe=429(33736) latest_ordered=429(33824) count=429 one_field=429(33905) catalog_ids=OK
- `11:00:35` 11:00:35 engine_probe=429(40390) latest_ordered=429 count=OK one_field=429(40642) catalog_ids=OK
- `11:00:42` 11:00:42 engine_probe=429(46529) latest_ordered=429(46607) count=OK one_field=429 catalog_ids=OK
- `11:00:49` 11:00:49 engine_probe=429(53559) latest_ordered=429(53628) count=OK one_field=429(53826) catalog_ids=OK
- `11:00:56` 11:00:56 engine_probe=429(59863) latest_ordered=429(59838) count=OK one_field=429(60062) catalog_ids=OK
- `11:01:02` 11:01:02 engine_probe=429(8339) latest_ordered=429(8424) count=OK one_field=429(8523) catalog_ids=OK
- `11:01:08` 11:01:08 engine_probe=429(14746) latest_ordered=429(14850) count=OK one_field=429(14964) catalog_ids=OK
- `11:01:15` 11:01:15 engine_probe=429(21056) latest_ordered=429(21149) count=OK one_field=429(21149) catalog_ids=OK
- `11:01:21` 11:01:21 engine_probe=429(26869) latest_ordered=429(26943) count=OK one_field=429(27056) catalog_ids=OK
- `11:01:27` 11:01:27 engine_probe=429(32958) latest_ordered=429(33079) count=OK one_field=429(33151) catalog_ids=OK
- `11:01:33` 11:01:33 engine_probe=429(39092) latest_ordered=429(39183) count=OK one_field=429(39314) catalog_ids=OK
- `11:01:45` 11:01:45 engine_probe=429(45429) latest_ordered=429(50399) count=OK one_field=429(50485) catalog_ids=OK
- `11:01:51` 11:01:51 engine_probe=429(56618) latest_ordered=429(56679) count=OK one_field=429(56768) catalog_ids=OK
- `11:01:57` 11:01:57 engine_probe=429(63040) latest_ordered=429(63117) count=OK one_field=429(63236) catalog_ids=OK
- `11:02:04` 11:02:04 engine_probe=429(9818) latest_ordered=429(9891) count=OK one_field=429(9878) catalog_ids=OK
- `11:02:10` 11:02:10 engine_probe=429(16172) latest_ordered=429(16265) count=OK one_field=429(16326) catalog_ids=OK
- `11:02:16` 11:02:16 engine_probe=429(22469) latest_ordered=429(22573) count=OK one_field=429(22664) catalog_ids=OK
- `11:02:23` 11:02:23 engine_probe=429(28368) latest_ordered=429(28477) count=OK one_field=429(28651) catalog_ids=OK
- `11:02:29` 11:02:29 engine_probe=429(35056) latest_ordered=429(35138) count=OK one_field=429(35229) catalog_ids=OK
- `11:02:35` 11:02:35 engine_probe=429(41493) latest_ordered=429(41636) count=OK one_field=429(41758) catalog_ids=OK
- `11:02:42` 11:02:42 engine_probe=429(48201) latest_ordered=429(48280) count=OK one_field=429(48339) catalog_ids=OK
- `11:02:48` 11:02:48 engine_probe=429(54706) latest_ordered=429(54800) count=OK one_field=429(54889) catalog_ids=OK
- `11:02:54` 11:02:54 engine_probe=429(60718) latest_ordered=429(60769) count=OK one_field=429(60894) catalog_ids=OK
- `11:03:00` tally ok/throttled: {"engine_probe": [0, 23], "latest_ordered": [0, 23], "count": [22, 1], "one_field": [0, 23], "catalog_ids": [23, 0]}
- `11:03:00` ✅ done
