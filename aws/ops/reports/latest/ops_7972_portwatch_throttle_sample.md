# ops 7972 - PortWatch throttle sample

**Status:** success  
**Duration:** 243.1s  
**Finished:** 2026-12-15T10:59:30+00:00  

## Log
## service item ids

- `10:55:27` Daily_Ports_Data http=200 serviceItemId=83b1bbc7b3354c5fb1f40673bb8f852e
- `10:55:27` PortWatch_ports_database http=200 serviceItemId=acc668d199d1472abaaf2467133d4ca4
## Hub cached download of Daily_Ports_Data

- `10:55:28` https://hub.arcgis.com/api/download/v1/items/83b1bbc7b3354c5fb1f40673bb8f852e/csv?redirect=false&layers=0 -> http=200 {"message":"Download is available at the result url.","status":"Completed","cacheStatus":"ready","resultUrl":"https://hub.arcgis.com/api/v3/datasets/83b1bbc7b3354c5fb1f40673bb8f852e_0/downloads/data?format=csv&spatialRefId=4326&where=1%3D1"}
- `10:55:28`    result HEAD http=200 len=None lastmod=Sat, 12 Dec 2026 21:32:14 GMT type=text/csv
- `10:55:28` https://www.arcgis.com/sharing/rest/content/items/83b1bbc7b3354c5fb1f40673bb8f852e?f=json -> http=200 {"id":"83b1bbc7b3354c5fb1f40673bb8f852e","owner":"IMF-portwatch_imf_dataviz","ownerId":"bacb861676d04bfba3a700f6d755c0b2","orgId":"weJ1QsnbMYJlCHdG","created":1778594317000,"modified":1796126221000,"guid":null,"name":null,"title":"Daily_Ports_Data","type":"Feature Service","typeKeywords":["ArcGIS Server","Data","Feature Access","Feature Service","Service","Singlelayer","Table","Hosted Service"],"description":"<p><strong>Source:<\/strong><\/p><ul><li>Arslanalp, S., Koepke, R., &amp; Verschuur, J. Tracking Trade from Space: An Application to Pacific Island Countries. IMF Working Paper No. 2021/225.<a target='_blank' href='https://www.imf.org/en/Publications/WP/Issues/2021/08/20/Tracking-Trade-
## throttle sample

- `10:55:28` 10:55:28 daily=OK catalog=OK chokepoints=OK
- `10:55:34` 10:55:34 daily=OK catalog=OK chokepoints=OK
- `10:55:40` 10:55:40 daily=OK catalog=OK chokepoints=OK
- `10:55:47` 10:55:47 daily=OK catalog=OK chokepoints=OK
- `10:55:53` 10:55:53 daily=OK catalog=OK chokepoints=OK
- `10:55:59` 10:55:59 daily=OK catalog=OK chokepoints=OK
- `10:56:05` 10:56:05 daily=OK catalog=OK chokepoints=OK
- `10:56:11` 10:56:11 daily=OK catalog=OK chokepoints=OK
- `10:56:17` 10:56:17 daily=OK catalog=OK chokepoints=OK
- `10:56:23` 10:56:23 daily=OK catalog=OK chokepoints=OK
- `10:56:29` 10:56:29 daily=OK catalog=OK chokepoints=OK
- `10:56:35` 10:56:35 daily=OK catalog=OK chokepoints=OK
- `10:56:41` 10:56:41 daily=OK catalog=OK chokepoints=OK
- `10:56:47` 10:56:47 daily=OK catalog=OK chokepoints=OK
- `10:56:53` 10:56:53 daily=OK catalog=OK chokepoints=OK
- `10:56:59` 10:56:59 daily=OK catalog=OK chokepoints=OK
- `10:57:05` 10:57:05 daily=OK catalog=OK chokepoints=OK
- `10:57:11` 10:57:11 daily=OK catalog=OK chokepoints=OK
- `10:57:17` 10:57:17 daily=OK catalog=OK chokepoints=OK
- `10:57:23` 10:57:23 daily=OK catalog=OK chokepoints=OK
- `10:57:29` 10:57:29 daily=OK catalog=OK chokepoints=OK
- `10:57:35` 10:57:35 daily=OK catalog=OK chokepoints=OK
- `10:57:41` 10:57:41 daily=OK catalog=OK chokepoints=OK
- `10:57:48` 10:57:48 daily=OK catalog=OK chokepoints=OK
- `10:57:54` 10:57:54 daily=OK catalog=OK chokepoints=OK
- `10:58:00` 10:58:00 daily=OK catalog=OK chokepoints=OK
- `10:58:06` 10:58:06 daily=OK catalog=OK chokepoints=OK
- `10:58:12` 10:58:12 daily=OK catalog=OK chokepoints=OK
- `10:58:18` 10:58:18 daily=OK catalog=OK chokepoints=OK
- `10:58:24` 10:58:24 daily=OK catalog=OK chokepoints=OK
- `10:58:30` 10:58:30 daily=OK catalog=OK chokepoints=OK
- `10:58:36` 10:58:36 daily=OK catalog=OK chokepoints=OK
- `10:58:42` 10:58:42 daily=OK catalog=OK chokepoints=OK
- `10:58:48` 10:58:48 daily=OK catalog=OK chokepoints=OK
- `10:58:54` 10:58:54 daily=OK catalog=OK chokepoints=OK
- `10:59:00` 10:59:00 daily=OK catalog=OK chokepoints=OK
- `10:59:06` 10:59:06 daily=OK catalog=OK chokepoints=OK
- `10:59:12` 10:59:12 daily=OK catalog=OK chokepoints=OK
- `10:59:18` 10:59:18 daily=OK catalog=OK chokepoints=OK
- `10:59:24` 10:59:24 daily=OK catalog=OK chokepoints=OK
- `10:59:30` tally ok/throttled: {"daily": [40, 0], "catalog": [40, 0], "chokepoints": [40, 0]}
- `10:59:30` ✅ done
