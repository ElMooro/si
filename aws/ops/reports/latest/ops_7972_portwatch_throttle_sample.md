# ops 7972 - PortWatch throttle sample

**Status:** success  
**Duration:** 244.7s  
**Finished:** 2026-12-15T09:54:56+00:00  

## Log
## service item ids

- `09:50:51` Daily_Ports_Data http=200 serviceItemId=83b1bbc7b3354c5fb1f40673bb8f852e
- `09:50:51` PortWatch_ports_database http=200 serviceItemId=acc668d199d1472abaaf2467133d4ca4
## Hub cached download of Daily_Ports_Data

- `09:50:51` https://hub.arcgis.com/api/download/v1/items/83b1bbc7b3354c5fb1f40673bb8f852e/csv?redirect=false&layers=0 -> http=200 {"message":"Download is available at the result url.","status":"Completed","cacheStatus":"ready","resultUrl":"https://hub.arcgis.com/api/v3/datasets/83b1bbc7b3354c5fb1f40673bb8f852e_0/downloads/data?format=csv&spatialRefId=4326&where=1%3D1"}
- `09:50:52`    result HEAD http=200 len=None lastmod=Sat, 12 Dec 2026 21:32:14 GMT type=text/csv
- `09:50:52` https://www.arcgis.com/sharing/rest/content/items/83b1bbc7b3354c5fb1f40673bb8f852e?f=json -> http=200 {"id":"83b1bbc7b3354c5fb1f40673bb8f852e","owner":"IMF-portwatch_imf_dataviz","ownerId":"bacb861676d04bfba3a700f6d755c0b2","orgId":"weJ1QsnbMYJlCHdG","created":1778594317000,"modified":1796126221000,"guid":null,"name":null,"title":"Daily_Ports_Data","type":"Feature Service","typeKeywords":["ArcGIS Server","Data","Feature Access","Feature Service","Service","Singlelayer","Table","Hosted Service"],"description":"<p><strong>Source:<\/strong><\/p><ul><li>Arslanalp, S., Koepke, R., &amp; Verschuur, J. Tracking Trade from Space: An Application to Pacific Island Countries. IMF Working Paper No. 2021/225.<a target='_blank' href='https://www.imf.org/en/Publications/WP/Issues/2021/08/20/Tracking-Trade-
## throttle sample

- `09:50:52` 09:50:52 daily=OK catalog=OK chokepoints=OK
- `09:50:58` 09:50:58 daily=OK catalog=OK chokepoints=OK
- `09:51:04` 09:51:04 daily=OK catalog=OK chokepoints=OK
- `09:51:11` 09:51:11 daily=OK catalog=OK chokepoints=OK
- `09:51:17` 09:51:17 daily=OK catalog=OK chokepoints=OK
- `09:51:23` 09:51:23 daily=OK catalog=OK chokepoints=OK
- `09:51:29` 09:51:29 daily=OK catalog=OK chokepoints=OK
- `09:51:35` 09:51:35 daily=OK catalog=OK chokepoints=OK
- `09:51:42` 09:51:42 daily=OK catalog=OK chokepoints=OK
- `09:51:48` 09:51:48 daily=OK catalog=OK chokepoints=OK
- `09:51:54` 09:51:54 daily=OK catalog=OK chokepoints=OK
- `09:52:00` 09:52:00 daily=OK catalog=OK chokepoints=OK
- `09:52:06` 09:52:06 daily=OK catalog=OK chokepoints=OK
- `09:52:12` 09:52:12 daily=OK catalog=OK chokepoints=OK
- `09:52:18` 09:52:18 daily=OK catalog=OK chokepoints=OK
- `09:52:24` 09:52:24 daily=OK catalog=OK chokepoints=OK
- `09:52:30` 09:52:30 daily=OK catalog=OK chokepoints=OK
- `09:52:36` 09:52:36 daily=OK catalog=OK chokepoints=OK
- `09:52:42` 09:52:42 daily=OK catalog=OK chokepoints=OK
- `09:52:48` 09:52:48 daily=OK catalog=OK chokepoints=OK
- `09:52:54` 09:52:54 daily=OK catalog=OK chokepoints=OK
- `09:53:00` 09:53:00 daily=OK catalog=OK chokepoints=OK
- `09:53:06` 09:53:06 daily=OK catalog=OK chokepoints=OK
- `09:53:12` 09:53:12 daily=OK catalog=OK chokepoints=OK
- `09:53:18` 09:53:18 daily=OK catalog=OK chokepoints=OK
- `09:53:24` 09:53:24 daily=OK catalog=OK chokepoints=OK
- `09:53:31` 09:53:31 daily=OK catalog=OK chokepoints=OK
- `09:53:37` 09:53:37 daily=OK catalog=OK chokepoints=OK
- `09:53:43` 09:53:43 daily=OK catalog=OK chokepoints=OK
- `09:53:49` 09:53:49 daily=OK catalog=OK chokepoints=OK
- `09:53:55` 09:53:55 daily=OK catalog=OK chokepoints=OK
- `09:54:01` 09:54:01 daily=OK catalog=OK chokepoints=OK
- `09:54:07` 09:54:07 daily=OK catalog=OK chokepoints=OK
- `09:54:13` 09:54:13 daily=OK catalog=OK chokepoints=OK
- `09:54:19` 09:54:19 daily=OK catalog=OK chokepoints=OK
- `09:54:25` 09:54:25 daily=OK catalog=OK chokepoints=OK
- `09:54:31` 09:54:31 daily=OK catalog=OK chokepoints=OK
- `09:54:37` 09:54:37 daily=OK catalog=OK chokepoints=OK
- `09:54:43` 09:54:43 daily=OK catalog=OK chokepoints=OK
- `09:54:50` 09:54:50 daily=OK catalog=OK chokepoints=OK
- `09:54:56` tally ok/throttled: {"daily": [40, 0], "catalog": [40, 0], "chokepoints": [40, 0]}
- `09:54:56` ✅ done
