# ops 17247 - the $400 guard goes in

**Status:** success  
**Duration:** 101.5s  
**Finished:** 2026-12-25T17:14:16+00:00  

## Log
- `17:12:45` ✅ justhodl-spend-governor: its tests pass on this machine
- `17:12:45` ✅ justhodl-spend-backstop: its tests pass on this machine
- `17:12:46` ✅ the AWS alert it reads is there, at $400
- `17:13:04` ✅ the guard says: version 1.9.0, limit $400.0, stage NORMAL 
- `17:13:18` step 1 would pause 149 engines (read only)
- `17:13:37` step 2 would pause 905 engines (read only)
- `17:13:58` step 3 would pause 1051 engines (read only)
- `17:13:59` ✅ selftest on the test engine: held and released
- `17:14:01` ✅ anomaly_selftest on the test engine: held and released
- `17:14:02` ✅ storm_selftest on the test engine: held and released
- `17:14:13` ✅ the second guard looks: downloads: normal; database: normal
- `17:14:15` ✅ a full look: limit $400.0 from budget, stage NORMAL, nothing paused
- `17:14:15` ✅ the symbol engine is still off
- `17:14:15` ✅ no other engine is held by this change
- `17:14:16` ✅ the $600 alert is gone, the $400 one stands
- `17:14:16` ✅ the storage report nobody reads is on its free version (about $2.60 a month)
