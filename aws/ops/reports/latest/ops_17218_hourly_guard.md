# ops 17218 - the hourly guard inside AWS

**Status:** failure  
**Duration:** 15.8s  
**Finished:** 2026-12-24T15:49:01+00:00  

## Log
- `15:48:47` engine created
- `15:48:51` the governor leaves the guard and its hourly schedule alone
- `15:48:53` may refuse an address on the live bucket and take it back: {"ok": false, "refused": null, "block_readable": null, "failed": "AccessDenied"}
- `15:49:01` first look: ok True, downloads: normal; database: normal
- `15:49:01` ✗ the guard is not proven, so no schedule was made
