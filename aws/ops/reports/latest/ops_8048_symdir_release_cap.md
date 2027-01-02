# ops 8048 - lift the trigger-cap hold on justhodl-symdir

**Status:** success  
**Duration:** 30.8s  
**Finished:** 2026-12-15T23:52:08+00:00  

## Data

| direct_ok | released |
|---|---|
| 2 | {"justhodl-symdir": 30, "justhodl-tv-bars": null} |

## Log
- `23:51:37` held under breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called: ['justhodl-symdir', 'justhodl-tv-bars']
- `23:51:37` ledger lambda:ecb-data-daily-updater stage=CAP status=applied breach=None
- `23:51:37` ledger lambda:google-trends-agent stage=CAP status=applied breach=None
- `23:51:37` ledger lambda:justhodl-event-coordinator stage=CAP status=reapplied breach=None
- `23:51:37` ledger lambda:justhodl-miss-calibrator stage=CAP status=reapplied breach=None
- `23:51:37` ledger lambda:justhodl-symdir stage=CAP status=applied breach=breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called
- `23:51:37` ledger lambda:justhodl-tv-bars stage=CAP status=applied breach=breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called
- `23:51:37` ledger lambda:ofrapi stage=CAP status=applied breach=None
- `23:51:40` release_cap justhodl-symdir: reserved 0 -> 30; governor said {"function": "justhodl-symdir", "status": "restored", "mtd_at_release": 13.981054}
- `23:51:40` release_cap justhodl-tv-bars: reserved 0 -> None; governor said {"function": "justhodl-tv-bars", "status": "restored", "mtd_at_release": 0.375811}
- `23:51:47` direct /health -> 200, 420 bytes
- `23:52:08` direct /series?id=FRED%3AWALCL -> 200, 31380 bytes
