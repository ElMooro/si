- `06:29:02` governor stage=NORMAL, ledger entries=6
- `06:29:02` ledger lambda:justhodl-tv-bars: {"anomaly": {"baseline_days": 14, "err": 0, "fn": "justhodl-tv-bars", "inv": 3183, "kind": "invocations", "limit": {"inv": 1179, "usd": 1.0}, "usd": 0.023}, "applied_at": "2026-12-16T02:07:37.664209+00:00", "before": {"reserved": null}, "cap_usd": 50.0, "capped_at": "2026-12-16T02:07:37.664209+00:00", "capped_from": "ANOM", "hold_no": 3, "id": "justhodl-tv-bars", "key": "lambda:justhodl-tv-bars", "lever": "lambda", "restorable": true, "stage": "CAP", "status": "applied", "usd_at_cap": 0.46347}
**Status:** success  
**Duration:** 0.8s  
**Finished:** 2026-12-18T06:29:03+00:00  

## Log
- `06:29:02` justhodl-tv-bars reserved now: 0
- `06:29:03` justhodl-symdir reserved now: 30
- `06:29:03` called#justhodl-tv-bars#20261216: {"expires_at": "1797638562", "n": "12365", "pk": "called#justhodl-tv-bars#20261216"}
- `06:29:03` self#justhodl-tv-bars#20261216: None
- `06:29:03` out#justhodl-symdir#20261216: None
- `06:29:03` called#justhodl-tv-bars#20261217: {"expires_at": "1797725273", "n": "4990", "pk": "called#justhodl-tv-bars#20261217"}
- `06:29:03` self#justhodl-tv-bars#20261217: None
- `06:29:03` out#justhodl-symdir#20261217: None
- `06:29:03` called#justhodl-tv-bars#20261218: {"expires_at": "1797811200", "n": "13803", "pk": "called#justhodl-tv-bars#20261218"}
- `06:29:03` self#justhodl-tv-bars#20261218: None
- `06:29:03` out#justhodl-symdir#20261218: None
- `06:29:03` breach breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called: {"applied_at": "2026-12-15T23:19:24.920143+00:00", "doc": "{\"id\": \"breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called\", \"at\": \"2026-12-15T23:19:22.705523+00:00\", \"source\": \"justhodl-symdir\", \"target\": \"justhodl-tv-bars\", \"kind\": \"call\", \"reason\": \"daily_called\", \"limit\": 20000, \"observed\": 20001, \"hold\": [\"justhodl-symdir\", \"justhodl-tv-bars\"], \"lineage\": {\"id\": \"symdir-e17fb350ce\", \"root\": \"justhodl-symdir\", \"hop\": 0, \"path\": [\"justhod
- `06:29:03` ✅ read
