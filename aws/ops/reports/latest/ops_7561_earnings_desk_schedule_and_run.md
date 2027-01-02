# ops 7561 - earnings desk schedule and first run

**Status:** success  
**Duration:** 40.4s  
**Finished:** 2026-12-12T04:20:17+00:00  

## Log
- `04:19:38` scheduler role may invoke justhodl-earnings: allowed
- `04:19:38` schedule created
- `04:19:38` ✅ schedule justhodl-earnings-weekdays ENABLED cron(30 12 ? * MON-FRI *) UTC -> justhodl-earnings
- `04:20:16` invoked in 38 s, error None: {"statusCode": 200, "body": "{\"v\": \"1.2.0\", \"status\": \"LIVE\"}"}
- `04:20:17` written 2026-12-12T04:20:17+00:00: v 1.2.0, as of 2026-12-12, status LIVE, reporters 1743, beat rate 54.3, universe join {'status': 'LIVE', 'matched': 1002, 'of': 1743, 'why': None}
- `04:20:17` beat league 250 rows, report dates ['2026-11-11']..['2026-12-11'], top ['SGAPY', 'GUNGF', 'EVFM', 'ICCC', 'MRLN', 'NMAX', 'ROC', 'SLND']
- `04:20:17` transcripts scanned 42, picks ['FEIM', 'PPIH', 'PL', 'CHWY', 'SFIX', 'DLTH', 'CASY', 'BIRK']
- `04:20:17` ✅ the earnings desk is live again (1743 reporters in 35 days)
