# ops 7681 - why routed watchlist rows stay blank (read-only)

**Status:** success  
**Duration:** 65.2s  
**Finished:** 2026-12-13T00:46:26+00:00  

## Data

| page_errors | series_total |
|---|---|
| 0 | 106 |

## Log
- `00:45:21` installing playwright
- `00:45:43` modules: {'series': 'object', 'cache': 'object', 'catalog': 'object', 'expr': 'object'}
- `00:45:43` route ECONOMICS:JPIPRI       -> worldbank:TM.VAL.MRCH.XD.WD:JP
- `00:45:43` route ECONOMICS:USCBBS       -> FRED:WALCL
- `00:45:43` route ECONOMICS:EUCBBS       -> FRED:ECBASSETSW
- `00:45:43` route FX_IDC:XDREUR          -> bisfx:XDR:EUR:D
- `00:45:43` route NASDAQ:BKX             -> NASDAQ:BKX
- `00:45:43` route NASDAQ:KRX             -> NASDAQ:KRX
- `00:45:43` route ECONOMICS:FRCAG        -> worldbank:BN.CAB.XOKA.GD.ZS:FR
- `00:45:43` series responses during load: 0; first: []
- `00:45:46` before list worldbank:TM.VAL.MRCH.XD.WD:JP     jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 390 ms
- `00:45:46` before list worldbank:SL.UEM.TOTL.ZS:BH        jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 387 ms
- `00:45:46` before list worldbank:BN.CAB.XOKA.GD.ZS:FR     jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 373 ms
- `00:45:46` before list bisfx:XDR:EUR:D                    jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 328 ms
- `00:45:46` before list fred:BPBLTT01USQ188S               jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 442 ms
- `00:45:46` before list FRED:WALCL                         jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 307 ms
- `00:45:46` series responses for those calls: [('00:45:44', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3AJP'), ('00:45:44', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3AJP'), ('00:45:44', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ASL.UEM.TOTL.ZS%3ABH'), ('00:45:44', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=worldbank%3ASL.UEM.TOTL.ZS%3ABH'), ('00:45:45', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ABN.CAB.XOKA.GD.ZS%3AFR'), ('00:45:45', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=worldbank%3ABN.CAB.XOKA.GD.ZS%3AFR'), ('00:45:45', 429, 'l-data-proxy.raafouis.workers.dev/series?id=bisfx%3AXDR%3AEUR%3AD'), ('00:45:45', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=bisfx%3AXDR%3AEUR%3AD'), ('00:45:45', 429, 'l-data-proxy.raafouis.workers.dev/series?id=fred%3ABPBLTT01USQ188S'), ('00:45:45', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=fred%3ABPBLTT01USQ188S'), ('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=FRED%3AWALCL')]
- `00:45:46` opened Country Import Prices
- `00:46:26` series responses while the list loads (40 s): 89; statuses ['429', 'FAILED net::ERR_ABORTED']
- `00:46:26`   sample: [('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=fred%3AIR'), ('00:45:46', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=fred%3AIR'), ('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3AAU'), ('00:45:46', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3AAU'), ('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=ECONOMICS%3AAUIPRI'), ('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3ATN'), ('00:45:46', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3ATN'), ('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3AKR'), ('00:45:46', 'FAILED net::ERR_ABORTED', 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3AKR'), ('00:45:46', 429, 'l-data-proxy.raafouis.workers.dev/series?id=ECONOMICS%3ATNIPRI'), ('00:45:47', 429, 'l-data-proxy.raafouis.workers.dev/series?id=ECONOMICS%3AKRIPRI'), ('00:45:47', 429, 'l-data-proxy.raafouis.workers.dev/series?id=worldbank%3ATM.VAL.MRCH.XD.WD%3ADE')]
- `00:46:26`   row ['ECONOMICS:JPIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:JP, ECONOMICS:JPIPRI']
- `00:46:26`   row ['ECONOMICS:EUIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:EMU, ECONOMICS:EUIPRI']
- `00:46:26`   row ['ECONOMICS:INIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:IN, ECONOMICS:INIPRI']
- `00:46:26`   row ['ECONOMICS:TWIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:TW, ECONOMICS:TWIPRI']
- `00:46:26`   row ['ECONOMICS:TRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:TR, ECONOMICS:TRIPRI']
- `00:46:26`   row ['ECONOMICS:CAIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:CA, ECONOMICS:CAIPRI']
- `00:46:26`   row ['ECONOMICS:BRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:BR, ECONOMICS:BRIPRI']
- `00:46:26`   row ['ECONOMICS:VNIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:VN, ECONOMICS:VNIPRI']
- `00:46:26`   row ['ECONOMICS:CNIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:CN, ECONOMICS:CNIPRI']
- `00:46:26`   row ['ECONOMICS:DEIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:DE, ECONOMICS:DEIPRI']
- `00:46:26`   row ['ECONOMICS:ESIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:ES, ECONOMICS:ESIPRI']
- `00:46:26`   row ['ECONOMICS:FRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:FR, ECONOMICS:FRIPRI']
- `00:46:26`   row ['ECONOMICS:GRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:GR, ECONOMICS:GRIPRI']
- `00:46:26`   row ['ECONOMICS:HKIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:HK, ECONOMICS:HKIPRI']
- `00:46:26`   row ['ECONOMICS:ITIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:IT, ECONOMICS:ITIPRI']
- `00:46:26` after list worldbank:TM.VAL.MRCH.XD.WD:JP     jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 117 ms
- `00:46:26` after list worldbank:SL.UEM.TOTL.ZS:BH        jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 90 ms
- `00:46:26` after list worldbank:BN.CAB.XOKA.GD.ZS:FR     jhKlines=array 0 | catalog=0 | Observation history unavailable: warehouse_packet_unavailable · download unavailable · upstream original evidence unverified | 98 ms
- `00:46:26` page errors: []
