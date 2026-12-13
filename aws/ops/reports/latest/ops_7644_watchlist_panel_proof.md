# ops 7644 - live proof: blank watchlist rows after 0df80a2f (read-only)

**Status:** success  
**Duration:** 462.6s  
**Finished:** 2026-12-13T05:22:01+00:00  

## Data

| priced | rows |
|---|---|
| 155 | 360 |

## Log
- `05:14:18` installing playwright
- `05:14:22` served watchlist script: new jh-tv-watchlist.js?v=20261005-wl3&dsk=20261211
- `05:14:30` lists in the panel: 485; TradingView capture noted: 2026-08-24T19:40:21.010523+00:00
- `05:16:00` Country Import Prices: 59 rows, 34 show a value now (blank before: 59)
- `05:16:00`   sample with value: [('ECONOMICS:INIPRI', '182.20'), ('ECONOMICS:TRIPRI', '161.00'), ('ECONOMICS:CAIPRI', '133.50'), ('ECONOMICS:BRIPRI', '154.00'), ('ECONOMICS:CNIPRI', '153.90'), ('ECONOMICS:DEIPRI', '135.30')]
- `05:16:00`   still blank: [('ECONOMICS:JPIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:JP, ECON'), ('ECONOMICS:EUIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:EMU, ECO'), ('ECONOMICS:TWIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:TW, ECON'), ('ECONOMICS:VNIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:VN, ECON'), ('ECONOMICS:FRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:FR, ECON'), ('ECONOMICS:HKIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:HK, ECON'), ('ECONOMICS:ITIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:IT, ECON'), ('ECONOMICS:PKIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:PK, ECON'), ('ECONOMICS:LKIPRI', '…', 'Loading the full history the chart uses…'), ('ECONOMICS:LVIPRI', '…', 'Loading the full history the chart uses…'), ('ECONOMICS:MXIPRI', '…', 'Loading the full history the chart uses…'), ('ECONOMICS:SEIPRI', '…', 'Loading the full history the chart uses…')]
- `05:17:30` Central Bank Balance Sheet: 89 rows, 46 show a value now (blank before: 89)
- `05:17:30`   sample with value: [('ECONOMICS:KRCBBS', '4160355.83B'), ('ECONOMICS:SECBBS', '4972.35B'), ('ECONOMICS:KZCBBS', '52751.74B'), ('ECONOMICS:JOCBBS', '45.97B'), ('ECONOMICS:ISCBBS', '3084.54B'), ('ECONOMICS:UACBBS', '4021.31B')]
- `05:17:30`   still blank: [('ECONOMICS:USCBBS', '…', ''), ('ECONOMICS:EUCBBS', '…', ''), ('ECONOMICS:JPCBBS', '…', ''), ('ECONOMICS:CNCBBS', '…', ''), ('ECONOMICS:INCBBS', '…', ''), ('ECONOMICS:ESCBBS', '…', ''), ('ECONOMICS:QACBBS', '…', ''), ('ECONOMICS:KECBBS', '…', ''), ('ECONOMICS:GHCBBS', '…', ''), ('ECONOMICS:CLCBBS', '…', ''), ('ECONOMICS:EGCBBS', '…', ''), ('ECONOMICS:ITCBBS', '…', '')]
- `05:19:00` Current Account to GDP: 26 rows, 24 show a value now (blank before: 26)
- `05:19:00`   sample with value: [('ECONOMICS:LBCAG', '-28.10'), ('ECONOMICS:GRCAG', '-5.61'), ('ECONOMICS:YECAG', '-7.72'), ('ECONOMICS:TRCAG', '-1.90'), ('ECONOMICS:PKCAG', '-0.1100'), ('ECONOMICS:MACAG', '-2.50')]
- `05:19:00`   still blank: [('ECONOMICS:EUCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:EMU, ECO'), ('ECONOMICS:TWCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:TW, ECON')]
- `05:20:30` Special Drawing Rights / currencies pair: 57 rows, 47 show a value now (blank before: 57)
- `05:20:30`   sample with value: [('FX_IDC:XDREUR', '1.23'), ('FX_IDC:XDRTHB', '45.27'), ('FX_IDC:XDRAED', '4.91'), ('FX_IDC:XDRCHF', '1.14'), ('FX_IDC:XDRCNY', '8.92'), ('FX_IDC:XDRJPY', '214.78')]
- `05:20:30`   still blank: [('FX_IDC:SGDXDR', '—', 'no bars under SGDXDR=X, FX_IDC:SGDXDR'), ('FX_IDC:USDWCU', '—', 'no bars under USDWCU=X, FX_IDC:USDWCU'), ('FX_IDC:XDRUSD', '—', 'no bars under XDRUSD=X, FX_IDC:XDRUSD'), ('FX_IDC:XDRDKX', '—', 'no bars under FX_IDC:XDRDKX'), ('FX_IDC:XDRNOX', '—', 'no bars under FX_IDC:XDRNOX'), ('FX_IDC:XDRWCU', '—', 'no bars under FX_IDC:XDRWCU'), ('FX_IDC:XDRBRX', '—', 'no bars under FX_IDC:XDRBRX'), ('FX_IDC:USDXDR', '—', 'no bars under USDXDR=X, FX_IDC:USDXDR'), ('FX_IDC:WCUXDR', '—', 'no bars under FX_IDC:WCUXDR'), ('FX_IDC:AUXXDR', '—', 'no bars under FX_IDC:AUXXDR')]
- `05:22:00` Banking Sector : Banks = Liquidity Proxy: 129 rows, 4 show a value now (blank before: 129)
- `05:22:00`   sample with value: [('AMEX:KRE', '62.54'), ('NASDAQ:QABA', '57.96'), ('AMEX:XLF', '54.29'), ('AMEX:IXG', '122.48')]
- `05:22:00`   still blank: [('NASDAQ:NQEM30', '…', ''), ('NASDAQ:KRX', '…', ''), ('NASDAQ:BKXTR', '…', ''), ('NASDAQ:BANK', '…', ''), ('EURONEXT:BANK', '…', ''), ('NASDAQ:GBKX', '…', ''), ('NASDAQ:BKX', '…', ''), ('NASDAQ:KRZ', '…', ''), ('NASDAQ:KRXTR', '…', ''), ('NASDAQ:BKO', '…', ''), ('SPCFD:SPF', '…', ''), ('EUREX:FESB1!', '…', '')]
- `05:22:00` page errors: 0 []
