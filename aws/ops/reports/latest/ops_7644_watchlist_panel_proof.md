# ops 7644 - live proof: blank watchlist rows after 0df80a2f (read-only)

**Status:** success  
**Duration:** 461.9s  
**Finished:** 2026-12-13T00:37:04+00:00  

## Data

| priced | rows |
|---|---|
| 3 | 360 |

## Log
- `00:29:22` installing playwright
- `00:29:25` served watchlist script: new jh-tv-watchlist.js?v=20261005-wl3&dsk=20261211
- `00:29:33` lists in the panel: 485; TradingView capture noted: 2026-08-24T19:40:21.010523+00:00
- `00:31:03` Country Import Prices: 59 rows, 0 show a value now (blank before: 59)
- `00:31:03`   sample with value: []
- `00:31:03`   still blank: [('ECONOMICS:JPIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:JP, ECON'), ('ECONOMICS:EUIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:EMU, ECO'), ('ECONOMICS:INIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:IN, ECON'), ('ECONOMICS:TWIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:TW, ECON'), ('ECONOMICS:TRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:TR, ECON'), ('ECONOMICS:CAIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:CA, ECON'), ('ECONOMICS:BRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:BR, ECON'), ('ECONOMICS:VNIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:VN, ECON'), ('ECONOMICS:CNIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:CN, ECON'), ('ECONOMICS:DEIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:DE, ECON'), ('ECONOMICS:ESIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:ES, ECON'), ('ECONOMICS:FRIPRI', '—', 'no bars under worldbank:TM.VAL.MRCH.XD.WD:FR, ECON')]
- `00:32:33` Central Bank Balance Sheet: 89 rows, 0 show a value now (blank before: 89)
- `00:32:33`   sample with value: []
- `00:32:33`   still blank: [('ECONOMICS:USCBBS', '…', ''), ('ECONOMICS:EUCBBS', '…', ''), ('ECONOMICS:JPCBBS', '…', ''), ('ECONOMICS:CNCBBS', '…', ''), ('ECONOMICS:INCBBS', '…', ''), ('ECONOMICS:ESCBBS', '…', ''), ('ECONOMICS:QACBBS', '…', ''), ('ECONOMICS:KECBBS', '…', ''), ('ECONOMICS:GHCBBS', '…', ''), ('ECONOMICS:CLCBBS', '…', ''), ('ECONOMICS:EGCBBS', '…', ''), ('ECONOMICS:ITCBBS', '…', '')]
- `00:34:03` Current Account to GDP: 26 rows, 0 show a value now (blank before: 26)
- `00:34:03`   sample with value: []
- `00:34:03`   still blank: [('ECONOMICS:LBCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:LB, ECON'), ('ECONOMICS:GRCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:GR, ECON'), ('ECONOMICS:YECAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:YE, ECON'), ('ECONOMICS:TRCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:TR, ECON'), ('ECONOMICS:PKCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:PK, ECON'), ('ECONOMICS:MACAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:MA, ECON'), ('ECONOMICS:USCAG', '—', 'no bars under fred:BPBLTT01USQ188S'), ('ECONOMICS:EGCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:EG, ECON'), ('ECONOMICS:BRCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:BR, ECON'), ('ECONOMICS:INCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:IN, ECON'), ('ECONOMICS:HTCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:HT, ECON'), ('ECONOMICS:FRCAG', '—', 'no bars under worldbank:BN.CAB.XOKA.GD.ZS:FR, ECON')]
- `00:35:33` Special Drawing Rights / currencies pair: 57 rows, 0 show a value now (blank before: 57)
- `00:35:33`   sample with value: []
- `00:35:33`   still blank: [('FX_IDC:SGDXDR', '—', 'no bars under SGDXDR=X, FX_IDC:SGDXDR'), ('FX_IDC:USDWCU', '—', 'no bars under USDWCU=X, FX_IDC:USDWCU'), ('FX_IDC:XDRUSD', '—', 'no bars under XDRUSD=X, FX_IDC:XDRUSD'), ('FX_IDC:XDRDKX', '—', 'no bars under FX_IDC:XDRDKX'), ('FX_IDC:XDREUR', '—', 'no bars under bisfx:XDR:EUR:D, FX_IDC:XDREUR'), ('FX_IDC:XDRTHB', '—', 'no bars under bisfx:XDR:THB:D, FX_IDC:XDRTHB'), ('FX_IDC:XDRAED', '—', 'no bars under bisfx:XDR:AED:D, FX_IDC:XDRAED'), ('FX_IDC:XDRCHF', '—', 'no bars under bisfx:XDR:CHF:D, FX_IDC:XDRCHF'), ('FX_IDC:XDRCNY', '—', 'no bars under bisfx:XDR:CNY:D, FX_IDC:XDRCNY'), ('FX_IDC:XDRJPY', '—', 'no bars under bisfx:XDR:JPY:D, FX_IDC:XDRJPY'), ('FX_IDC:XDRINR', '—', 'no bars under bisfx:XDR:INR:D, FX_IDC:XDRINR'), ('FX_IDC:XDRMXN', '—', 'no bars under bisfx:XDR:MXN:D, FX_IDC:XDRMXN')]
- `00:37:03` Banking Sector : Banks = Liquidity Proxy: 129 rows, 3 show a value now (blank before: 129)
- `00:37:03`   sample with value: [('AMEX:KRE', '62.54'), ('NASDAQ:QABA', '57.96'), ('AMEX:XLF', '54.29')]
- `00:37:03`   still blank: [('NASDAQ:NQEM30', '…', ''), ('NASDAQ:KRX', '…', ''), ('NASDAQ:BKXTR', '…', ''), ('NASDAQ:BANK', '…', ''), ('EURONEXT:BANK', '…', ''), ('NASDAQ:GBKX', '…', ''), ('NASDAQ:BKX', '…', ''), ('NASDAQ:KRZ', '…', ''), ('NASDAQ:KRXTR', '…', ''), ('NASDAQ:BKO', '…', ''), ('SPCFD:SPF', '…', ''), ('EUREX:FESB1!', '…', '')]
- `00:37:03` page errors: 0 []
