# ops 7642 - are the empty watchlist rows really empty on the live page (read-only)

**Status:** success  
**Duration:** 221.5s  
**Finished:** 2026-12-12T22:48:47+00:00  

## Log
## 1. proxy answers for a sample

- `22:45:33` NASDAQ:AAL   /quote venue ok=False no warehouse bars for AAL (US:AAL -> AAL): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quote bare ok=False no warehouse bars for AAL (US:AAL -> AAL): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quotes last=12.92
- `22:45:33` NASDAQ:AAOI  /quote venue ok=False no warehouse bars for AAOI (US:AAOI -> AAOI): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quote bare ok=False no warehouse bars for AAOI (US:AAOI -> AAOI): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quotes last=34.99
- `22:45:33` NASDAQ:AAXJ  /quote venue ok=False no warehouse bars for AAXJ (US:AAXJ -> AAXJ): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quote bare ok=False no warehouse bars for AAXJ (US:AAXJ -> AAXJ): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quotes last=98.72
- `22:45:33` NASDAQ:ADP   /quote venue ok=False no warehouse bars for ADP (US:ADP -> ADP): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quote bare ok=False no warehouse bars for ADP (US:ADP -> ADP): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quotes last=311.3
- `22:45:33` NYSE:ABBV    /quote venue ok=False no warehouse bars for ABBV (US:ABBV -> ABBV): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quote bare ok=False no warehouse bars for ABBV (US:ABBV -> ABBV): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quotes last=290.78
- `22:45:33` NYSE:A       /quote venue ok=False no warehouse bars for A (US:A -> A): ProviderDenied: TradingView upgrade refused (HTTP 400); no fall | /quote bare ok=False no warehouse bars for A (US:A -> A): ProviderDenied: TradingView upgrade refused (HTTP 400); no fall | /quotes last=176.09
- `22:45:33` NYSE:AMT     /quote venue ok=False no warehouse bars for AMT (US:AMT -> AMT): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quote bare ok=False no warehouse bars for AMT (US:AMT -> AMT): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quotes last=189.2
- `22:45:33` NYSE:ADM     /quote venue ok=False no warehouse bars for ADM (US:ADM -> ADM): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quote bare ok=False no warehouse bars for ADM (US:ADM -> ADM): ProviderDenied: TradingView upgrade refused (HTTP 400); n | /quotes last=61.86
- `22:45:33` AMEX:AEMB    /quote venue ok=False no warehouse bars for AEMB (US:AEMB -> AEMB): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quote bare ok=False no warehouse bars for AEMB (US:AEMB -> AEMB): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quotes last=39.1815
- `22:45:33` AMEX:AGOV    /quote venue ok=False no warehouse bars for AGOV (US:AGOV -> AGOV): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quote bare ok=False no warehouse bars for AGOV (US:AGOV -> AGOV): ProviderDenied: TradingView upgrade refused (HTTP 400) | /quotes last=73.1038
- `22:45:33` NASDAQ:AAPL  /quote venue ok=True 2026-12-11 | /quote bare ok=True 2026-12-11 | /quotes last=338.65
- `22:45:33` AMEX:SPY     /quote venue ok=True 2026-12-11 | /quote bare ok=True 2026-12-11 | /quotes last=705.29
- `22:45:33` NASDAQ:QQQ   /quote venue ok=True 2026-12-11 | /quote bare ok=True 2026-12-11 | /quotes last=640.57
- `22:45:33` installing playwright
## 2. the chart loader, one ticker at a time

- `22:45:55` jhKlines(AAL): bars, 5318 bars, 1378 ms
- `22:45:56` jhKlines(AAOI): bars, 3287 bars, 1162 ms
- `22:45:57` jhKlines(AAXJ): bars, 4587 bars, 1095 ms
- `22:45:58` jhKlines(ADP): bars, 11778 bars, 1220 ms
- `22:45:59` jhKlines(ABBV): bars, 3508 bars, 1072 ms
- `22:46:01` jhKlines(A): bars, 6802 bars, 1118 ms
- `22:46:02` jhKlines(AMT): bars, 7234 bars, 1027 ms
- `22:46:03` jhKlines(ADM): bars, 11778 bars, 1177 ms
- `22:46:04` jhKlines(AEMB): empty, 0 bars, 1695 ms
- `22:46:06` jhKlines(AGOV): empty, 0 bars, 1821 ms
## 3. the real watchlist panel

- `22:47:26` Real Estate: 122 rows in panel, 0 show a price; empty: [('NASDAQ:NQEM35', '—', 'no bars under NQEM35, NASDAQ:NQEM35'), ('NASDAQ:NQASPA35', '—', 'no bars under NASDAQ:NQASPA35, NQASPA35'), ('NASDAQ:NQASIA35', '—', 'no bars under NASDAQ:NQASIA35, NQASIA35'), ('NASDAQ:NQEMEA35', '—', 'no bars under NASDAQ:NQEMEA35, NQEMEA35'), ('NASDAQ:NQMEA35', '—', 'no bars under NQMEA35, NASDAQ:NQMEA35'), ('NASDAQ:NQCN35', '—', 'no bars under NQCN35, NASDAQ:NQCN35'), ('NASDAQ:NQG35', '—', 'no bars under NQG35, NASDAQ:NQG35'), ('NASDAQ:NQCA35', '—', 'no bars under NQCA35, NASDAQ:NQCA35'), ('NASDAQ:NQEU35', '—', 'no bars under NQEU35, NASDAQ:NQEU35'), ('NASDAQ:NQBR35', '—', 'no bars under NQBR35, NASDAQ:NQBR35'), ('NASDAQ:NQIL35', '—', 'no bars under NQIL35, NASDAQ:NQIL35'), ('NASDAQ:NQDMXUS35', '—', 'no bars under NASDAQ:NQDMXUS35, NQDMXUS35')]
- `22:47:26`   priced sample: []
- `22:48:47` Banking Sector : Banks = Liquidity Proxy: 129 rows in panel, 4 show a price; empty: [('NASDAQ:NQEM30', '…', ''), ('NASDAQ:KRX', '…', ''), ('NASDAQ:BKXTR', '…', ''), ('NASDAQ:BANK', '…', ''), ('EURONEXT:BANK', '…', ''), ('NASDAQ:GBKX', '…', ''), ('NASDAQ:BKX', '…', ''), ('NASDAQ:KRZ', '…', ''), ('NASDAQ:KRXTR', '…', ''), ('NASDAQ:BKO', '…', ''), ('SPCFD:SPF', '…', ''), ('EUREX:FESB1!', '…', '')]
- `22:48:47`   priced sample: [['AMEX:KRE', '62.54', ''], ['NASDAQ:QABA', '57.96', ''], ['AMEX:XLF', '54.29', ''], ['AMEX:IXG', '122.49', '']]
- `22:48:47` proxy responses >= 400: {'/series 500': 63, '/edgar-insiders/IPG.json 403': 2, '/edgar-insiders/MXS.json 403': 2, '/edgar-insiders/NQDK.json 403': 2, '/edgar-insiders/NDX.json 403': 2, '/edgar-insiders/DRBG.json 403': 2, '/edgar-insiders/NQGIT.json 403': 2, '/edgar-insiders/NQGXJP.json 403': 2, '/edgar-insiders/ADR.json 403': 2, '/edgar-insiders/NQCLSC.json 403': 2, '/edgar-insiders/NQCLSCT.json 403': 2, '/edgar-insiders/NQEM10.json 403': 2}
- `22:48:47` page errors: 0 []
