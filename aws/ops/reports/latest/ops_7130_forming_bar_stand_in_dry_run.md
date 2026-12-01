# 7130 - today's forming bar from FMP's whole-exchange quotes: rehearsal of justhodl-polygon-today 1.1.0 (read-only)

**Status:** failure  
**Duration:** 10.1s  
**Finished:** 2026-12-01T16:51:53+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed_checks | massive | read_only | stand_in |
|---|---|---|---|
| 1 | 11276 | True | 12293 |

## Log
## 1. the engine as it is (Massive's snapshot)

- `16:51:44` it said: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T16:51:43+00:00", "ny_time": "2026-12-01 11:51", "delay_minutes": 15, "host": "https://api.massive.com", "snapshot_status": "OK", "n_tickers": 13286, "n_forming": 11276, "n_stale": 0, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:36:43+00:00", "n": 11276, "seconds": 1.28}
- `16:51:44` ✅ the engine wrote today's forming bars (11276 names, session 2026-12-01, as of 2026-12-01T16:36:43+00:00, 1.3 s)
## 2. the engine with Massive refusing (FMP's whole-exchange quotes)

- `16:51:48` it said: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T16:51:44+00:00", "ny_time": "2026-12-01 11:51", "delay_minutes": 0, "host": "fmp:batch-exchange-quote", "massive": "RuntimeError", "stand_in": true, "exchanges": ["NASDAQ", "NYSE", "AMEX", "CBOE"], "n_tickers": 25598, "n_forming": 12293, "n_stale": 733, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:51:47+00:00", "n": 12293, "seconds": 3.98}
- `16:51:48` FMP answered ['NASDAQ', 'NYSE', 'AMEX', 'CBOE'] with 25598 quotes, about 9.5 MB as text, in 4.0 s; the universe (Nasdaq Trader's directory kept by justhodl-us-eod) has 13266 names
- `16:51:48` ✅ the stand-in wrote 12293 names inside the function's minute (4.0 s) and says what it is: {"for": "Massive's all-tickers snapshot", "why": "RuntimeError", "source": "fmp-batch-exchange-quote", "exchanges": ["NASDAQ", "NYSE", "AMEX", "CBOE"], "no": ["vw"]}
- `16:51:48` ✅ same key, same fields, same session and bar stamp as Massive's file; no address or key in what it says
## 3. side by side

- `16:51:48` names: Massive 11276, the stand-in 12293, in both 10796 (95.7% of Massive's names, 99.85% of the dollars traded so far); only in the stand-in 1497
- `16:51:48` largest names the stand-in lacks, by dollars traded: [('ET', '$53m'), ('ANUU', '$30m'), ('DDS', '$25m'), ('JPMPD', '$20m'), ('BACPP', '$18m'), ('JPMPL', '$15m'), ('BACPN', '$15m'), ('ANSS', '$15m'), ('MSPK', '$14m'), ('ANTT', '$14m'), ('BACPM', '$12m'), ('CECO', '$12m'), ('WFCPZ', '$12m'), ('ANTZ', '$11m'), ('BACPQ', '$11m'), ('CFR', '$8m')]
- `16:51:48` last price within 0.1%: 39.0%, within 0.5%: 76.3%, within 2%: 94.1% of 10796 names
- `16:51:48` open within 0.1%: 78.1%; high within 0.5%: 87.1%; low within 0.5%: 89.4%
- `16:51:48` volume, the stand-in against Massive: median 1.053, a tenth of names below 1.000, a tenth above 1.200
- `16:51:48` age of the stamps, minutes (newest, median, nine in ten under): Massive 15.1 / 16.8 / 76.8; the stand-in 0.0 / 0.6 / 39.5
- `16:51:48`    SPY    Massive [735.52, 739.62, 733.44, 738.48, 14164879.0, 736.5444, 1796143003707] | stand-in [735.52, 739.55, 733.44, 738.97, 14966113.0, None, 1796143906000]
- `16:51:48`    QQQ    Massive [661.38, 668.05, 659.5, 667.37, 18773925.0, 663.5734, 1796143003280] | stand-in [661.37, 668.1463, 659.5, 667.88, 20282920.0, None, 1796143904000]
- `16:51:48`    NVDA   Massive [157.035, 159.98, 155.83, 157.42, 111453821.0, 157.8678, 1796143003809] | stand-in [157.1, 159.98, 155.83, 157.605, 117736762.0, None, 1796143904000]
- `16:51:48`    AAPL   Massive [350.985, 351.72, 348.45, 350.91, 10250278.0, 350.7518, 1796143003729] | stand-in [350.935, 351.72, 348.45, 351.0758, 10880494.0, None, 1796143903000]
- `16:51:48`    TSLA   Massive [417.745, 425.56, 413.13, 423.16, 16473662.0, 419.657, 1796143003647] | stand-in [417.691, 425.45, 413.13, 424.081, 17457435.0, None, 1796143904000]
- `16:51:48`    BRK.B  Massive [574.09, 577.73, 574.09, 576.39, 774925.0, 575.9192, 1796143002200] | stand-in [574.09, 577.73, 574.09, 576.155, 889621.0, None, 1796143897000]
- `16:51:48`    IWM    Massive [274.19, 276.232, 272.35, 276.12, 9505423.0, 274.0157, 1796143003441] | stand-in [274.19, 276.44, 272.35, 276.4, 10283102.0, None, 1796143903000]
- `16:51:48`    TLT    Massive [80.5, 80.58, 79.8746, 79.92, 26573826.0, 80.2195, 1796143002769] | stand-in [80.492, 80.58, 79.87, 79.8886, 27761667.0, None, 1796143901000]
- `16:51:48` open within 0.5%: 89.8%; last price within 0.5% among the 500 most traded: 88.8%
- `16:51:48` ✅ with the Cboe file the stand-in carries nine names in ten and 99% of the dollars traded
- `16:51:48` ✗ the same session: the open is within half a percent on nine names in ten, and the last price within 2% (the stand-in is real time, Massive's tape 15 minutes behind)
- `16:51:48` ✅ its newest stamp is 0.0 minutes old; the file says delay_minutes 0
## 4. other exchange codes at FMP, asked once each

- `16:51:50`    OTC       14552 quotes, 6.22 MB; US-listed 0; not already in the stand-in 0 []
- `16:51:52`    PNK       0 quotes, 0.00 MB; US-listed 0; not already in the stand-in 0 []
