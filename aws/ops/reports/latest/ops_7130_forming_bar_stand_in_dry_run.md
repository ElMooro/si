# 7130 - today's forming bar from FMP's whole-exchange quotes: rehearsal of justhodl-polygon-today 1.1.0 (read-only)

**Status:** success  
**Duration:** 6.3s  
**Finished:** 2026-12-01T16:57:26+00:00  

## Data

| failed_checks | massive | read_only | stand_in |
|---|---|---|---|
| 0 | 11308 | True | 12306 |

## Log
## 1. the engine as it is (Massive's snapshot)

- `16:57:21` it said: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T16:57:19+00:00", "ny_time": "2026-12-01 11:57", "delay_minutes": 15, "host": "https://api.massive.com", "snapshot_status": "OK", "n_tickers": 13286, "n_forming": 11308, "n_stale": 0, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:42:20+00:00", "n": 11308, "seconds": 1.27}
- `16:57:21` ✅ the engine wrote today's forming bars (11308 names, session 2026-12-01, as of 2026-12-01T16:42:20+00:00, 1.3 s)
## 2. the engine with Massive refusing (FMP's whole-exchange quotes)

- `16:57:25` it said: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T16:57:21+00:00", "ny_time": "2026-12-01 11:57", "delay_minutes": 0, "host": "fmp:batch-exchange-quote", "massive": "RuntimeError", "stand_in": true, "exchanges": ["NASDAQ", "NYSE", "AMEX", "CBOE"], "n_tickers": 25598, "n_forming": 12306, "n_stale": 720, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:57:23+00:00", "n": 12306, "seconds": 4.56}
- `16:57:26` FMP answered ['NASDAQ', 'NYSE', 'AMEX', 'CBOE'] with 25598 quotes, about 9.5 MB as text, in 4.6 s; the universe (Nasdaq Trader's directory kept by justhodl-us-eod) has 13266 names
- `16:57:26` ✅ the stand-in wrote 12306 names inside the function's minute (4.6 s) and says what it is: {"for": "Massive's all-tickers snapshot", "why": "RuntimeError", "source": "fmp-batch-exchange-quote", "exchanges": ["NASDAQ", "NYSE", "AMEX", "CBOE"], "no": ["vw"]}
- `16:57:26` ✅ same key, same fields, same session and bar stamp as Massive's file; no address or key in what it says
## 3. side by side

- `16:57:26` names: Massive 11308, the stand-in 12306, in both 10827 (95.7% of Massive's names, 99.85% of the dollars traded so far); only in the stand-in 1479
- `16:57:26` largest names the stand-in lacks, by dollars traded: [('ET', '$54m'), ('ANUU', '$31m'), ('DDS', '$27m'), ('JPMPD', '$20m'), ('BACPP', '$18m'), ('JPMPL', '$15m'), ('MSPK', '$15m'), ('BACPN', '$15m'), ('ANSS', '$15m'), ('ANTT', '$14m'), ('BACPM', '$13m'), ('CECO', '$12m'), ('WFCPZ', '$12m'), ('ANTZ', '$11m'), ('BACPQ', '$11m'), ('CFR', '$9m')]
- `16:57:26` last price within 0.1%: 36.0%, within 0.5%: 74.0%, within 2%: 93.5% of 10827 names
- `16:57:26` open within 0.1%: 77.7%; high within 0.5%: 85.6%; low within 0.5%: 89.5%
- `16:57:26` volume, the stand-in against Massive: median 1.049, a tenth of names below 1.000, a tenth above 1.180
- `16:57:26` age of the stamps, minutes (newest, median, nine in ten under): Massive 15.1 / 17.4 / 78.4; the stand-in 0.1 / 0.5 / 39.7
- `16:57:26`    SPY    Massive [735.52, 739.62, 733.44, 737.95, 14469378.0, 736.5681, 1796143340212] | stand-in [735.52, 739.61, 733.44, 738.71, 15245454.0, None, 1796144242000]
- `16:57:26`    QQQ    Massive [661.38, 668.05, 659.5, 666.7005, 19443987.0, 663.6694, 1796143340286] | stand-in [661.37, 668.43, 659.5, 667.7, 21138483.0, None, 1796144240000]
- `16:57:26`    NVDA   Massive [157.035, 159.98, 155.83, 157.645, 114186830.0, 157.8511, 1796143340250] | stand-in [157.1, 159.98, 155.83, 157.6241, 119426498.0, None, 1796144240000]
- `16:57:26`    AAPL   Massive [350.985, 351.72, 348.45, 350.58, 10526789.0, 350.7457, 1796143340098] | stand-in [350.935, 351.72, 348.45, 350.65, 11214820.0, None, 1796144240000]
- `16:57:26`    TSLA   Massive [417.745, 425.56, 413.13, 423.06, 16923344.0, 419.7342, 1796143340069] | stand-in [417.691, 425.6415, 413.13, 424.93, 17984192.0, None, 1796144240000]
- `16:57:26`    BRK.B  Massive [574.09, 577.73, 574.09, 576.615, 829050.0, 575.9588, 1796143328595] | stand-in [574.09, 577.73, 574.09, 575.55, 909915.0, None, 1796144236000]
- `16:57:26`    IWM    Massive [274.19, 276.232, 272.35, 275.94, 9638805.0, 274.0413, 1796143340206] | stand-in [274.19, 276.62, 272.35, 276.51, 10450910.0, None, 1796144240000]
- `16:57:26`    TLT    Massive [80.5, 80.58, 79.8746, 79.915, 27166900.0, 80.2133, 1796143339068] | stand-in [80.492, 80.58, 79.87, 79.8886, 28172272.0, None, 1796144240000]
- `16:57:26` open within 0.5%: 89.6%; last price within 0.5% among the 500 most traded: 84.6%
- `16:57:26` ✅ with the Cboe file the stand-in carries nine names in ten and 99% of the dollars traded
- `16:57:26` ✅ the same session: the open is within half a percent on 17 names in 20 and the last price within 2% on nine in ten (the stand-in is real time, Massive's tape 15 minutes behind)
- `16:57:26` ✅ its newest stamp is 0.1 minutes old; the file says delay_minutes 0
## 4. other exchange codes at FMP, asked once each

- `16:57:26` ✅ the forming bar can be written from FMP's quotes; nothing was written or started
