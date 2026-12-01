# 7130 - today's forming bar from FMP's whole-exchange quotes: rehearsal of justhodl-polygon-today 1.1.0 (read-only)

**Status:** failure  
**Duration:** 10.7s  
**Finished:** 2026-12-01T16:47:19+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed_checks | massive | read_only | stand_in |
|---|---|---|---|
| 1 | 11242 | True | 10657 |

## Log
## 1. the engine as it is (Massive's snapshot)

- `16:47:09` it said: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T16:47:08+00:00", "ny_time": "2026-12-01 11:47", "delay_minutes": 15, "host": "https://api.massive.com", "snapshot_status": "OK", "n_tickers": 13285, "n_forming": 11242, "n_stale": 0, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:32:08+00:00", "n": 11242, "seconds": 0.84}
- `16:47:09` ✅ the engine wrote today's forming bars (11242 names, session 2026-12-01, as of 2026-12-01T16:32:08+00:00, 0.9 s)
## 2. the engine with Massive refusing (FMP's whole-exchange quotes)

- `16:47:11` it said: {"engine": "justhodl-polygon-today", "version": "1.1.0", "generated_at": "2026-12-01T16:47:09+00:00", "ny_time": "2026-12-01 11:47", "delay_minutes": 0, "host": "fmp:batch-exchange-quote", "massive": "RuntimeError", "stand_in": true, "exchanges": ["NASDAQ", "NYSE", "AMEX"], "n_tickers": 23612, "n_forming": 10657, "n_stale": 725, "wrote": true, "session": "2026-12-01", "as_of": "2026-12-01T16:47:10+00:00", "n": 10657, "seconds": 2.61}
- `16:47:12` FMP answered ['NASDAQ', 'NYSE', 'AMEX'] with 23612 quotes, about 8.7 MB as text, in 2.6 s; the universe (Nasdaq Trader's directory kept by justhodl-us-eod) has 13266 names
- `16:47:12` ✅ the stand-in wrote 10657 names inside the function's minute (2.6 s) and says what it is: {"for": "Massive's all-tickers snapshot", "why": "RuntimeError", "source": "fmp-batch-exchange-quote", "exchanges": ["NASDAQ", "NYSE", "AMEX"], "no": ["vw"]}
- `16:47:12` ✅ same key, same fields, same session and bar stamp as Massive's file; no address or key in what it says
## 3. side by side

- `16:47:12` names: Massive 11242, the stand-in 10657, in both 9538 (84.8% of Massive's names, 97.79% of the dollars traded so far); only in the stand-in 1119
- `16:47:12` largest names the stand-in lacks, by dollars traded: [('DRAM', '$664m'), ('IEFA', '$512m'), ('IGV', '$351m'), ('SNXX', '$308m'), ('USHY', '$299m'), ('SNDQ', '$279m'), ('BOXX', '$230m'), ('GOVT', '$167m'), ('FBTC', '$159m'), ('ARKK', '$148m'), ('BEX', '$129m'), ('VXX', '$116m'), ('INDA', '$115m'), ('MSTZ', '$110m'), ('MAGS', '$97m'), ('CBOE', '$91m')]
- `16:47:12` last price within 0.1%: 40.0%, within 0.5%: 76.1%, within 2%: 94.3% of 9538 names
- `16:47:12` open within 0.1%: 79.4%; high within 0.5%: 87.5%; low within 0.5%: 89.8%
- `16:47:12` volume, the stand-in against Massive: median 1.058, a tenth of names below 1.000, a tenth above 1.205
- `16:47:12` age of the stamps, minutes (newest, median, nine in ten under): Massive 15.1 / 17.2 / 74.2; the stand-in 0.0 / 0.3 / 34.0
- `16:47:12`    SPY    Massive [735.52, 739.62, 733.44, 738.54, 13980870.0, 736.5199, 1796142728685] | stand-in [735.52, 739.55, 733.44, 738.42, 14716358.0, None, 1796143629000]
- `16:47:12`    QQQ    Massive [661.38, 668.05, 659.5, 667.3, 18517800.0, 663.5212, 1796142728701] | stand-in [661.37, 668.05, 659.5, 667.3, 19875376.0, None, 1796143629000]
- `16:47:12`    NVDA   Massive [157.035, 159.98, 155.83, 157.33, 110003013.0, 157.8741, 1796142728733] | stand-in [157.1, 159.98, 155.83, 157.8458, 116308252.0, None, 1796143629000]
- `16:47:12`    AAPL   Massive [350.985, 351.72, 348.45, 350.76, 10060091.0, 350.7528, 1796142728393] | stand-in [350.935, 351.72, 348.45, 350.82, 10697540.0, None, 1796143627000]
- `16:47:12`    TSLA   Massive [417.745, 425.56, 413.13, 425.285, 15937238.0, 419.5055, 1796142728453] | stand-in [417.691, 425.45, 413.13, 423.0415, 17175600.0, None, 1796143629000]
- `16:47:12`    BRK.B  Massive [574.09, 577.73, 574.09, 576.82, 758449.0, 575.9076, 1796142727423] | stand-in [574.09, 577.73, 574.09, 576.49, 873902.0, None, 1796143627000]
- `16:47:12`    IWM    Massive [274.19, 276.02, 272.35, 275.99, 9412807.0, 273.9959, 1796142727787] | stand-in [274.19, 276.225, 272.35, 275.91, 10146811.0, None, 1796143629000]
- `16:47:12`    TLT    Massive [80.5, 80.58, 79.8746, 79.935, 26108253.0, 80.2247, 1796142727894] | stand-in [80.492, 80.58, 79.8746, 79.905, 27529112.0, None, 1796143629000]
- `16:47:12` ✅ the stand-in carries four names in five and 95% of the dollars traded
- `16:47:12` ✗ its last price is within half a percent of Massive's (15 minutes delayed) on nine names in ten
- `16:47:12` ✅ its newest stamp is 0.0 minutes old; the file says delay_minutes 0
## 4. other exchange codes at FMP, asked once each

- `16:47:12`    CBOE      1986 quotes, 0.91 MB; US-listed 1644; not already in the stand-in 1644 ['AAAA', 'AAAU', 'AAOG', 'AAOX', 'AAOZ', 'AAPE', 'AAPR', 'AAPW', 'AAPX', 'AAPY']
- `16:47:14`    BATS      0 quotes, 0.00 MB; US-listed 0; not already in the stand-in 0 []
- `16:47:16`    ARCA      0 quotes, 0.00 MB; US-listed 0; not already in the stand-in 0 []
- `16:47:17`    NYSEARCA  0 quotes, 0.00 MB; US-listed 0; not already in the stand-in 0 []
