# 7177 - the previous close's second origin: rehearsal (read-only), 2026-12-02T20:43+00:00

**Status:** failure  
**Duration:** 35.0s  
**Finished:** 2026-12-02T20:44:05+00:00  

## Log
- `20:43:30` ✅ the door takes the engine's price fetch and hands the event to the engine's handler
## 1. the warehouse's close beside Massive's own

- `20:43:32`    AAPL   close 351.19 / 351.19 | volume 36859562 / 38480745.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/AAPL.json.gz   <-- DIFFERENT
- `20:43:34`    MSFT   close 487.2 / 475.46 | volume 39770499 / 34236996.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/MSFT.json.gz   <-- DIFFERENT
- `20:43:36`    NVDA   close 156.67 / 156.67 | volume 227976172 / 233019827.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/NVDA.json.gz   <-- DIFFERENT
- `20:43:38`    AMZN   close 262.48 / 262.48 | volume 55978704 / 56756432.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/AMZN.json.gz   <-- DIFFERENT
- `20:43:40`    GOOGL  close 295.16 / 299.975 | volume 68784075 / 41877629.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/GOOGL.json.gz   <-- DIFFERENT
- `20:43:41`    META   close 633.47 / 647.97 | volume 19145702 / 14918225.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/META.json.gz   <-- DIFFERENT
- `20:43:43`    TSLA   close 424.46 / 424.46 | volume 34460114 / 35038924.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/TSLA.json.gz   <-- DIFFERENT
- `20:43:45`    BRK.B  close 574.46 / 573.72 | volume 3151725 / 3573947.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/BRK-B.json.gz   <-- DIFFERENT
- `20:43:46`    JPM    close 322.31 / 324.11 | volume 8819540 / 5735172.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/JPM.json.gz   <-- DIFFERENT
- `20:43:48`    XOM    close 162.11 / 162.11 | volume 13125845 / 13460834.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/XOM.json.gz   <-- DIFFERENT
- `20:43:50`    KO     close 95.94 / 93.98 | volume 25373226 / 22852830.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/KO.json.gz   <-- DIFFERENT
- `20:43:51`    SPY    close 738.95 / 739.05 | volume 39699874 / 42127626.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/SPY.json.gz   <-- DIFFERENT
- `20:43:53`    QQQ    close 670.12 / 670.01 | volume 47781145 / 50007445.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/QQQ.json.gz   <-- DIFFERENT
- `20:43:55`    IWM    close 273.4 / 275.52 | volume 20954148 / 21473149.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/IWM.json.gz   <-- DIFFERENT
- `20:43:57`    PLTR   close 180.55 / 180.55 | volume 26733307 / 27195852.0 | stamp 1796101200000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/PLTR.json.gz   <-- DIFFERENT
- `20:43:58`    GLD    close 332.15 / 330.62 | volume 8979054 / 9451168.0 | stamp 1796014800000 / 1796115600000 | origin s3://justhodl-dashboard-live/data/warm/fmp/historical-price-eod-full/GLD.json.gz   <-- DIFFERENT
- `20:43:58` ✗ the warehouse's previous close is Massive's own bar on 0 of 16 symbols (close 0.1%, range 0.2%, volume 3%, the same stamp)
## 2. forty symbols, one after another

- `20:44:05`    40 of 40 answered by the warehouse in 6.5 s (163 ms a symbol)
- `20:44:05` ✅ forty closes fit well inside the engine's 45 seconds
## 3. when the warehouse has nothing

- `20:44:05` ✅ a symbol the warehouse does not keep stays Massive's refusal: no price, no guess
- `20:44:05` Massive was asked 16 previous closes; no function was invoked; nothing was written
- `20:44:05` ✗ 1 checks failed
