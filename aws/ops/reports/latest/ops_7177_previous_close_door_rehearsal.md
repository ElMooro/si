# 7177 - the previous close's second origin: rehearsal (read-only), 2026-12-02T20:53+00:00

**Status:** success  
**Duration:** 30.2s  
**Finished:** 2026-12-02T20:53:45+00:00  

## Log
- `20:53:15` ✅ the door takes the engine's price fetch and hands the event to the engine's handler
## 1. the warehouse's close beside Massive's own

- `20:53:17`    AAPL   close 351.19 / 351.19 | volume 39334960.023773 / 38480745.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:19`    MSFT   close 475.46 / 475.46 | volume 34441227.783122 / 34236996.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:21`    NVDA   close 156.67 / 156.67 | volume 233020762.520426 / 233019827.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:22`    AMZN   close 262.48 / 262.48 | volume 56756434.088406 / 56756432.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:24`    GOOGL  close 299.975 / 299.975 | volume 41877630.489149 / 41877629.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:25`    META   close 647.97 / 647.97 | volume 14937727.801629 / 14918225.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:27`    TSLA   close 424.46 / 424.46 | volume 35013645.882025 / 35038924.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:29`    BRK.B  close 573.72 / 573.72 | volume 3573947.805894 / 3573947.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:30`    JPM    close 324.11 / 324.11 | volume 5735173.368223 / 5735172.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:32`    XOM    close 162.11 / 162.11 | volume 13460835.364711 / 13460834.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:33`    KO     close 93.98 / 93.98 | volume 22852830.794529 / 22852830.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:35`    SPY    close 739.05 / 739.05 | volume 42508997.859872 / 42127626.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:36`    QQQ    close 670.01 / 670.01 | volume 50515183.839739 / 50007445.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:38`    IWM    close 275.52 / 275.52 | volume 22337478.238282 / 21473149.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:40`    PLTR   close 180.55 / 180.55 | volume 27195853.493746 / 27195852.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:41`    GLD    close 330.62 / 330.62 | volume 9451169.495388 / 9451168.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:53:41` ✅ the warehouse's previous close is Massive's own bar on 16 of 16 symbols (close 0.1%, range 0.2%, volume 8%, the same stamp)
## 2. forty symbols, one after another

- `20:53:45`    40 of 40 answered by the warehouse in 3.8 s (94 ms a symbol)
- `20:53:45` ✅ forty closes (one whole-market file, read once, and each ticker's split history) fit well inside the engine's 45 seconds
## 3. when the warehouse has nothing

- `20:53:45` ✅ a symbol the warehouse does not keep stays Massive's refusal: no price, no guess
- `20:53:45` Massive was asked 16 previous closes; no function was invoked; nothing was written
- `20:53:45` ✅ clean
