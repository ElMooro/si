# 7177 - the previous close's second origin: rehearsal (read-only), 2026-12-02T20:51+00:00

**Status:** failure  
**Duration:** 31.7s  
**Finished:** 2026-12-02T20:51:38+00:00  

## Log
- `20:51:06` ✅ the door takes the engine's price fetch and hands the event to the engine's handler
## 1. the warehouse's close beside Massive's own

- `20:51:09`    AAPL   close 351.19 / 351.19 | volume 39334960.023773 / 38480745.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:10`    MSFT   close 475.46 / 475.46 | volume 34441227.783122 / 34236996.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:12`    NVDA   close 156.67 / 156.67 | volume 233020762.520426 / 233019827.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:14`    AMZN   close 262.48 / 262.48 | volume 56756434.088406 / 56756432.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:15`    GOOGL  close 299.975 / 299.975 | volume 41877630.489149 / 41877629.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:17`    META   close 647.97 / 647.97 | volume 14937727.801629 / 14918225.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:19`    TSLA   close 424.46 / 424.46 | volume 35013645.882025 / 35038924.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:20`    BRK.B  close 573.72 / 573.72 | volume 3573947.805894 / 3573947.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:22`    JPM    close 324.11 / 324.11 | volume 5735173.368223 / 5735172.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:23`    XOM    close 162.11 / 162.11 | volume 13460835.364711 / 13460834.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:25`    KO     close 93.98 / 93.98 | volume 22852830.794529 / 22852830.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:27`    SPY    close 739.05 / 739.05 | volume 42508997.859872 / 42127626.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:28`    QQQ    close 670.01 / 670.01 | volume 50515183.839739 / 50007445.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:30`    IWM    close 275.52 / 275.52 | volume 22337478.238282 / 21473149.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz   <-- DIFFERENT
- `20:51:32`    PLTR   close 180.55 / 180.55 | volume 27195853.493746 / 27195852.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:33`    GLD    close 330.62 / 330.62 | volume 9451169.495388 / 9451168.0 | stamp same | origin s3://justhodl-dashboard-live/data/warm/polygon-full/grouped/2026/2026-12-01.json.gz
- `20:51:33` ✗ the warehouse's previous close is Massive's own bar on 15 of 16 symbols (close 0.1%, range 0.2%, volume 3%, the same stamp)
## 2. forty symbols, one after another

- `20:51:38`    40 of 40 answered by the warehouse in 4.6 s (114 ms a symbol)
- `20:51:38` ✅ forty closes (one whole-market file, read once, and each ticker's split history) fit well inside the engine's 45 seconds
## 3. when the warehouse has nothing

- `20:51:38` ✅ a symbol the warehouse does not keep stays Massive's refusal: no price, no guess
- `20:51:38` Massive was asked 16 previous closes; no function was invoked; nothing was written
- `20:51:38` ✗ 1 checks failed
