# 7140 - FMP for the chart's proxy routes, beside Massive (read-only), 2026-12-02T01:58+00:00

**Status:** success  
**Duration:** 19.0s  
**Finished:** 2026-12-02T01:59:08+00:00  

## Log
## 1. quotes: many symbols in one request

- `01:58:49` batch-quote: 4 rows, 1802 bytes; fields ['change', 'changePercentage', 'dayHigh', 'dayLow', 'exchange', 'marketCap', 'name', 'open', 'previousClose', 'price', 'priceAvg200', 'priceAvg50', 'symbol', 'timestamp', 'volume', 'yearHigh', 'yearLow']
- `01:58:49`    AAPL: price 351.19, open 350.935, dayHigh 351.72, dayLow 348.45, previousClose 354, volume 38431177, change -2.81, pct -0.79379, stamp 1796158801 (2026-12-01T21:00:01+00:00)
- `01:58:49`    symbols answered: ['AAPL', 'MSFT', 'BRK-B', 'SPY']
- `01:58:50` quote: 1 rows, 441 bytes; fields ['change', 'changePercentage', 'dayHigh', 'dayLow', 'exchange', 'marketCap', 'name', 'open', 'previousClose', 'price', 'priceAvg200', 'priceAvg50', 'symbol', 'timestamp', 'volume', 'yearHigh', 'yearLow']
- `01:58:50`    AAPL: price 351.19, open 350.935, dayHigh 351.72, dayLow 348.45, previousClose 354, volume 38431177, change -2.81, pct -0.79379, stamp 1796158801 (2026-12-01T21:00:01+00:00)
- `01:58:50`    symbols answered: ['AAPL']
- `01:58:50` batch-quote-short: 2 rows, 195 bytes; fields ['change', 'price', 'symbol', 'volume']
- `01:58:50`    AAPL: price 351.19, open None, dayHigh None, dayLow None, previousClose None, volume 38431177, change -2.81, pct None, stamp None (None)
- `01:58:50`    symbols answered: ['AAPL', 'MSFT']
- `01:58:50` quote: 0 rows, 2 bytes; fields None
- `01:58:52`    Massive SPY: lastTrade None, min.c 738.8984, day {"dv": "42508997.859872", "o": 735.52, "h": 740.24, "l": 733.44, "c": 739.05, "v": 42508997.0, "vw": 737.8146}, prevDay.c 732.92, updated 1796173200000000000
- `01:58:52`    Massive AAPL: lastTrade None, min.c 351.64, day {"dv": "39334960.023773", "o": 350.985, "h": 351.72, "l": 348.45, "c": 351.19, "v": 39334960.0, "vw": 350.9104}, prevDay.c 354, updated 1796173200000000000
- `01:58:52`    Massive MSFT: lastTrade None, min.c 476.16, day {"dv": "34441227.783122", "o": 484.3, "h": 484.8, "l": 471.96, "c": 475.46, "v": 34441227.0, "vw": 477.0974}, prevDay.c 487.2, updated 1796173200000000000
- `01:58:52`    Massive BRK.B: lastTrade None, min.c 567.57, day {"dv": "3573947.805894", "o": 574.09, "h": 577.73, "l": 573.72, "c": 573.72, "v": 3573947.0, "vw": 574.5764}, prevDay.c 574.12, updated 1796173140000000000
## 2. bars finer than a day

- `01:58:52` 1min: 779 rows, 113 KB, fields ['close', 'date', 'high', 'low', 'open', 'volume']; 2026-11-30 09:30:00 .. 2026-12-01 15:59:00; sessions ['2026-11-30', '2026-12-01']; the newest session runs 09:31:00 .. 15:59:00 (389 bars)
- `01:58:53` 5min: 198 rows, 28 KB, fields ['close', 'date', 'high', 'low', 'open', 'volume']; 2026-11-27 09:30:00 .. 2026-12-01 15:55:00; sessions ['2026-11-27', '2026-11-30', '2026-12-01']; the newest session runs 09:30:00 .. 15:55:00 (78 bars)
- `01:58:53` 15min: 66 rows, 9 KB, fields ['close', 'date', 'high', 'low', 'open', 'volume']; 2026-11-27 09:30:00 .. 2026-12-01 15:45:00; sessions ['2026-11-27', '2026-11-30', '2026-12-01']; the newest session runs 09:30:00 .. 15:45:00 (26 bars)
- `01:58:53` 30min: 33 rows, 4 KB, fields ['close', 'date', 'high', 'low', 'open', 'volume']; 2026-11-27 09:30:00 .. 2026-12-01 15:30:00; sessions ['2026-11-27', '2026-11-30', '2026-12-01']; the newest session runs 09:30:00 .. 15:30:00 (13 bars)
- `01:58:54` 1hour: 18 rows, 2 KB, fields ['close', 'date', 'high', 'low', 'open', 'volume']; 2026-11-27 09:30:00 .. 2026-12-01 15:30:00; sessions ['2026-11-27', '2026-11-30', '2026-12-01']; the newest session runs 09:30:00 .. 15:30:00 (7 bars)
- `01:58:54` 4hour: 5 rows, 0 KB, fields ['close', 'date', 'high', 'low', 'open', 'volume']; 2026-11-27 09:30:00 .. 2026-12-01 13:30:00; sessions ['2026-11-27', '2026-11-30', '2026-12-01']; the newest session runs 09:30:00 .. 13:30:00 (2 bars)
- `01:58:54` 5min asked over 40 days: 432 rows from 2026-11-23 09:30:00 to 2026-12-01 15:55:00 (62 KB)
- `01:58:56` Massive 5 minute over the same days: 540 bars, 2026-11-27T09:00+00:00 .. 2026-12-02T00:55+00:00; hours of day (UTC) 00:00 .. 23:55
- `01:58:57` FMP's 5-minute bars are New York's clock (UTC-4): 198 of FMP's 198 bars sit on one of Massive's stamps; close within 0.1% on 46
## 3. what the chart's panels read (/poly/ref)

- `01:58:57` profile: 1 rows, fields ['address', 'averageVolume', 'beta', 'ceo', 'change', 'changePercentage', 'cik', 'city', 'companyName', 'country', 'currency', 'cusip', 'defaultImage', 'description', 'exchange', 'exchangeFullName', 'fullTimeEmployees', 'image', 'industry', 'ipoDate', 'isActivelyTrading', 'isAdr', 'isEtf', 'isFund', 'isin', 'lastDividend', 'marketCap', 'phone', 'price', 'range', 'sector', 'state', 'symbol', 'volume', 'website', 'zip']
- `01:58:57` dividends: 5 rows, fields ['adjDividend', 'date', 'declarationDate', 'dividend', 'frequency', 'paymentDate', 'recordDate', 'symbol', 'yield']
- `01:58:57` splits: 5 rows, fields ['date', 'denominator', 'numerator', 'splitType', 'symbol']
- `01:58:58` news: 5 rows, fields ['image', 'publishedDate', 'publisher', 'site', 'symbol', 'text', 'title', 'url']
- `01:58:58` peers: 10 rows, fields ['companyName', 'mktCap', 'price', 'symbol']
- `01:58:58` rsi: 1253 rows, fields ['close', 'date', 'high', 'low', 'open', 'rsi', 'volume']
- `01:58:59` float: 1 rows, fields ['date', 'floatShares', 'freeFloat', 'outstandingShares', 'source', 'symbol']
- `01:59:00` Massive ticker: 1 row(s), fields ['active', 'address', 'branding', 'cik', 'composite_figi', 'currency_name', 'description', 'homepage_url', 'list_date', 'locale', 'market', 'market_cap', 'name', 'phone_number', 'primary_exchange', 'round_lot', 'share_class_figi', 'share_class_shares_outstanding', 'sic_code', 'sic_description', 'ticker', 'ticker_root', 'total_employees', 'type', 'weighted_shares_outstanding']
- `01:59:02` Massive dividends: 2 row(s), fields ['cash_amount', 'currency', 'declaration_date', 'dividend_type', 'ex_dividend_date', 'frequency', 'id', 'pay_date', 'record_date', 'ticker']
- `01:59:03` Massive splits: 2 row(s), fields ['execution_date', 'id', 'split_from', 'split_to', 'ticker']
- `01:59:05` Massive news: 2 row(s), fields ['article_url', 'author', 'description', 'id', 'image_url', 'insights', 'keywords', 'published_utc', 'publisher', 'tickers', 'title']
- `01:59:07` Massive related: 10 row(s), fields ['ticker']
- `01:59:08` Massive rsi: results holds ['underlying', 'values']; a value {"timestamp": 1796101200000, "value": 52.41467155462692}
- `01:59:08` ✅ read
