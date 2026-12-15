# Data proxy 502 probe

**Status:** success  
**Duration:** 1.2s  
**Finished:** 2026-12-15T23:50:02+00:00  

## Data

| statuses |
|---|
| {'/ohlc?ticker=SPY&span=day&mult=1&days=12000': 502, '/ohlc?ticker=SPY&span=day&mult=1&days=180': 502, '/yf-ohlc?symbol=SPY&range=max&interval=1d': 502, '/yf-ohlc?symbol=SPY&range=1y&interval=1d': 502, '/quotes?tickers=SPY': 200, '/health': 200, 'https://query1.finance.yahoo.com/v8/finance/chart/SPY?range=5d&interval=1d': 200} |

## Log
- `23:50:01` https://justhodl-data-proxy.raafouis.workers.dev/ohlc?ticker=SPY&span=day&mult=1&days=12000 -> {"status": 502, "ms": 184, "len": 35, "hdr": {"Content-Type": "application/json", "Server": "cloudflare", "CF-RAY": "a6a959258b8e8200-IAD"}, "body": "{\"error\":\"warehouse lookup failed\"}"}
- `23:50:02` https://justhodl-data-proxy.raafouis.workers.dev/ohlc?ticker=SPY&span=day&mult=1&days=180 -> {"status": 502, "ms": 341, "len": 35, "hdr": {"Content-Type": "application/json", "Server": "cloudflare", "CF-RAY": "a6a95926aa836837-EWR"}, "body": "{\"error\":\"warehouse lookup failed\"}"}
- `23:50:02` https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=SPY&range=max&interval=1d -> {"status": 502, "ms": 118, "len": 35, "hdr": {"Content-Type": "application/json", "Server": "cloudflare", "CF-RAY": "a6a959288875073c-IAD"}, "body": "{\"error\":\"warehouse lookup failed\"}"}
- `23:50:02` https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=SPY&range=1y&interval=1d -> {"status": 502, "ms": 131, "len": 35, "hdr": {"Content-Type": "application/json", "Server": "cloudflare", "CF-RAY": "a6a959293bfa0ff9-IAD"}, "body": "{\"error\":\"warehouse lookup failed\"}"}
- `23:50:02` https://justhodl-data-proxy.raafouis.workers.dev/quotes?tickers=SPY -> {"status": 200, "ms": 206, "len": 266, "hdr": {"Content-Type": "application/json", "X-Cache": "MISS", "Server": "cloudflare", "CF-RAY": "a6a9592a2b87d6ab-IAD"}, "body": "{\"tickers\":{\"SPY\":{\"price\":688.57,\"change\":-8.8599999999999,\"changePct\":-1.2703783892290124,\"volume\":74816897,\"high\":701.88,\"low\":688.53,\"open\":701.15002,\"prevClose\":697.43,\"dayClose\":688.57,\"lastTradeTs\":1797368400000,\"updatedTs\":1797368400000}},\"ts\":1797378602736}"}
- `23:50:02` https://justhodl-data-proxy.raafouis.workers.dev/health -> {"status": 200, "ms": 98, "len": 312, "hdr": {"Content-Type": "application/json", "Server": "cloudflare", "CF-RAY": "a6a9592bbb7639d1-EWR"}, "body": "{\n  \"name\": \"justhodl-data-proxy\",\n  \"version\": \"2.1.0\",\n  \"status\": \"ok\",\n  \"upstream\": \"https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com\",\n  \"cache_rules\": 5,\n  \"default_ttl_s\": 300,\n  \"gzip\": \"automatic via Cloudflare edge\",\n  \"fallback\": \"tries /data/<file> if /<file> 404s and path has no slash\"\n}"}
- `23:50:02` https://query1.finance.yahoo.com/v8/finance/chart/SPY?range=5d&interval=1d -> {"status": 200, "ms": 96, "len": 1744, "hdr": {"content-type": "application/json;charset=utf-8", "server": "ATS"}, "body": "{\"chart\":{\"result\":[{\"meta\":{\"currency\":\"USD\",\"symbol\":\"SPY\",\"exchangeName\":\"PCX\",\"isCMEFuture\":false,\"fullExchangeName\":\"NYSEArca\",\"instrumentType\":\"ETF\",\"firstTradeDate\":728317800,\"regularMarketTime\":1797368400,\"hasPrePostMarketData\":true,\"gmtoffset\":-18000,\"timezone\":\"EST\",\"exchangeTimezoneName\":\"America/New_York\",\"regularMarketPrice\":688.57,\"regularMarketChangePercent\":-1.27,\"fulldayPrice\":687.489,\"fulldayChange\":-9.941,\"fulldayChangePercent\":-1.425,\"fiftyTwoWeekHigh\":781.62,\"fiftyTwoWeekLow\":629.28,\"regularMarketDayHigh\":701.88,\"regularMarketDayLow\":688.45,\"regularMarketVolume\":74816897,\""}
- `23:50:02` ✅ probe recorded
