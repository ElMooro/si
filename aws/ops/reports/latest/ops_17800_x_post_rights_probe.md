## A. FRED series that need permission

**Status:** success  
**Duration:** 23.2s  
**Finished:** 2026-12-24T22:05:29+00:00  

## Data

| problems |
|---|
| 0 |

## Log
- `22:05:26` ✅ 14128 ids written
- `22:05:26` SP500: needs permission
- `22:05:26` DJIA: needs permission
- `22:05:26` NASDAQCOM: needs permission
- `22:05:26` BAMLH0A0HYM2: needs permission
- `22:05:26` VIXCLS: not on the list
- `22:05:26` CSUSHPINSA: needs permission
- `22:05:26` UMCSENT: not on the list
- `22:05:26` DGS10: not on the list
- `22:05:26` UNRATE: not on the list
- `22:05:26` CPIAUCSL: not on the list
- `22:05:26` WALCL: not on the list
- `22:05:26` SOFR: not on the list
- `22:05:26` DCOILWTICO: not on the list
- `22:05:26` BAA10Y: not on the list
- `22:05:26` DTWEXBGS: not on the list
- `22:05:26` T10Y3M: not on the list
- `22:05:26` ICSA: not on the list
- `22:05:26` USREC: not on the list
- `22:05:26` GOLDAMGBD228NLBM: not on the list
- `22:05:26` MORTGAGE30US: not on the list
- `22:05:26` WM2NS: not on the list
## B. what a series says about its source

- `22:05:27` fred:UNRATE: {"id": "fred:UNRATE", "provider": "fred", "provider_name": "FRED", "name": "Unemployment Rate", "unit": "%", "freq": "M", "source": "warehouse:fred-scoped/Population,_Employment,_&_Labor_Markets + warehouse:fred-cache (fresh within 36h)", "n": 946, "first": "1948-01-01", "last": "2026-11-01", "obs": "list of 946", "as_of": "2026-12-24T21:55:35+00:00", "version": "1.10.4", "cached": true, "cache_age_s": 591, "ms": 91}
- `22:05:27` fred:DGS10: {"id": "fred:DGS10", "provider": "fred", "provider_name": "FRED", "name": "Market Yield on U.S. Treasury Securities at 10-Year Constant Maturity, Quoted on an Investment Basis", "unit": "%", "freq": "D", "source": "warehouse:fred-scoped/Interest_Rates + warehouse:fred-cache (fresh within 36h)", "n": 16228, "first": "1962-01-02", "last": "2026-12-22", "obs": "list of 16228", "as_of": "2026-12-24T20:18:09+00:00", "version": "1.10.4", "cached": true, "cache_age_s": 6437, "ms": 56}
- `22:05:28` lib:coinmetrics/btc.PriceUSD: {"id": "lib:coinmetrics/btc.PriceUSD", "provider": "lib", "provider_name": "Data library", "name": "Bitcoin - Price, USD", "unit": "USD", "freq": "D", "source": "warehouse:coinmetrics (stored files)", "n": 6002, "first": "2010-07-18", "last": "2026-12-22", "obs": "list of 6002", "as_of": "2026-12-24T22:05:28+00:00", "version": "1.10.4", "library_provider": "coinmetrics", "library_provider_name": "Coin Metrics", "cached": false, "ms": 381}
- `22:05:28` lib:coinmetrics/btc.priceusd: <HTTPError 500: 'Internal Server Error'>
- `22:05:28` lib:nyfed/sofr: <HTTPError 500: 'Internal Server Error'>
- `22:05:29` lib:worldcurves/US10Y: <HTTPError 500: 'Internal Server Error'>
