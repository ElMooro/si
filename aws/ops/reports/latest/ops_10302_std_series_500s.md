# ops 10302 - /series 500s after symdir 1.10.2, 2026-12-18T01:05+00:00

**Status:** success  
**Duration:** 57.1s  
**Finished:** 2026-12-18T01:06:33+00:00  

## Data

| error_lines |
|---|
| 0 |

## Log
- `01:05:36` symdir description: Symbol directory v1.10.2 (standard trader names US10Y/DXY/SPX/ES1!; FMP lane; fr | modified 2026-12-18T00:53:43.000+0000
## 1. /series

- `01:05:59` US10Y        200 body=b'{"id":"US10Y","provider":"ustpar","provider_name":"US Treasury","name":"US 10-year Treasury yield","unit":"Percent","freq":"D","source":"warehouse:treasury-par (home.treasury.gov daily_treasury_yield_curve) (US10Y \\u2192 ustpar:10Y)","n":9246,"first":"1990-01-02","last":"2026-12-17","obs":[["1990-01'
- `01:06:02` DXY          200 body=b'{"id":"DXY","provider":"tv","provider_name":"TradingView","name":"US Dollar Index (DXY)","unit":null,"freq":"D","source":"warehouse:data/series-cache/7f/7f5329849a69051b9ecce0473c0b4ec9164e9b81.json (DXY \\u2192 TVC:DXY)","n":12113,"first":"1980-01-02","last":"2026-12-17","obs":[["1980-01-02",85.32],'
- `01:06:04` HYYTW        200 body=b'{"id":"HYYTW","provider":"fred","provider_name":"FRED","name":"ICE BofA US High Yield semi-annual yield to worst","unit":"%","freq":"D","source":"warehouse:fred-scoped/Interest_Rates (HYYTW \\u2192 fred:BAMLH0A0HYM2SYTW)","n":7820,"first":"1996-12-31","last":"2026-12-15","obs":[["1996-12-31",9.39],["'
- `01:06:08` ES1!         200 body=b'{"id":"ES1!","provider":"tv","provider_name":"TradingView","name":"E-mini S&P 500 futures","unit":null,"freq":"D","source":"warehouse:data/warm/tv-bars/universe/CME_MINI__ES1!.json.gz (ES1! \\u2192 CME_MINI:ES1!)","n":6642,"first":"2000-09-18","last":"2026-10-02","obs":[["2000-09-18",1467.5],["2000-0'
- `01:06:11` DE05Y        500 n=0 last=None src=None std=None err=DE05Y is the standard name for Germany 5-year government bond yield; none of its sources answered (TVC:DE05Y: HTTP Error 400: Bad Request)
- `01:06:14` TOTAL        200 body=b'{"id":"TOTAL","provider":"tv","provider_name":"TradingView","name":"Total crypto market value","unit":null,"freq":"D","source":"CoinMarketCap whole-market figures kept in JustHodl\'s provider bank (TOTAL \\u2192 CRYPTOCAP:TOTAL)","n":4979,"first":"2013-04-29","last":"2026-12-17","obs":[["2013-04-29",1'
- `01:06:17` SPX          200 body=b'{"id":"SPX","provider":"tv","provider_name":"TradingView","name":"S&P 500","unit":null,"freq":"D","source":"warehouse:data/series-cache/70/709ec62f73ac61e53c897cc0db097fb5d8ef583f.json (SPX \\u2192 TVC:SPX)","n":11837,"first":"1980-01-02","last":"2026-12-17","obs":[["1980-01-02",105.76],["1980-01-03"'
- `01:06:20` AAPL         200 body=b'{"id":"AAPL","provider":"equity","provider_name":"equity","name":"Apple Inc","unit":null,"freq":"D","source":"warehouse:data/warm/tv-bars/universe/US__AAPL.json.gz","n":11654,"first":"1980-12-12","last":"2026-12-17","obs":[["1980-12-12",0.1283479928970337],["1980-12-15",0.12165199965238571],["1980-1'
- `01:06:23` ustpar:10Y   200 body=b'{"id":"ustpar:10Y","provider":"ustpar","provider_name":"US Treasury","name":"US Treasury par yield curve 10Y (daily, Treasury)","unit":"Percent","freq":"D","source":"warehouse:treasury-par (home.treasury.gov daily_treasury_yield_curve)","n":9246,"first":"1990-01-02","last":"2026-12-17","obs":[["1990'
- `01:06:25` TVC:DXY      200 body=b'{"id":"TVC:DXY","provider":"tv","provider_name":"TradingView","name":"US Dollar Index (DXY)","unit":null,"freq":"D","source":"warehouse:data/series-cache/7f/7f5329849a69051b9ecce0473c0b4ec9164e9b81.json","n":12113,"first":"1980-01-02","last":"2026-12-17","obs":[["1980-01-02",85.32],["1980-01-03",85.'
## 2. /search?q=us10y

- `01:06:31` 200 b'{"q":"us10y","rows":[{"id":"US10Y","symbol":"US10Y","name":"US 10-year Treasury yield","provider":"std","provider_name":"Standard name","kind":"series","chartable":true,"asset_class":"series","std":true,"std_kind":"yield","std_exact":true,"via":["ustpar:10Y","fred:DGS10","TVC:US10Y"],"pinned":true},{"id":"2S10S","symbol":"2S10S","name":"US 10Y minus 2Y Treasury spread","provider":"std","provider_name":"Standard name","kind":"series","chartable":true,"asset_class":"series","std":true,"std_kind":"rate","std_exact":false,"via":["fred:T10Y2Y"],"pinned":false},{"id":"3M10Y","symbol":"3M10Y","name":'
## 3. symdir errors, last 40 minutes

- `01:06:33` ✅ probe done
