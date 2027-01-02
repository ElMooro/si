# ops 7391 - options source probe (read-only)

**Status:** success  
**Duration:** 13.1s  
**Finished:** 2026-12-11T03:40:25+00:00  

## Log
## 1. Alpha Vantage with the key already held

- `03:40:12` key held: True
- `03:40:12` HISTORICAL_OPTIONS -> HTTP 200, 215 bytes
- `03:40:12`   answer: {"Information": "Thank you for using Alpha Vantage! This is a premium endpoint. You may subscribe to any of the premium plans at https://www.alphavantage.co/premium/ to instantly unlock all premium endpoints"}
- `03:40:12` REALTIME_OPTIONS -> HTTP 200, 369 bytes
- `03:40:12`   answer: {"Information": "Thank you for using Alpha Vantage! Please consider spreading out your free API requests more sparingly (1 request per second). You may subscribe to any of the premium plans at https://www.alphavantage.co/premium/ to lift the free key rate limit (25 requests per day), raise the per-second burst limit"}
## 2. Cboe delayed chain as an honest client

- `03:40:12` Cboe SPY -> HTTP 403, 2000 bytes; b'<!DOCTYPE html>\n<!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]-->\n<!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US"> <![endi'
## 3. Massive straight (not through the stand-in)

- `03:40:12` key held: True
- `03:40:12` /v3/snapshot/options/SPY?limit=2 -> HTTP 403; {"status":"NOT_AUTHORIZED","request_id":"4dbc54359dccbb54dc81ca9a4b1499f2","message":"You are not entitled to this data. Please upgrade your plan at https://massive.com/pricing"}
- `03:40:12` /v3/reference/options/contracts?underlying_ticker=SPY&limit=2 -> HTTP 200; {"results":[{"cfi":"OCESCS","contract_type":"call","exercise_style":"european","expiration_date":"2026-12-11","primary_exchange":"XASE","shares_per_contract":100,"strike_price":520,"ticker":"O:B1SPY261211C00520000","underlying_ticker":"SPY","additional_underlyings":[{"type":"currency","underlying":"
- `03:40:12` /v2/aggs/ticker/SPY/prev -> HTTP 200; {"ticker":"SPY","queryCount":1,"resultsCount":1,"adjusted":true,"results":[{"T":"SPY","v":6.9840999e+07,"vw":711.3202,"o":717.96,"c":703.5,"h":725.58,"l":702.75,"t":1796868000000,"n":954246}],"status":"OK","request_id":"de73438447f71d23c5038575a1eb3726","count":1}
## 4. The stand-in switch and the options bank

- `03:40:13` data/warm/polygon-full/_switch.json (2026-12-07T22:40:29+00:00): {
 "massive": "off",
 "except": [
  "justhodl-daily-report-v3",
  "justhodl-symdir"
 ],
 "modes": {
  "justhodl-risk-regime": "first"
 },
 "set_at": "2026-12-07T22:40:24+00:00",
 "set_by": "ops_7278_massive_off_whole_fleet",
 "meaning": "every engine answers its Massive requests from the warehouse ALONE (what it does not hold is refused in the engine and logged once); the engines named in modes stay on warehouse first (Massive still asked for what the warehouse does not hold); the engines named 
- `03:40:13` options-bank/cboe/manifest.json.gz: NoSuchKey
## 5. Option engines over seven days (CloudWatch)

- `03:40:13` justhodl-equity-research                   invocations= 487 errors=   0 modified=2026-12-07T21:27:16.000+0000
- `03:40:14` justhodl-implied-prob                      invocations= 485 errors=   0 modified=2026-12-06T23:28:16.000+0000
- `03:40:15` justhodl-opex-calendar                     invocations= 487 errors=   0 modified=2026-12-07T21:58:40.000+0000
- `03:40:15` justhodl-options-analytics                 invocations= 485 errors=   0 modified=2026-12-06T23:41:09.000+0000
- `03:40:16` justhodl-options-gamma                     invocations= 485 errors=   0 modified=2026-12-06T23:42:11.000+0000
- `03:40:17` justhodl-polygon-options-flow              invocations=   5 errors=   0 modified=2026-12-06T23:46:05.000+0000
- `03:40:17` justhodl-risk-regime                       invocations= 487 errors=   0 modified=2026-12-06T23:52:52.000+0000
- `03:40:18` justhodl-tail-risk                         invocations= 487 errors=   0 modified=2026-12-07T00:04:23.000+0000
- `03:40:19` justhodl-vol-regime                        invocations=   7 errors=   0 modified=2026-12-07T00:12:18.000+0000
- `03:40:19` justhodl-vol-surface                       invocations=   8 errors=   0 modified=2026-09-20T16:14:09.000+0000
- `03:40:20` justhodl-options-flow                      invocations=  33 errors=   0 modified=2026-12-06T23:41:43.000+0000
- `03:40:21` justhodl-options-flow-scanner              invocations=   7 errors=   0 modified=2026-09-28T01:12:04.000+0000
- `03:40:21` justhodl-dealer-gex                        invocations=   6 errors=   0 modified=2026-12-06T23:21:00.000+0000
- `03:40:22` justhodl-options-confluence                invocations=   7 errors=   0 modified=2026-10-02T00:10:57.000+0000
- `03:40:22` justhodl-vol-radar                         invocations=   7 errors=   0 modified=2026-09-28T18:01:12.000+0000
- `03:40:23` justhodl-cboe-options-chain                invocations=   7 errors=   0 modified=2026-09-30T21:11:42.000+0000
- `03:40:24` justhodl-precatalyst-vol-expansion         invocations=   7 errors=   0 modified=2026-12-07T22:05:29.000+0000
- `03:40:24` justhodl-vol-target-unwind                 invocations=   7 errors=   0 modified=2026-12-07T22:33:43.000+0000
- `03:40:25` justhodl-fifx-vol-migration                invocations=   5 errors=   0 modified=2026-10-02T03:10:19.000+0000
