# 7404 - made-up numbers: live pages in a browser

**Status:** failure  
**Duration:** 62.7s  
**Finished:** 2026-12-11T04:44:22+00:00  

## Log
- `04:43:21` pip install playwright rc=0 
[notice] A new release of pip is available: 26.3 -> 26.3.1
[notice] To update, run: pip install --upgrade pip

- `04:43:22` data/google-trends.json: version=2.0.0 generated=2026-12-11T04:15:25.225714+00:00 fear=40.7 trending=10 loaded=6
## sentiment.html

- `04:43:30` ✅ sentiment.html loads (HTTP 200)
- `04:43:42` fear cell='—' trending cell='—' indices text=''
- `04:43:42` ✗ search fear index on the page (—) matches the Google Trends doc (40.7)
- `04:43:42` ✗ trending count on the page (—) matches the doc (10)
- `04:43:42` ✗ index rows render
- `04:43:42` ✗ the page no longer calls google-trends-agent
- `04:43:42` Math.random calls: 6 ['at _ (https://static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e07294d87301792088814092:1:5341)']
- `04:43:42` ✗ sentiment.html draws no random numbers
- `04:43:42` page errors: []
- `04:43:43` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/sentiment.html.png (130167 bytes)
## ofr.html

- `04:43:44` ✅ ofr.html loads (HTTP 200)
- `04:43:56` ✗ the model/signal sections say plainly that nothing feeds them
- `04:43:56` Math.random calls: 6 ['at _ (https://static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e07294d87301792088814092:1:5341)']
- `04:43:56` ✅ ofr.html draws no random numbers
- `04:43:56` ofr.html random calls (expected: chart colour only): ['at _ (https://static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e07294d87301792088814092:1:5341)']
- `04:43:56` page errors: ["No DOM element with id 'mainChart' exists on the page."]
- `04:43:56` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/ofr.html.png (253412 bytes)
## treasury-auctions.html

- `04:43:57` ✅ treasury-auctions.html loads (HTTP 200)
- `04:44:09` Math.random calls: 6 ['at _ (https://static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e07294d87301792088814092:1:5341)']
- `04:44:09` ✅ treasury-auctions.html draws no random numbers
- `04:44:09` ✗ treasury-auctions.html draws no random numbers
- `04:44:09` page errors: []
- `04:44:09` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/treasury-auctions.html.png (134424 bytes)
## archive/macroeconomic-platform.html

- `04:44:10` ✅ archive/macroeconomic-platform.html loads (HTTP 200)
- `04:44:22` ✗ the model/signal sections say plainly that nothing feeds them
- `04:44:22` Math.random calls: 24 ['at Object.t [as randstr] (https://cdn.plot.ly/plotly-2.27.0.min.js:8:349410)', 'at _ (https://static.cloudflareinsights.com/beacon.min.js/vce701823e78c4301a35b7e07294d87301792088814092:1:5341)']
- `04:44:22` ✅ archive/macroeconomic-platform.html draws no random numbers
- `04:44:22` ✗ archive/macroeconomic-platform.html draws no random numbers
- `04:44:22` page errors: []
- `04:44:22` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/archive_macroeconomic-platform.html.png (244100 bytes)
- `04:44:22` ✗ 9 check(s) failed
