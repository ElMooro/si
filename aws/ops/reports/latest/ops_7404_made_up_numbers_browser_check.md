# 7404 - made-up numbers: live pages in a browser

**Status:** failure  
**Duration:** 60.5s  
**Finished:** 2026-12-11T05:24:09+00:00  

## Log
- `05:23:10` pip install playwright rc=0 
[notice] A new release of pip is available: 26.3 -> 26.3.1
[notice] To update, run: pip install --upgrade pip

- `05:23:11` data/google-trends.json: version=2.0.0 generated=2026-12-11T04:15:25.225714+00:00 fear=40.7 trending=10 loaded=6
## sentiment.html

- `05:23:13` ✅ sentiment.html loads (HTTP 200)
- `05:23:25` fear cell='40.7' trending cell='10' indices text='INDEX\tCURRENT\tWEEK AGO\tCHANGE\tREGIME\tTERMS\nCrypto fear\t23.3\t59.7\t-36.3 pts\tTRANQUIL\t3 of 3\nEmployment stress\t64.7\t60.3\t+4.3 pts\tELEVATED\t3 of 3\nRecession fear\t35.7\t36.3\t-0.7 pts\tWATCHING\t3 of 3\nMelt-up attention\t39.3\t49.3\t-10.0 pts\tWATCHING\t3 of 3\nFed attention\t18.3\t11.0\t+7.3 pts\tTRANQUIL\t3 of 3\nAI hype\t26.0\t26.7\t-0.7 pts\tTRANQUIL\t3 of 3'
- `05:23:25` ✅ search fear index on the page (40.7) matches the Google Trends doc (40.7)
- `05:23:25` ✅ trending count on the page (10) matches the doc (10)
- `05:23:25` ✅ index rows render
- `05:23:25` ✅ the page no longer calls google-trends-agent
- `05:23:25` Math.random calls: 0 []
- `05:23:25` ✅ sentiment.html draws no random numbers in its own scripts
- `05:23:25` page errors: []
- `05:23:26` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/sentiment.html.png (198813 bytes)
## ofr.html

- `05:23:28` ✅ ofr.html loads (HTTP 200)
- `05:23:40` model sections: ['', 'No model feeds this section, so nothing is shown. Earlier versions filled it with random numbers; those were removed on Dec 11, 2026.']
- `05:23:40` ✗ the model/signal sections say plainly that nothing feeds them
- `05:23:40` Math.random calls: 0 []
- `05:23:40` ofr.html random calls (expected: chart colour only): []
- `05:23:40` page errors: ["No DOM element with id 'mainChart' exists on the page."]
- `05:23:41` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/ofr.html.png (256066 bytes)
## treasury-auctions.html

- `05:23:42` ✅ treasury-auctions.html loads (HTTP 200)
- `05:23:54` Math.random calls: 0 []
- `05:23:54` ✅ treasury-auctions.html draws no random numbers in its own scripts
- `05:23:54` page errors: []
- `05:23:55` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/treasury-auctions.html.png (135223 bytes)
## archive/macroeconomic-platform.html

- `05:23:56` ✅ archive/macroeconomic-platform.html loads (HTTP 200)
- `05:24:08` model sections: ['Loading predictions...', 'Loading signals...']
- `05:24:08` ✗ the model/signal sections say plainly that nothing feeds them
- `05:24:08` ✅ the prediction boxes show no typed-in values (['—', '—', '—'])
- `05:24:08` Math.random calls: 0 []
- `05:24:08` ✅ archive/macroeconomic-platform.html draws no random numbers in its own scripts
- `05:24:08` page errors: []
- `05:24:09` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/archive_macroeconomic-platform.html.png (244141 bytes)
- `05:24:09` ✗ 2 check(s) failed
