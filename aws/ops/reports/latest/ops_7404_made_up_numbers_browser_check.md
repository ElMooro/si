# 7404 - made-up numbers: live pages in a browser

**Status:** success  
**Duration:** 56.4s  
**Finished:** 2026-12-11T05:46:39+00:00  

## Log
- `05:45:44` pip install playwright rc=0 
[notice] A new release of pip is available: 26.3 -> 26.3.1
[notice] To update, run: pip install --upgrade pip

- `05:45:45` data/google-trends.json: version=2.0.0 generated=2026-12-11T04:15:25.225714+00:00 fear=40.7 trending=10 loaded=6
## sentiment.html

- `05:45:47` ✅ sentiment.html loads (HTTP 200)
- `05:45:59` fear cell='40.7' trending cell='10' indices text='INDEX\tCURRENT\tWEEK AGO\tCHANGE\tREGIME\tTERMS\nCrypto fear\t23.3\t59.7\t-36.3 pts\tTRANQUIL\t3 of 3\nEmployment stress\t64.7\t60.3\t+4.3 pts\tELEVATED\t3 of 3\nRecession fear\t35.7\t36.3\t-0.7 pts\tWATCHING\t3 of 3\nMelt-up attention\t39.3\t49.3\t-10.0 pts\tWATCHING\t3 of 3\nFed attention\t18.3\t11.0\t+7.3 pts\tTRANQUIL\t3 of 3\nAI hype\t26.0\t26.7\t-0.7 pts\tTRANQUIL\t3 of 3'
- `05:45:59` ✅ search fear index on the page (40.7) matches the Google Trends doc (40.7)
- `05:45:59` ✅ trending count on the page (10) matches the doc (10)
- `05:45:59` ✅ index rows render
- `05:45:59` ✅ the page no longer calls google-trends-agent
- `05:45:59` Math.random calls: 0 []
- `05:45:59` ✅ sentiment.html draws no random numbers in its own scripts
- `05:45:59` page errors: []
- `05:45:59` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/sentiment.html.png (198776 bytes)
## ofr.html

- `05:46:00` ✅ ofr.html loads (HTTP 200)
- `05:46:12` model sections: ['Section retired. The legacy OFR API behind this tab was decommissioned; nothing here was live data. The real, daily-updated short-term-funding desk — repo venue', 'No model feeds this section, so nothing is shown. Earlier versions filled it with random numbers; those were removed on Dec 11, 2026.']
- `05:46:12` ✅ the model/signal sections say plainly that nothing feeds them
- `05:46:12` Math.random calls: 0 []
- `05:46:12` ofr.html random calls (expected: chart colour only): []
- `05:46:12` page errors: ["No DOM element with id 'mainChart' exists on the page."]
- `05:46:13` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/ofr.html.png (253407 bytes)
## treasury-auctions.html

- `05:46:14` ✅ treasury-auctions.html loads (HTTP 200)
- `05:46:26` Math.random calls: 0 []
- `05:46:26` ✅ treasury-auctions.html draws no random numbers in its own scripts
- `05:46:26` page errors: []
- `05:46:26` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/treasury-auctions.html.png (135068 bytes)
## archive/macroeconomic-platform.html

- `05:46:27` ✅ archive/macroeconomic-platform.html loads (HTTP 200)
- `05:46:39` model sections: ['No model feeds this section, so nothing is shown. The fixed predictions and signals that used to sit here were removed on Dec 11, 2026.', 'No model feeds this section, so nothing is shown. The fixed predictions and signals that used to sit here were removed on Dec 11, 2026.', 'No model feeds this section, so nothing is shown. The fixed predictions and signals that used to sit here were removed on Dec 11, 2026.']
- `05:46:39` ✅ the model/signal sections say plainly that nothing feeds them
- `05:46:39` ✅ the prediction boxes show no typed-in values (['—', '—', '—'])
- `05:46:39` Math.random calls: 0 []
- `05:46:39` ✅ archive/macroeconomic-platform.html draws no random numbers in its own scripts
- `05:46:39` page errors: []
- `05:46:39` screenshot s3://justhodl-ops-private-857687956942/ops/7404-made-up-numbers/archive_macroeconomic-platform.html.png (244298 bytes)
- `05:46:39` ✅ clean
