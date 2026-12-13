# ops 7708 - stock compare: deployed, first full run

**Status:** success  
**Duration:** 409.5s  
**Finished:** 2026-12-13T20:18:18+00:00  

## Log
## A. what is deployed

- `20:11:30` justhodl-stock-compare: code of 2026-12-13T20:09:50; 3008 MB, 900 s
- `20:11:30` ✅ deployed code is the repository's
- `20:11:30` ✅ schedule justhodl-stock-compare-daily: cron(40 23 * * ? *) ENABLED
## B. Wikipedia from the function

- `20:11:49` run {"wiki_probe": true, "ticker": "AAPL"} in 19 s
- `20:11:49`   log: START RequestId: 9805464a-a2cc-4f0e-beca-f1b706eb25dd Version: $LATEST
- `20:11:49`   log: END RequestId: 9805464a-a2cc-4f0e-beca-f1b706eb25dd
- `20:11:49`   log: REPORT RequestId: 9805464a-a2cc-4f0e-beca-f1b706eb25dd	Duration: 18980.27 ms	Billed Duration: 19133 ms	Memory Size: 3008 MB	Max Memory Used: 99 MB	Init Duration: 152.59 ms	
- `20:11:49`   log: XRAY TraceId: 1-6b1efbf2-0c9e6ee626ca890673363f6f	SegmentId: 6b822c2a7929259d	Sampled: true	
- `20:11:49` ✅ Wikidata tickers mapped 3415 (ambiguous 110); AAPL -> Apple_Inc., 15 days, last [['2026-12-10', 4818], ['2026-12-11', 4476], ['2026-12-12', 4059]]
## C. the full run

- `20:18:18` run {"sample": ["AAPL", "NVDA", "JPM", "INTC", "CRM", "XOM", "PLTR", "HBAN"]} in 389 s
- `20:18:18`   log: START RequestId: 2f2b94b8-6d84-4b7c-9d03-9b0d7f449edf Version: $LATEST
- `20:18:18`   log: [gather] 4084 stocks, 42 funds, 4059 share rows
- `20:18:18`   log: [gather] prices 4126, filings 3340, errors 0 in 56s
- `20:18:18`   log: [done] 4084 stocks, 145 industries, 388s
- `20:18:18`   log: END RequestId: 2f2b94b8-6d84-4b7c-9d03-9b0d7f449edf
- `20:18:18`   log: REPORT RequestId: 2f2b94b8-6d84-4b7c-9d03-9b0d7f449edf	Duration: 388606.19 ms	Billed Duration: 388607 ms	Memory Size: 3008 MB	Max Memory Used: 363 MB	
- `20:18:18`   log: XRAY TraceId: 1-6b1efc05-031703361e35b83308a26c1a	SegmentId: 3e69c79cdf0670da	Sampled: true	
- `20:18:18` answer: {"ok": true, "as_of": "2026-12-11", "n": 4084, "industries": 145, "choices": {"stock": 950, "fund": 1107, "sp500": 2027}, "with_shares": 2892, "with_wikipedia": 1182, "with_reddit": 178, "wiki": {"mapped": 1495, "fetched": 1185, "errors": 310, "map_refreshed": true}, "errors": 0, "took": 388.3}
- `20:18:18`   AAPL: {"verdict": "stock", "line": "AAPL looks like the better hold today: beat XLK by 32 points over 6 months; beat XLK by 16 points over a year; in an uptrend above a rising 200-day average.", "shares": {"w1": 0.0, "m1": 0.0, "q1": -0.53, "m6": -0.92, "y1": -1.63}, "pe": 37.8, "ind_pe": 37.3, "fund": "XLK", "retail": "Retail attention is rising while the price fell 2.1% this week."}
- `20:18:18`   NVDA: {"verdict": "fund", "line": "SMH looks like the better hold today: SMH beat the S&P 500 by 13 points over a year; the industry's sales growing 42 points faster than the S&P 500's; trailed SMH by 45 points over a year.", "shares": {"w1": -0.41, "m1": -0.41, "q1": -0.41, "m6": -0.83, "y1": -1.23}, "pe": 13.7, "ind_pe": 20.7, "fund": "SMH", "retail": "Retail attention is falling."}
- `20:18:18`   JPM: {"verdict": "sp500", "line": "The S&P 500 looks like the better hold today: smart money selling; KBE trailed the S&P 500 by 9 points over 6 months.", "shares": {"w1": 0.0, "m1": 0.0, "q1": -0.1, "m6": -0.89, "y1": -2.45}, "pe": 12.7, "ind_pe": 11.3, "fund": "KBE", "retail": "Retail attention is steady."}
- `20:18:18`   INTC: {"verdict": "fund", "line": "SMH looks like the better hold today: SMH beat the S&P 500 by 13 points over a year; the industry's sales growing 42 points faster than the S&P 500's; trailed SMH by 25 points over 6 months.", "shares": {"w1": 0.0, "m1": 0.0, "q1": 5.29, "m6": 5.71, "y1": 11.41}, "pe": null, "ind_pe": 20.7, "fund": "SMH", "retail": "Retail attention is falling."}
- `20:18:18`   CRM: {"verdict": "sp500", "line": "The S&P 500 looks like the better hold today: trailed IGV by 26 points over a year; smart money selling; IGV trailed the S&P 500 by 14 points over a year.", "shares": {"w1": 0.0, "m1": -3.28, "q1": -3.28, "m6": -2.81, "y1": -15.05}, "pe": 14.6, "ind_pe": 65.5, "fund": "IGV", "retail": "Retail attention is falling."}
- `20:18:18`   XOM: {"verdict": "fund", "line": "XLE looks like the better hold today: XLE beat the S&P 500 by 7 points over 6 months; XLE beat the S&P 500 by 26 points over a year.", "shares": null, "pe": null, "ind_pe": 14.4, "fund": "XLE", "retail": "Retail attention is steady."}
- `20:18:18`   PLTR: {"verdict": "stock", "line": "PLTR looks like the better hold today: beat IGV by 34 points over 6 months; in an uptrend above a rising 200-day average; sales growing 68 points faster than the industry.", "shares": {"w1": 0.0, "m1": 0.0, "q1": 0.26, "m6": 0.5, "y1": 1.08}, "pe": 126.6, "ind_pe": 30.8, "fund": "IGV", "retail": "Retail attention is steady."}
- `20:18:18`   HBAN: {"verdict": "sp500", "line": "The S&P 500 looks like the better hold today: trailed KRE by 13 points over 6 months; trailed KRE by 22 points over a year; KRE trailed the S&P 500 by 10 points over 6 months.", "shares": {"w1": 0.0, "m1": 0.0, "q1": -0.25, "m6": -0.58, "y1": 38.1}, "pe": 10.4, "ind_pe": 10.3, "fund": "KRE", "retail": "Retail attention is steady."}
- `20:18:18` ✅ 4084 stocks, 145 industries
- `20:18:18` ✅ share count windows for 2892 stocks
- `20:18:18` ✅ Wikipedia attention for 1182 stocks
## D. read back

- `20:18:18` ✅ data/stock-compare.json is public
- `20:18:18` ✅ data/stock-compare/industries.json is public
- `20:18:18` ✅ data/stock-compare/t/AAPL.json is public
- `20:18:18` ✅ data/stock-compare/t/NVDA.json is public
- `20:18:18` NVDA: size mega cap rank {'rank': 1, 'of': 99, 'share_pct': 25.5, 'size': 'mega cap', 'leader': True} group {'level': 'industry', 'name': 'Semiconductors'}
- `20:18:18`   shares {'w1': -0.41, 'm1': -0.41, 'q1': -0.41, 'm6': -0.83, 'y1': -1.23} base {'w1': '2026-07-26', 'm1': '2026-07-26', 'q1': '2026-07-26', 'm6': '2026-04-26', 'y1': '2025-10-26'} newest {'end': '2026-10-25', 'count': 24000000000.0, 'filed': '2026-12-09'} read buying back
- `20:18:18`   metrics {"pe": 13.7, "ps": 8.5, "pfcf": 20.6, "eps_ttm": 9.31, "loss": false, "rev_ttm": 361807000000.0, "rev_ttm_yoy": 93.3, "rev_q_yoy": 103.2, "eps_q_yoy": 107.7, "gross": 74.8, "operating": 66.9, "net": 56.4, "fcf_ttm": 148723000000.0, "ni_ttm": 226256000000.0, "quarter": "2027 Q3", "quarter_end": "2026-10-25", "filed": "2026-12-09"}
- `20:18:18`   industry {"n": 99, "cap": 12018729242174.273, "pe": 20.7, "ps": 8.8, "pfcf": 27.1, "rev_growth": 60.2, "net": 42.5, "med": {"pe": 38.7, "ps": 6.1, "rev_growth": 21.3, "eps_q_yoy": 71.7, "net": 8.4, "sh_y1": 1.62}, "ret": {"w1": -2.9, "m1": -15.7, "m3": -25.7, "m6": -27.9, "y1": 18.0}, "ret_med": {"w1": -5.2, "m1": -16.1, "m3": -23.6, "m6": -44.9, "y1": 8.6}}
- `20:18:18`   fund {"t": "SMH", "what": "semiconductors", "level": "industry", "close": 427.03, "day": "2026-12-11", "ret": {"w1": -3.1, "m1": -15.8, "m3": -24.9, "m6": -31.1, "y1": 15.1}, "trend": {"label": "sideways", "vs200": -19.0, "rising200": true, "above50": false}, "vs_sp500": {"w1": 0.0, "m1": -8.6, "m6": -26.2, "m3": -17.2, "y1": 12.8}}
- `20:18:18`   verdict {"choice": "fund", "hold": "SMH", "stock_score": 0, "fund_score": 1, "for_stock": ["sales growing 33 points faster than the industry", "P/E 34% below the industry's", "net margin 14 points above the industry"], "against_stock": ["trailed SMH by 45 points over a year", "in a downtrend below a falling 200-day average", "smart money selling"], "for_fund": ["SMH beat the S&P 500 by 13 points over a year", "the industry's sales growing 42 points faster than the S&P 500's"], "against_fund": ["SMH trailed the S&P 500 by 26 points over 6 months"], "measures": {"stock_vs_fund": 6, "fund_vs_sp500": 3}, "line": "SMH looks like the better hold today: SMH beat the S&P 500 by 13 points over a year; the industry's sales growing 42 points faster than the S&P 500's; trailed SMH by 45 points over a year.", "caveat": "A scorecard of where things stand today, not a forecast. A single stock swings more than 
- `20:18:18`   retail {"read": {"level": "falling", "line": "Retail attention is falling.", "parts": ["Wikipedia views fading (0.5x their 3-month average, higher than 88% of the past year's weeks)", "Reddit mentions 133 in a day (rank 1, -31% on the day before)", "86% of tagged StockTwits posts bullish (14 tagged)"], "note": "No free source shows whether retail traders bought or sold. These show attention and mood, not trades. X (Twitter) has no free feed."}, "wikipedia": {"d7": 10388.0, "d90": 23107.0, "ratio": 0.45, "pct_of_year": 88.0, "label": "fading", "since": "2025-11-08", "through": "2026-12-12", "weekly": [["2025-12-08", 8893.0], ["2025-12-15", 7076.0], ["2025-12-22", 6590.0], ["2025-12-29", 6695.0], ["2026-01-05", 7961.0], ["2026-01-12", 7050.0], ["2026-01-19", 6733.0], ["2026-01-26", 6544.0], ["2026-02-02", 6662.0], ["2026-02-09", 5588.0], ["2026-02-16", 5460.0], ["2026-02-23", 7676.0], ["2026-03-0
- `20:18:18` summary: {"as_of": "2026-12-11", "n_stocks": 4084, "choices": {"stock": 950, "fund": 1107, "sp500": 2027}, "with_shares": 2892, "with_wikipedia": 1182, "with_reddit": 178, "wiki": {"mapped": 1495, "fetched": 1185, "errors": 310, "map_refreshed": true}, "errors": 0, "took_seconds": 388.3}
- `20:18:18` top stock: [['AAPL', 'Apple Inc.', 2, 0], ['AMZN', 'Amazon.com, Inc.', 2, 0], ['SPCX', 'Space Exploration Technologies Corp.', 2, -2], ['LLY', 'Eli Lilly and Company', 5, 1], ['BRK-A', 'Berkshire Hathaway Inc.', 3, 1], ['BRK-B', 'Berkshire Hathaway Inc.', 4, 1], ['WMT', 'Walmart Inc.', 2, -2], ['MU', 'Micron Technology, Inc.', 4, 1], ['V', 'Visa Inc.', 4, 2], ['ONC', 'BeOne Medicines AG', 6, 3]]
- `20:18:18` top attention: [['PFG', 11.66], ['OMC', 6.31], ['LI', 3.71], ['MRX', 3.06], ['CXW', 2.86], ['MSTR', 2.55], ['SIRI', 2.52], ['SYNA', 2.15], ['AWR', 1.89], ['LU', 1.83]]
- `20:18:18` ✅ as of 2026-12-11
