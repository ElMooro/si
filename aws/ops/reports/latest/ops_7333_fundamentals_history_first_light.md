# ops 7333 - fundamentals history: deployed, and its first fill (apply once)

**Status:** success  
**Duration:** 608.5s  
**Finished:** 2026-12-07T18:13:54+00:00  

## Data

| failures | status |
|---|---|
| 0 | GREEN |

## Log
## A. what is deployed

- `18:03:47` justhodl-fundamentals-history: code of 2026-12-07T18:02:47; state Active; 3008 MB, 900 s; handler lambda_function.lambda_handler
- `18:03:47` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, fh_build.py)
- `18:03:47` ✅ its schedule justhodl-fundamentals-history-daily: cron(10 8 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list

- `18:03:50` ✅ the bucket's engine list is the repository's: 957 engines, this one added (previous copy backed up privately under 20261207T180347Z)
## C. the first fill

- `18:03:50` before: 0 objects under the engine's folder; a stranger gets 403 for the index
- `18:13:50` run 1: 600 s; function error None; read 5900 of 5900 changed (4214 with a history, 1838 without, 0 unreadable); left for the next run 0; companies held 4214; refused None
- `18:13:50` the engine was run 1 times by hand
## D. what is kept

- `18:13:50` ✅ the index: 4,214 companies, 51,999 fiscal years, 203,056 quarters; 1,838 filers without a history; 455,225 figures changed after filing; 1,143 companies with a split; 346 KB
- `18:13:50`    by years held {'1 to 4 years': 575, '5 to 9 years': 928, '10 to 14 years': 580, '15 years or more': 2131}; middle 15 years, deepest 34
- `18:13:50`    without a history, by reason: {'no fiscal year reported in a 10-K in US dollars under US accounting tags': 1838}
- `18:13:50`    beside the paid source (['2022', '2023', '2024', '2025', '2026']; 4072 companies, 16033 company-years):
- `18:13:50`       assets                 15358 of 15857 within 1%, 15591 within 5%, 15705 within 10%; middle 0.0%; 106 only as first filed
- `18:13:50`       capex                  10986 of 13354 within 1%, 11294 within 5%, 11493 within 10%; middle 0.0%; 155 only as first filed
- `18:13:50`       cash                   14459 of 15870 within 1%, 14777 within 5%, 14947 within 10%; middle 0.0%; 210 only as first filed
- `18:13:50`       eps_diluted            12528 of 14900 within 1%, 13139 within 5%, 13432 within 10%; middle 0.0%; 336 only as first filed
- `18:13:50`       equity                 15010 of 15928 within 1%, 15177 within 5%, 15267 within 10%; middle 0.0%; 219 only as first filed
- `18:13:50`       gross_profit           7130 of 8917 within 1%, 7585 within 5%, 7813 within 10%; middle 0.0%; 170 only as first filed
- `18:13:50`       net_income             13195 of 15983 within 1%, 14156 within 5%, 14569 within 10%; middle 0.0%; 196 only as first filed
- `18:13:50`       operating_cash_flow    15349 of 15939 within 1%, 15481 within 5%, 15556 within 10%; middle 0.0%; 185 only as first filed
- `18:13:50`       operating_income       10479 of 12890 within 1%, 11012 within 5%, 11349 within 10%; middle 0.0%; 256 only as first filed
- `18:13:50`       revenue                13016 of 14147 within 1%, 13568 within 5%, 13729 within 10%; middle 0.0%; 196 only as first filed
- `18:13:52` ✅ kept under the engine's folder: 4216 objects, 61.2 MB (4214 companies' histories, 58.2 MB)
- `18:13:52` ✅ the table of years: 4214 companies x 14 lines, 2.9 MB packed
- `18:13:52`    state: version 1.0.0; 5900 documents remembered by ticker; 0.1 MB packed
- `18:13:54` ✅ 10 of 10 figures held against the companies' own reports are the figure first filed
- `18:13:54`    AAPL: fiscal 2007 to 2026, 74 quarters, splits [(7.0, '2014-07-23'), (4.0, '2020-10-30')], 183 of 3422 cells changed after filing
- `18:13:54` ✅ no registration number and no filing number in the index, the state, the table of years or the companies read
- `18:13:54` ✅ a visitor can read the index, a company and the table of years: {'data/fundamentals-history.json': 200, 'data/warm/fundamentals-history/t/AAPL.json.gz': 200, 'data/warm/fundamentals-history/panel.json.gz': 200}
- `18:13:54` ✅ the index names no address of ours and no e-mail
## Verdict

