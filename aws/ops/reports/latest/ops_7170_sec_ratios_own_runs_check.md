# 7170 - the ratios bank running by itself, 2026-12-03T07:42+00:00 (read-only)

**Status:** success  
**Duration:** 7.3s  
**Finished:** 2026-12-03T07:42:31+00:00  

## Log
## 1. the code and the schedule

- `07:42:25` ✅ the function holds the repo's 2 modules, byte for byte (3008 MB, 900 s, state Active)
- `07:42:25` ✅ the schedule: ENABLED, cron(10 7 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `07:42:30` runs in all: 2 (the first light by hand + 2 of its own): [('12-02 17:00', 752.8, 271), ('12-03 07:19', 538.4, 254)]
- `07:42:30`    12-02 17:00 [sec-ratios] {"version": "1.0.0", "seconds": 751.8, "price_day": "2026-12-01", "intake": {"index_days_asked": 22, "with_a_file": 21, "other_answers": [503], "read_through": "2026-11-10", "filers_due": 3008, "new_facts": 1080, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 1928}, "filings": {"files": 5893, "changed_since_last_looked": 4813, "read": 4813, "unreadable": 0, "nothing_usable": 1738, "left_for_the_next_run": 0}, "ratios": {"tickers": 4172, "with_a_market_value": 4054, "figures_marked_old": 88, "left_out": {"the last period ended over 460 days ago": 29}}, "beside_fmp": {"tickers_asked": 150, "fmp_requests": 300, "not_answered": 0, "tickers_in_the_score": 147}, "refused":
- `07:42:30`    12-03 07:19 [sec-ratios] {"version": "1.0.1", "seconds": 537.6, "price_day": "2026-12-02", "intake": {"index_days_asked": 14, "with_a_file": 14, "days_that_failed": {}, "read_through": "2026-12-02", "filers_due": 3177, "new_facts": 1848, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 1329}, "filings": {"files": 5893, "changed_since_last_looked": 0, "read": 0, "unreadable": 0, "nothing_usable": 0, "left_for_the_next_run": 0}, "ratios": {"tickers": 4173, "with_a_market_value": 4049, "figures_marked_old": 78, "left_out": {"the last period ended over 460 days ago": 28}}, "beside_fmp": {"tickers_asked": 150, "fmp_requests": 300, "not_answered": 0, "tickers_in_the_score": 262}, "refused": null}
- `07:42:30` ✅ an own run at 07:10 UTC on each day due (1 due, missing [])
- `07:42:30` ✅ once a day and no more: {'2026-12-02': 1, '2026-12-03': 1}
- `07:42:30` ✅ an own run fits the function (900 s, 3,008 MB): longest 752.8 s, most memory 271 MB
- `07:42:30` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `07:42:30` manifest: version 1.0.1, generated 2026-12-03T07:10:20+00:00, prices of 2026-12-02, 537.6 s, refused None
- `07:42:30`    step 0 (the SEC): {"index_days_asked": 14, "with_a_file": 14, "days_that_failed": {}, "read_through": "2026-12-02", "filers_due": 3177, "new_facts": 1848, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 1329}
- `07:42:30`    the copies kept: {"files": 5893, "changed_since_last_looked": 0, "read": 0, "unreadable": 0, "nothing_usable": 0, "left_for_the_next_run": 0}
- `07:42:30`    ratios: {"tickers": 4173, "with_a_market_value": 4049, "figures_marked_old": 78, "left_out": {"the last period ended over 460 days ago": 28}}
- `07:42:30` ✅ nothing was refused; ratios for 4173 tickers (4049 with a market value, 78 marked old)
- `07:42:30` ✅ the SEC answered: 1848 filers sent facts, 0 unchanged, 0 not fetched, 1329 wait; the index is read through 2026-12-02; copies unreadable 0
- `07:42:30`    latest.json.gz: 4173 tickers, prices of 2026-12-02; the twelve months end in {'2026-07': 118, '2026-08': 146, '2026-09': 2930, '2026-10': 150, '2026-11': 2, '2026-12': 1}
- `07:42:31` ✅ the document holds what the manifest says, on prices no older than five days
- `07:42:31` ✅ the manifest is of the last day (2026-12-03T07:10:20+00:00)
- `07:42:31`    days kept: 2 (2026-12-01 .. 2026-12-02)
## 4. beside FMP's own ratios (the last thirty days of comparisons)

- `07:42:31` tickers in the score: 262; asked in the last run: 150 (300 requests, 0 not answered)
- `07:42:31`    currentRatioTTM                n  194: within 2%  185, 5%  187, 10%  187; median   0.0% apart
- `07:42:31`    quickRatioTTM                  n  194: within 2%  181, 5%  184, 10%  188; median   0.0% apart
- `07:42:31`    returnOnAssetsTTM              n  258: within 2%  223, 5%  229, 10%  234; median   0.0% apart
- `07:42:31`    marketCap                      n  262: within 2%  204, 5%  230, 10%  238; median   0.3% apart
- `07:42:31`    effectiveTaxRateTTM            n  198: within 2%  168, 5%  172, 10%  179; median   0.0% apart
- `07:42:31`    grossProfitMarginTTM           n  135: within 2%  102, 5%  116, 10%  121; median   0.0% apart
- `07:42:31`    netProfitMarginTTM             n  227: within 2%  181, 5%  192, 10%  201; median   0.0% apart
- `07:42:31`    returnOnEquityTTM              n  258: within 2%  208, 5%  218, 10%  220; median   0.0% apart
- `07:42:31`    dividendPayoutRatioTTM         n  111: within 2%   85, 5%   90, 10%   94; median   0.0% apart
- `07:42:31`    revenuePerShareTTM             n  231: within 2%  150, 5%  184, 10%  199; median   0.9% apart
- `07:42:31`    priceToSalesRatioTTM           n  231: within 2%  155, 5%  182, 10%  197; median   1.0% apart
- `07:42:31`    priceToBookRatioTTM            n  262: within 2%  149, 5%  202, 10%  224; median   1.6% apart
- `07:42:31`    netIncomePerShareTTM           n  258: within 2%  160, 5%  192, 10%  209; median   1.0% apart
- `07:42:31`    earningsYieldTTM               n  258: within 2%  141, 5%  187, 10%  208; median   1.8% apart
- `07:42:31`    priceToFreeCashFlowRatioTTM    n  210: within 2%  123, 5%  152, 10%  165; median   1.3% apart
- `07:42:31`    bookValuePerShareTTM           n  262: within 2%  153, 5%  189, 10%  216; median   1.4% apart
- `07:42:31`    freeCashFlowYieldTTM           n  210: within 2%  122, 5%  150, 10%  166; median   1.3% apart
- `07:42:31`    freeCashFlowPerShareTTM        n  210: within 2%  120, 5%  147, 10%  163; median   1.3% apart
- `07:42:31`    operatingProfitMarginTTM       n  165: within 2%   98, 5%  113, 10%  123; median   0.1% apart
- `07:42:31`    debtToEquityRatioTTM           n  171: within 2%  101, 5%  116, 10%  130; median   0.1% apart
- `07:42:31`    priceToEarningsRatioTTM        n  262: within 2%  135, 5%  176, 10%  208; median   1.9% apart
- `07:42:31`    enterpriseValueTTM             n  262: within 2%  130, 5%  164, 10%  187; median   2.1% apart
- `07:42:31`    dividendYieldTTM               n  111: within 2%   47, 5%   69, 10%   86; median   2.8% apart
- `07:42:31`    evToSalesTTM                   n  231: within 2%  105, 5%  136, 10%  157; median   2.6% apart
- `07:42:31`    interestCoverageRatioTTM       n  125: within 2%   62, 5%   68, 10%   71; median   2.0% apart
- `07:42:31`    evToEBITDATTM                  n  215: within 2%   37, 5%   69, 10%   94; median  12.4% apart
- `07:42:31`    netDebtToEBITDATTM             n  153: within 2%   25, 5%   47, 10%   64; median  15.9% apart
- `07:42:31` ✅ the core ratios are within 10% of FMP's on at least six tickers in ten: {'priceToEarningsRatioTTM': '208/262', 'priceToSalesRatioTTM': '197/231', 'priceToBookRatioTTM': '224/262', 'returnOnAssetsTTM': '234/258', 'netProfitMarginTTM': '201/227'}
- `07:42:31`    P/E furthest from FMP's (ticker, ours, FMP's, our twelve months end): [('SMTC', -262.439, 38.4763, '2026-10-25'), ('DTIL', 26.9063, -7.0, '2026-09-30'), ('OPI', -2.95444, -0.761597, '2026-03-31'), ('AGNC', 396.0, 113.449, '2026-09-30'), ('XFOR', 5.90909, -4.85075, '2026-09-30'), ('AGEN', 31.7391, 9.92657, '2026-09-30'), ('ALKS', -5078.0, 17233.6, '2026-09-30'), ('SHOE', 12.0, -96.0, '2026-08-01'), ('BXP', 33.9462, 18.9254, '2026-06-30'), ('IMSR', -7.88235, -4.5586, '2026-09-30'), ('TBCH', -170.4, -568.0, '2026-09-30'), ('QNBC', -55.0482, -182.76, '2026-09-30')]
- `07:42:31`    copies remembered as read: 5893; filers still due from the SEC: 1329
## 5. a stranger

- `07:42:31` ✅ a stranger asking the bucket for latest.json.gz is refused (HTTP 403)
- `07:42:31` ✅ a stranger asking the bucket for manifest.json is refused (HTTP 403)
- `07:42:31` ✅ a stranger asking the bucket for fundamentals.json.gz is refused (HTTP 403)
- `07:42:31` ✅ clean
