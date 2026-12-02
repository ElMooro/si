# 7170 - the ratios bank running by itself, 2026-12-02T17:15+00:00 (read-only)

**Status:** success  
**Duration:** 6.5s  
**Finished:** 2026-12-02T17:15:16+00:00  

## Log
## 1. the code and the schedule

- `17:15:11` ✅ the function holds the repo's 2 modules, byte for byte (3008 MB, 900 s, state Active)
- `17:15:12` ✅ the schedule: ENABLED, cron(10 7 * * ? *), zone UTC, retries 2
## 2. its runs since the first light

- `17:15:15` runs in all: 1 (the first light by hand + 1 of its own): [('12-02 17:00', 752.8, 271)]
- `17:15:15`    12-02 17:00 [sec-ratios] {"version": "1.0.0", "seconds": 751.8, "price_day": "2026-12-01", "intake": {"index_days_asked": 22, "with_a_file": 21, "other_answers": [503], "read_through": "2026-11-10", "filers_due": 3008, "new_facts": 1080, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 1928}, "filings": {"files": 5893, "changed_since_last_looked": 4813, "read": 4813, "unreadable": 0, "nothing_usable": 1738, "left_for_the_next_run": 0}, "ratios": {"tickers": 4172, "with_a_market_value": 4054, "figures_marked_old": 88, "left_out": {"the last period ended over 460 days ago": 29}}, "beside_fmp": {"tickers_asked": 150, "fmp_requests": 300, "not_answered": 0, "tickers_in_the_score": 147}, "refused":
- `17:15:15` no own run is due yet: the first is 2026-12-03 07:10 UTC
- `17:15:15` ✅ no time-out, traceback or error line in its log: []
## 3. what it keeps

- `17:15:15` manifest: version 1.0.0, generated 2026-12-02T16:48:01+00:00, prices of 2026-12-01, 751.8 s, refused None
- `17:15:15`    step 0 (the SEC): {"index_days_asked": 22, "with_a_file": 21, "other_answers": [503], "read_through": "2026-11-10", "filers_due": 3008, "new_facts": 1080, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 1928}
- `17:15:15`    the copies kept: {"files": 5893, "changed_since_last_looked": 4813, "read": 4813, "unreadable": 0, "nothing_usable": 1738, "left_for_the_next_run": 0}
- `17:15:15`    ratios: {"tickers": 4172, "with_a_market_value": 4054, "figures_marked_old": 88, "left_out": {"the last period ended over 460 days ago": 29}}
- `17:15:15` ✅ nothing was refused; ratios for 4172 tickers (4054 with a market value, 88 marked old)
- `17:15:15` ✅ the SEC answered: 1080 filers sent facts, 0 unchanged, 0 not fetched, 1928 wait; the index is read through 2026-11-10; copies unreadable 0
- `17:15:15`    latest.json.gz: 4172 tickers, prices of 2026-12-01; the twelve months end in {'2026-07': 171, '2026-08': 158, '2026-09': 2248, '2026-10': 78, '2026-11': 1, '2026-12': 1}
- `17:15:15` ✅ the document holds what the manifest says, on prices no older than five days
- `17:15:15`    days kept: 1 (2026-12-01 .. 2026-12-01)
## 4. beside FMP's own ratios (the last thirty days of comparisons)

- `17:15:15` tickers in the score: 147; asked in the last run: 150 (300 requests, 0 not answered)
- `17:15:15`    currentRatioTTM                n  112: within 2%  103, 5%  105, 10%  106; median   0.0% apart
- `17:15:15`    quickRatioTTM                  n  112: within 2%  103, 5%  104, 10%  108; median   0.0% apart
- `17:15:15`    marketCap                      n  147: within 2%  104, 5%  135, 10%  140; median   1.2% apart
- `17:15:15`    effectiveTaxRateTTM            n  125: within 2%  105, 5%  109, 10%  116; median   0.0% apart
- `17:15:15`    returnOnAssetsTTM              n  145: within 2%  121, 5%  126, 10%  131; median   0.0% apart
- `17:15:15`    returnOnEquityTTM              n  145: within 2%  116, 5%  125, 10%  130; median   0.0% apart
- `17:15:15`    netProfitMarginTTM             n  141: within 2%  111, 5%  120, 10%  126; median   0.0% apart
- `17:15:15`    revenuePerShareTTM             n  143: within 2%   94, 5%  120, 10%  125; median   1.0% apart
- `17:15:15`    grossProfitMarginTTM           n   95: within 2%   72, 5%   79, 10%   82; median   0.0% apart
- `17:15:15`    priceToBookRatioTTM            n  147: within 2%   75, 5%  122, 10%  136; median   1.9% apart
- `17:15:15`    priceToSalesRatioTTM           n  143: within 2%   88, 5%  117, 10%  125; median   1.6% apart
- `17:15:15`    netIncomePerShareTTM           n  145: within 2%   94, 5%  117, 10%  124; median   0.9% apart
- `17:15:15`    dividendPayoutRatioTTM         n   78: within 2%   57, 5%   61, 10%   65; median   0.0% apart
- `17:15:15`    earningsYieldTTM               n  145: within 2%   69, 5%  111, 10%  123; median   2.1% apart
- `17:15:15`    bookValuePerShareTTM           n  147: within 2%   89, 5%  112, 10%  129; median   1.3% apart
- `17:15:15`    operatingProfitMarginTTM       n  105: within 2%   68, 5%   80, 10%   87; median   0.1% apart
- `17:15:15`    freeCashFlowPerShareTTM        n  123: within 2%   72, 5%   91, 10%   98; median   1.2% apart
- `17:15:15`    priceToEarningsRatioTTM        n  147: within 2%   75, 5%  106, 10%  122; median   1.9% apart
- `17:15:15`    priceToFreeCashFlowRatioTTM    n  123: within 2%   62, 5%   88, 10%  100; median   2.0% apart
- `17:15:15`    freeCashFlowYieldTTM           n  123: within 2%   61, 5%   86, 10%  101; median   2.0% apart
- `17:15:15`    dividendYieldTTM               n   80: within 2%   36, 5%   55, 10%   66; median   2.5% apart
- `17:15:15`    enterpriseValueTTM             n  147: within 2%   73, 5%  101, 10%  116; median   2.0% apart
- `17:15:15`    debtToEquityRatioTTM           n  112: within 2%   61, 5%   71, 10%   84; median   1.0% apart
- `17:15:15`    evToSalesTTM                   n  143: within 2%   64, 5%   90, 10%  105; median   2.4% apart
- `17:15:15`    interestCoverageRatioTTM       n   78: within 2%   42, 5%   48, 10%   51; median   1.0% apart
- `17:15:15`    evToEBITDATTM                  n  126: within 2%   30, 5%   49, 10%   67; median   9.3% apart
- `17:15:15`    netDebtToEBITDATTM             n   99: within 2%   21, 5%   32, 10%   47; median  10.9% apart
- `17:15:15` ✅ the core ratios are within 10% of FMP's on at least six tickers in ten: {'priceToEarningsRatioTTM': '122/147', 'priceToSalesRatioTTM': '125/143', 'priceToBookRatioTTM': '136/147', 'returnOnAssetsTTM': '131/145', 'netProfitMarginTTM': '126/141'}
- `17:15:16`    P/E furthest from FMP's (ticker, ours, FMP's, our twelve months end): [('SMTC', -262.439, 38.4763, '2026-04-26'), ('AGNC', 396.0, 113.449, '2026-09-30'), ('ALKS', -5078.0, 17233.6, '2026-09-30'), ('BXP', 33.9462, 18.9254, '2026-06-30'), ('FIG', -26.0597, -16.4206, '2026-09-30'), ('TPG', 56.4545, 37.1642, '2026-09-30'), ('BMNR', -1.08391, -0.71691, '2026-08-31'), ('DOCN', 288.655, 195.857, '2026-09-30'), ('HNGE', 29.374, 55.1587, '2026-09-30'), ('UHAL-B', 97.2341, 151.722, '2026-09-30'), ('LLYVK', -204.956, -151.71, '2026-09-30'), ('LLYVA', -201.268, -151.838, '2026-09-30')]
- `17:15:16`    copies remembered as read: 5893; filers still due from the SEC: 1928
## 5. a stranger

- `17:15:16` ✅ a stranger asking the bucket for latest.json.gz is refused (HTTP 403)
- `17:15:16` ✅ a stranger asking the bucket for manifest.json is refused (HTTP 403)
- `17:15:16` ✅ a stranger asking the bucket for fundamentals.json.gz is refused (HTTP 403)
- `17:15:16` ✅ clean
