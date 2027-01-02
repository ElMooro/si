# 7169 - the stock ratios from SEC filings, beside FMP's: first light, 2026-12-02T16:47+00:00

**Status:** failure  
**Duration:** 778.1s  
**Finished:** 2026-12-02T17:00:56+00:00  

## Error

```
SystemExit: 1
```

## Data

| copies_read | failed_checks | filers_fetched | left | ran | seconds | tickers |
|---|---|---|---|---|---|---|
| 4813 | 1 | 1080 | 0 | 2026-12-02T16:48:01+00:00 | 751.8 | 4172 |

## Log
## The function, its code, its schedule

- `16:47:58` justhodl-sec-ratios: python3.12, 3008 MB, 900 s, state Active, last update Successful, code changed 2026-12-02T16:43:26
- `16:47:59` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'sr_build.py']
- `16:47:59` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `16:47:59` ✅ the function and justhodl-sec-ratios-daily cron(10 7 * * ? *) (UTC, target justhodl-sec-ratios) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `16:48:01` ✅ manifest uploaded: 1064 entries + justhodl-sec-ratios-daily cron(10 7 * * ? *); backup backups/schedule-manifest/20261202T164800Z/ in the private bucket
## First light: one run

- `16:48:01` ONE run started by hand at 16:48:01 UTC (HTTP 202)
- `17:00:44` data/warm/sec-ratios/manifest.json was written 17:00:35 UTC, 753 s after the start
## What it wrote

- `17:00:53` the run: version 1.0.0, price day 2026-12-01, 751.8 s, refused None
- `17:00:53` step 0 (the SEC): {"index_days_asked": 22, "with_a_file": 21, "other_answers": [503], "read_through": "2026-11-10", "filers_due": 3008, "new_facts": 1080, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 1928}
- `17:00:53` the copies kept: {"files": 5893, "changed_since_last_looked": 4813, "read": 4813, "unreadable": 0, "nothing_usable": 1738, "left_for_the_next_run": 0}
- `17:00:53` ratios: {"tickers": 4172, "with_a_market_value": 4054, "figures_marked_old": 88, "left_out": {"the last period ended over 460 days ago": 29}}
- `17:00:53` beside FMP: {"tickers_asked": 150, "fmp_requests": 300, "not_answered": 0, "tickers_in_the_score": 147}
- `17:00:53` ✅ the run kept its documents: nothing refused; prices of 2026-12-01
- `17:00:53` ✗ the SEC's daily index was read through 2026-11-10 (21 days with a file); of 3008 filers due, 1080 sent facts, 0 were unchanged, 0 could not be fetched, 1928 wait for the next run
- `17:00:53` ✅ 4813 copies read (1738 with nothing usable: foreign and new filers); 0 wait for the next run
- `17:00:53` ✅ latest.json.gz holds the ratios of 4172 tickers (4054 with a market value), prices of 2026-12-01
- `17:00:53` ✅ the day's own copy (daily/2026-12-01) is the same document
- `17:00:53` ✅ the figures of 4201 tickers are kept; 5893 copies remembered as read; the index remembered as read through 2026-11-10
- `17:00:53` ✅ identifier fields in the four documents: none
- `17:00:53`    a ticker's fields: ['bookValuePerShareTTM', 'currentRatioTTM', 'debtToEquityRatioTTM', 'dividendPayoutRatioTTM', 'dividendYieldTTM', 'earningsYieldTTM', 'effectiveTaxRateTTM', 'enterpriseValueTTM', 'evToEBITDATTM', 'evToSalesTTM', 'freeCashFlowPerShareTTM', 'freeCashFlowYieldTTM', 'grossProfitMarginTTM', 'marketCap', 'netDebtToEBITDATTM', 'netIncomePerShareTTM', 'netProfitMarginTTM', 'operatingProfitMarginTTM', 'priceToBookRatioTTM', 'priceToEarningsRatioTTM', 'priceToFreeCashFlowRatioTTM', 'priceToSalesRatioTTM', 'quickRatioTTM', 'returnOnAssetsTTM', 'returnOnEquityTTM', 'revenuePerShareTTM']
- `17:00:53`    the twelve months end in: {'2026-06': 1420, '2026-07': 171, '2026-08': 158, '2026-09': 2248, '2026-10': 78, '2026-11': 1, '2026-12': 1}; marked old: 88; shares from: {'the shelf': 4007, "the filing's cover page": 160, None: 5}
- `17:00:53`    AAPL (twelve months to 2026-09-26, filed 2026-11-03): P/E 39.108, P/S 10.6583, P/B 45.5297, ROE 1.27615 | FMP's: P/E 38.9805, P/S 10.659, P/B 45.6519, ROE 1.27615
- `17:00:53`    MSFT (twelve months to 2026-09-30, filed 2026-10-28): P/E 24.8282, P/S 10.1917, P/B 7.50434, ROE 0.332059 | FMP's: P/E 24.5742, P/S 10.1138, P/B 7.44677, ROE 0.332059
- `17:00:53`    NVDA (twelve months to 2026-07-26, filed 2026-08-26): P/E 19.8066, P/S 12.4867, P/B 16.5213, ROE 1.10115 | FMP's: P/E 16.2246, P/S 10.1048, P/B 13.7133, ROE 1.06672
- `17:00:53`    KO (twelve months to 2026-10-02, filed 2026-10-28): P/E 27.7227, P/S 7.91892, P/B 10.8181, ROE 0.419999 | FMP's: P/E 28.075, P/S 8.04321, P/B 10.9907, ROE 0.419999
- `17:00:53`    JPM (twelve months to 2026-09-30, filed 2026-11-03): P/E 13.5952, P/S 4.23676, P/B 2.31145, ROE 0.179115 | FMP's: P/E 13.6616, P/S 2.8695, P/B 2.34678, ROE 0.179115
- `17:00:53`    WMT (twelve months to 2026-07-31, filed 2026-08-28): P/E 46.1413, P/S 1.37307, P/B 10.2848, ROE 0.227424 | FMP's: P/E 48.9046, P/S 1.36835, P/B 10.1394, ROE 0.212819
- `17:00:53`    beside FMP, priceToEarningsRatioTTM    n 147: within 2%  75, 5% 106, 10% 122; median   1.9% apart
- `17:00:53`    beside FMP, priceToSalesRatioTTM       n 143: within 2%  88, 5% 117, 10% 125; median   1.6% apart
- `17:00:53`    beside FMP, priceToBookRatioTTM        n 147: within 2%  75, 5% 122, 10% 136; median   1.9% apart
- `17:00:53`    beside FMP, returnOnEquityTTM          n 145: within 2% 116, 5% 125, 10% 130; median   0.0% apart
- `17:00:53`    beside FMP, returnOnAssetsTTM          n 145: within 2% 121, 5% 126, 10% 131; median   0.0% apart
- `17:00:53`    beside FMP, netProfitMarginTTM         n 141: within 2% 111, 5% 120, 10% 126; median   0.0% apart
- `17:00:53`    beside FMP, currentRatioTTM            n 112: within 2% 103, 5% 105, 10% 106; median   0.0% apart
- `17:00:53`    beside FMP, debtToEquityRatioTTM       n 112: within 2%  61, 5%  71, 10%  84; median   1.0% apart
- `17:00:53`    beside FMP, evToEBITDATTM              n 126: within 2%  30, 5%  49, 10%  67; median   9.3% apart
- `17:00:53`    beside FMP, freeCashFlowYieldTTM       n 123: within 2%  61, 5%  86, 10% 101; median   2.0% apart
- `17:00:53`    beside FMP, marketCap                  n 147: within 2% 104, 5% 135, 10% 140; median   1.2% apart
- `17:00:53` ✅ 147 tickers were laid beside FMP's own ratios (300 requests, 0 not answered); the core ratios are within 10% on at least six in ten: {'priceToEarningsRatioTTM': '122/147', 'priceToSalesRatioTTM': '125/143', 'priceToBookRatioTTM': '136/147', 'returnOnAssetsTTM': '131/145', 'netProfitMarginTTM': '126/141'}
- `17:00:54` ✅ 1080 copies under data/xbrl-raw/ were refreshed in this run (1080 filers sent new facts)
- `17:00:54` ✅ a stranger asking the bucket for latest.json.gz is refused (HTTP 403)
- `17:00:54` ✅ a stranger asking the bucket for manifest.json is refused (HTTP 403)
- `17:00:55` ✅ a stranger asking the bucket for fundamentals.json.gz is refused (HTTP 403)
- `17:00:55` ✅ a stranger asking the bucket for _state.json.gz is refused (HTTP 403)
## The run's own account

- `17:00:56` ✅ no error, timeout or memory failure in its log: []
