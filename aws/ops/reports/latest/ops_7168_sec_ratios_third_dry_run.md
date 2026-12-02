# 7168 - the ratios from SEC filings: third dry run (nothing written), 2026-12-02T16:27+00:00

**Status:** success  
**Duration:** 136.2s  
**Finished:** 2026-12-02T16:29:19+00:00  

## Log
## 1. step 0: who filed in the last fifty days, and 30 filers' facts fresh from the SEC

- `16:28:42` in 99 s: {"index_days_asked": 36, "with_a_file": 34, "other_answers": [403], "read_through": "2026-12-01", "filers_due": 4236, "new_facts": 30, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 0}
- `16:28:42` ✅ the daily index: 36 weekdays asked, 34 with a file, other answers [403], read through 2026-12-01; 4236 of our filers filed a 10-K or 10-Q in them
- `16:28:42` ✅ of 30 filers asked: 30 sent facts, 0 unchanged since the copy, 0 not fetched
- `16:28:44` their twelve months (ticker, as the copy has it, fresh from the SEC): [('AAPL', '2026-09-26', '2026-09-26'), ('GOOG', '2026-06-30', '2026-09-30'), ('MSFT', '2026-09-30', '2026-09-30'), ('AMZN', '2026-06-30', '2026-09-30'), ('SPCX', None, None), ('TSLA', '2026-09-30', '2026-09-30'), ('META', '2026-09-30', '2026-09-30'), ('LLY', '2026-06-30', '2026-09-30'), ('BRK-A', '2026-06-30', '2026-09-30'), ('WMT', '2026-07-31', '2026-10-31'), ('AMJB', '2026-09-30', '2026-09-30'), ('V', '2026-09-30', '2026-09-30')]
- `16:28:44`    moved forward: 5 of 12 shown
## 2. the 70 largest US filers, FMP beside

- `16:29:19` ratios {"tickers": 83, "with_a_market_value": 83, "figures_marked_old": 4, "left_out": {}}; FMP {"tickers_asked": 70, "fmp_requests": 140, "not_answered": 0, "tickers_in_the_score": 70}
- `16:29:19` the twelve months end in: {'2025-12': 1, '2026-03': 1, '2026-04': 1, '2026-06': 21, '2026-07': 6, '2026-08': 4, '2026-09': 34, '2026-10': 2}
- `16:29:19` all 70 laid beside FMP:
- `16:29:19`    priceToEarningsRatioTTM      n  70: within 2%  27, 5%  45, 10%  52; median   3.1%
- `16:29:19`    priceToSalesRatioTTM         n  70: within 2%  36, 5%  56, 10%  62; median   2.0%
- `16:29:19`    priceToBookRatioTTM          n  70: within 2%  28, 5%  47, 10%  59; median   2.8%
- `16:29:19`    returnOnEquityTTM            n  70: within 2%  38, 5%  47, 10%  54; median   0.4%
- `16:29:19`    returnOnAssetsTTM            n  70: within 2%  44, 5%  51, 10%  55; median   0.2%
- `16:29:19`    evToEBITDATTM                n  67: within 2%  20, 5%  26, 10%  34; median   9.8%
- `16:29:19`    debtToEquityRatioTTM         n  61: within 2%  20, 5%  24, 10%  32; median  10.0%
- `16:29:19`    enterpriseValueTTM           n  70: within 2%  35, 5%  54, 10%  59; median   2.0%
- `16:29:19`    marketCap                    n  70: within 2%  47, 5%  68, 10%  70; median   1.5%
- `16:29:19`    grossProfitMarginTTM         n  47: within 2%  41, 5%  44, 10%  45; median   0.1%
- `16:29:19`    operatingProfitMarginTTM     n  53: within 2%  37, 5%  39, 10%  46; median   0.5%
- `16:29:19`    netProfitMarginTTM           n  70: within 2%  42, 5%  51, 10%  58; median   0.5%
- `16:29:19`    currentRatioTTM              n  59: within 2%  36, 5%  50, 10%  55; median   0.0%
- `16:29:19`    quickRatioTTM                n  59: within 2%  39, 5%  49, 10%  54; median   0.0%
- `16:29:19`    freeCashFlowYieldTTM         n  63: within 2%  23, 5%  36, 10%  44; median   3.2%
- `16:29:19`    dividendYieldTTM             n  51: within 2%  26, 5%  35, 10%  41; median   2.0%
- `16:29:19`    interestCoverageRatioTTM     n  40: within 2%  19, 5%  21, 10%  22; median   4.5%
- `16:29:19`    netDebtToEBITDATTM           n  58: within 2%   9, 5%  17, 10%  22; median  21.3%
- `16:29:19` the 40 whose copy holds their newest quarter:
- `16:29:19`    priceToEarningsRatioTTM      n  40: within 2%  21, 5%  36, 10%  38; median   1.8%
- `16:29:19`    priceToSalesRatioTTM         n  40: within 2%  27, 5%  38, 10%  38; median   1.6%
- `16:29:19`    priceToBookRatioTTM          n  40: within 2%  20, 5%  35, 10%  39; median   2.3%
- `16:29:19`    returnOnEquityTTM            n  40: within 2%  37, 5%  38, 10%  40; median   0.0%
- `16:29:19`    returnOnAssetsTTM            n  40: within 2%  39, 5%  40, 10%  40; median   0.0%
- `16:29:19`    evToEBITDATTM                n  39: within 2%  13, 5%  19, 10%  21; median   5.8%
- `16:29:19`    debtToEquityRatioTTM         n  35: within 2%  17, 5%  20, 10%  23; median   2.5%
- `16:29:19`    enterpriseValueTTM           n  40: within 2%  22, 5%  33, 10%  34; median   1.7%
- `16:29:19`    marketCap                    n  40: within 2%  29, 5%  40, 10%  40; median   1.4%
- `16:29:19`    grossProfitMarginTTM         n  27: within 2%  26, 5%  26, 10%  26; median   0.0%
- `16:29:19`    operatingProfitMarginTTM     n  30: within 2%  29, 5%  29, 10%  30; median   0.0%
- `16:29:19`    netProfitMarginTTM           n  40: within 2%  37, 5%  38, 10%  38; median   0.0%
- `16:29:19`    currentRatioTTM              n  34: within 2%  34, 5%  34, 10%  34; median   0.0%
- `16:29:19`    quickRatioTTM                n  34: within 2%  32, 5%  33, 10%  33; median   0.0%
- `16:29:19`    freeCashFlowYieldTTM         n  36: within 2%  21, 5%  33, 10%  35; median   1.7%
- `16:29:19`    dividendYieldTTM             n  31: within 2%  15, 5%  22, 10%  27; median   2.1%
- `16:29:19`    interestCoverageRatioTTM     n  22: within 2%  17, 5%  18, 10%  18; median   0.0%
- `16:29:19`    netDebtToEBITDATTM           n  34: within 2%   7, 5%  14, 10%  17; median  13.4%
- `16:29:19` ✅ where the filing is current, the core ratios are within 5% of FMP's on at least seven companies in ten: {'priceToEarningsRatioTTM': '36/40', 'priceToSalesRatioTTM': '38/40', 'priceToBookRatioTTM': '35/40', 'returnOnEquityTTM': '38/40', 'returnOnAssetsTTM': '40/40', 'netProfitMarginTTM': '38/40', 'currentRatioTTM': '34/34'}
- `16:29:19`    priceToEarningsRatioTTM furthest apart among the current ones (ticker, ours, FMP's): [('APH', 21.1108, 34.2282), ('PANW', 795.14, 625.218), ('TSLA', 466.44, 426.44), ('PLTR', 127.148, 118.563), ('LRCX', 30.8703, 29.4978), ('AVGO', 43.6046, 41.8394)]
- `16:29:19`    priceToSalesRatioTTM furthest apart among the current ones (ticker, ours, FMP's): [('JPM', 4.23676, 2.87751), ('GS', 1.74214, 1.9879), ('LRCX', 9.90332, 9.51941), ('PLTR', 59.6898, 57.4128), ('KLAC', 13.7125, 13.2714), ('TMO', 5.29713, 5.47217)]
- `16:29:19`    returnOnEquityTTM furthest apart among the current ones (ticker, ours, FMP's): [('HD', 1.02685, 0.933559), ('UNH', 0.153979, 0.163528), ('WELL', 0.0386446, 0.0368496), ('RTX', 0.125816, 0.127688), ('VZ', 0.155327, 0.157251), ('BAC', 0.107303, 0.106907)]
- `16:29:19`    debtToEquityRatioTTM furthest apart among the current ones (ticker, ours, FMP's): [('HD', 3.95144, 1.8012), ('JPM', 0.191582, 3.31632), ('TMUS', 0.662404, 2.09636), ('MSFT', 0.12157, 0.284651), ('WFC', 1.25764, 2.5123), ('MU', 0.0546763, 0.0374265)]
- `16:29:19` ✅ the third dry run is clean: nothing was written
