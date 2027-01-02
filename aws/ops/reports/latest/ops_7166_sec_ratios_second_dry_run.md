# 7166 - the ratios from SEC filings: second dry run (nothing written), 2026-12-02T16:19+00:00

**Status:** failure  
**Duration:** 71.6s  
**Finished:** 2026-12-02T16:20:26+00:00  

## Log
## 1. the dry run on 160 companies, FMP beside

- `16:20:12` in 57 s; filings {"files": 158, "changed_since_last_looked": 158, "read": 158, "unreadable": 0, "nothing_usable": 35, "left_for_the_next_run": 0}; ratios {"tickers": 110, "with_a_market_value": 110, "figures_marked_old": 2, "left_out": {"not a 10-K or 10-Q filer": 15}}; FMP {"tickers_asked": 110, "fmp_requests": 220, "not_answered": 0, "tickers_in_the_score": 110}
- `16:20:12` ✅ ratios for 110 US filers of 160 companies asked; left out: {'not a 10-K or 10-Q filer': 15}
- `16:20:12` the twelve months end in: {'2025-12': 1, '2026-04': 1, '2026-06': 42, '2026-07': 6, '2026-08': 8, '2026-09': 50, '2026-10': 2}; forms {'10-K': 6, '10-Q': 104}
- `16:20:12`    priceToEarningsRatioTTM      both give it for 110: within 2%  39, 5%  59, 10%  71; median   4.0% apart
- `16:20:12`    priceToSalesRatioTTM         both give it for  99: within 2%  46, 5%  71, 10%  78; median   2.4% apart
- `16:20:12`    priceToBookRatioTTM          both give it for 110: within 2%  44, 5%  68, 10%  85; median   3.3% apart
- `16:20:12`    returnOnEquityTTM            both give it for 110: within 2%  14, 5%  31, 10%  57; median   9.9% apart
- `16:20:12`    returnOnAssetsTTM            both give it for 110: within 2%  62, 5%  71, 10%  77; median   0.8% apart
- `16:20:12`    evToEBITDATTM                both give it for 100: within 2%  21, 5%  34, 10%  46; median  12.2% apart
- `16:20:12`    debtToEquityRatioTTM         both give it for  80: within 2%  29, 5%  35, 10%  43; median   8.3% apart
- `16:20:12`    enterpriseValueTTM           both give it for 110: within 2%  49, 5%  68, 10%  80; median   2.7% apart
- `16:20:12`    marketCap                    both give it for 110: within 2%  75, 5%  99, 10% 101; median   1.3% apart
- `16:20:12`    grossProfitMarginTTM         both give it for  62: within 2%  47, 5%  51, 10%  53; median   0.3% apart
- `16:20:12`    operatingProfitMarginTTM     both give it for  75: within 2%  45, 5%  52, 10%  56; median   0.7% apart
- `16:20:12`    netProfitMarginTTM           both give it for  99: within 2%  49, 5%  59, 10%  69; median   2.0% apart
- `16:20:12`    currentRatioTTM              both give it for  89: within 2%  51, 5%  67, 10%  75; median   0.0% apart
- `16:20:12`    quickRatioTTM                both give it for  89: within 2%  53, 5%  65, 10%  72; median   0.0% apart
- `16:20:12`    freeCashFlowYieldTTM         both give it for  89: within 2%  25, 5%  44, 10%  53; median   5.1% apart
- `16:20:12`    dividendYieldTTM             both give it for  64: within 2%  24, 5%  43, 10%  48; median   3.2% apart
- `16:20:12`    interestCoverageRatioTTM     both give it for  54: within 2%  21, 5%  24, 10%  25; median  12.2% apart
- `16:20:12`    netDebtToEBITDATTM           both give it for  77: within 2%  10, 5%  19, 10%  28; median  22.7% apart
- `16:20:12` only the 60 companies whose copy holds their newest quarter (twelve months to 2026-08 or later):
- `16:20:12`    priceToEarningsRatioTTM      n  60: within 2%  33, 5%  46, 10%  51; median   1.9%
- `16:20:12`    priceToSalesRatioTTM         n  55: within 2%  33, 5%  46, 10%  47; median   1.6%
- `16:20:12`    priceToBookRatioTTM          n  60: within 2%  31, 5%  48, 10%  55; median   1.8%
- `16:20:12`    returnOnEquityTTM            n  60: within 2%  13, 5%  24, 10%  39; median   7.6%
- `16:20:12`    returnOnAssetsTTM            n  60: within 2%  56, 5%  58, 10%  58; median   0.0%
- `16:20:12`    evToEBITDATTM                n  55: within 2%  13, 5%  22, 10%  27; median  10.5%
- `16:20:12`    debtToEquityRatioTTM         n  44: within 2%  26, 5%  28, 10%  31; median   0.1%
- `16:20:12`    enterpriseValueTTM           n  60: within 2%  30, 5%  43, 10%  47; median   2.0%
- `16:20:12`    marketCap                    n  60: within 2%  39, 5%  55, 10%  55; median   1.5%
- `16:20:12`    grossProfitMarginTTM         n  35: within 2%  29, 5%  30, 10%  30; median   0.0%
- `16:20:12`    operatingProfitMarginTTM     n  42: within 2%  35, 5%  37, 10%  37; median   0.0%
- `16:20:12`    netProfitMarginTTM           n  55: within 2%  45, 5%  46, 10%  47; median   0.0%
- `16:20:12`    currentRatioTTM              n  50: within 2%  48, 5%  49, 10%  49; median   0.0%
- `16:20:12`    quickRatioTTM                n  50: within 2%  45, 5%  47, 10%  47; median   0.0%
- `16:20:12`    freeCashFlowYieldTTM         n  48: within 2%  23, 5%  40, 10%  41; median   2.1%
- `16:20:12`    dividendYieldTTM             n  38: within 2%  13, 5%  26, 10%  30; median   3.6%
- `16:20:12`    interestCoverageRatioTTM     n  28: within 2%  19, 5%  20, 10%  20; median   0.0%
- `16:20:12`    netDebtToEBITDATTM           n  43: within 2%   7, 5%  15, 10%  20; median  10.3%
- `16:20:12`    priceToEarningsRatioTTM furthest apart among those (ticker, ours, FMP's): [('GPGI', 179.778, -120.462), ('PRTS', 1.62963, -2.30399), ('USAR', -4.23837, -11.4618), ('APH', 21.1108, 34.3361), ('AVR', -3.875, -2.92857), ('PANW', 795.14, 627.984)]
- `16:20:12`    priceToSalesRatioTTM furthest apart among those (ticker, ours, FMP's): [('USAR', 169.27, 65.113), ('PFSI', 1.52243, 0.679612), ('GS', 3.51354, 1.98836), ('BAC', 2.79672, 1.73749), ('JPM', 4.23676, 2.87637), ('WFC', 2.80432, 1.91048)]
- `16:20:12`    debtToEquityRatioTTM furthest apart among those (ticker, ours, FMP's): [('HD', 3.95144, 1.8012), ('USAR', 0.13938, 0.0641533), ('JPM', 0.191582, 3.31632), ('RC', 0.889585, 3.60377), ('MSFT', 0.12157, 0.284651), ('PFSI', 1.50232, 3.49943)]
- `16:20:12`    evToEBITDATTM furthest apart among those (ticker, ours, FMP's): [('USAR', -19.6674, -1.12162), ('WS', 86.5963, 19.1401), ('NPWR', -0.510891, 0.211195), ('GPGI', -56.0635, -20.1084), ('SER', -0.755967, -0.297689), ('WSC', 28.8554, 13.5654)]
- `16:20:12`    freeCashFlowYieldTTM furthest apart among those (ticker, ours, FMP's): [('USAR', -0.169207, -0.438594), ('NPWR', -0.626692, -1.60229), ('WSC', 0.197016, 0.136664), ('SER', -0.572989, -0.968654), ('HOFT', 0.127665, 0.160543), ('PRME', -0.154225, -0.183279)]
- `16:20:12`    grossProfitMarginTTM furthest apart among those (ticker, ours, FMP's): [('UNH', 0.883057, 0.228131), ('AVR', 0.758148, 0.392796), ('SEIC', 0.359261, 0.761288), ('USAR', -1.30933, -1.65318), ('PRTS', 0.330767, 0.290812), ('WSC', 0.507833, 0.497395)]
- `16:20:12`    returnOnEquityTTM    net income / equity at the end (as built)            n  60: within 2%  13, 5%  24, 10%  39; median   7.6%
- `16:20:12`    returnOnEquityTTM    net income / average of 2 quarter-ends               n  60: within 2%  20, 5%  30, 10%  46; median   5.6%
- `16:20:12`    returnOnEquityTTM    net income / average of 4 quarter-ends               n  60: within 2%  52, 5%  54, 10%  56; median   0.0%
- `16:20:12`    returnOnEquityTTM    net income / average of 5 quarter-ends               n  59: within 2%  24, 5%  42, 10%  50; median   3.2%
- `16:20:12`    returnOnEquityTTM    net income / average of the end and a year before    n  60: within 2%  20, 5%  34, 10%  47; median   3.8%
- `16:20:12`    AAPL equity by quarter-end: [['2026-09-26', 112093000000.0], ['2026-06-27', 107520000000.0], ['2026-03-28', 106491000000.0], ['2025-12-27', 88190000000.0], ['2025-09-27', 73733000000.0], ['2025-06-28', 65830000000.0]]; return on equity ours 1.17915, FMP's [1.17915, 1.27615]
- `16:20:12`    MSFT equity by quarter-end: [['2026-09-30', 470509000000.0], ['2026-06-30', 442387000000.0], ['2026-03-31', 414367000000.0], ['2025-12-31', 390875000000.0], ['2025-09-30', 363076000000.0], ['2025-06-30', 343479000000.0]]; return on equity ours 0.303142, FMP's [0.303142, 0.332059]
## 2. a company that gave no figures

- `16:20:12` XOM: figures {}
- `16:20:12`    NetIncomeLoss [USD]: 8 periods; the newest: [('2025-04-01', '2025-06-30', '10-Q', '2026-08-03'), ('2025-01-01', '2025-09-30', '10-Q', '2026-11-02'), ('2025-07-01', '2025-09-30', '10-Q', '2026-11-02'), ('2026-01-01', '2026-06-30', '10-Q', '2026-08-03'), ('2026-04-01', '2026-06-30', '10-Q', '2026-08-03'), ('2026-01-01', '2026-09-30', '10-Q', '2026-11-02'), ('2026-07-01', '2026-09-30', '10-Q', '2026-11-02')]
- `16:20:12`    Revenues [USD]: 8 periods; the newest: [('2025-04-01', '2025-06-30', '10-Q', '2026-08-03'), ('2025-01-01', '2025-09-30', '10-Q', '2026-11-02'), ('2025-07-01', '2025-09-30', '10-Q', '2026-11-02'), ('2026-01-01', '2026-06-30', '10-Q', '2026-08-03'), ('2026-04-01', '2026-06-30', '10-Q', '2026-08-03'), ('2026-01-01', '2026-09-30', '10-Q', '2026-11-02'), ('2026-07-01', '2026-09-30', '10-Q', '2026-11-02')]
- `16:20:12`    EarningsPerShareDiluted [USD/shares]: 8 periods; the newest: [('2025-04-01', '2025-06-30', '10-Q', '2026-08-03'), ('2025-01-01', '2025-09-30', '10-Q', '2026-11-02'), ('2025-07-01', '2025-09-30', '10-Q', '2026-11-02'), ('2026-01-01', '2026-06-30', '10-Q', '2026-08-03'), ('2026-04-01', '2026-06-30', '10-Q', '2026-08-03'), ('2026-01-01', '2026-09-30', '10-Q', '2026-11-02'), ('2026-07-01', '2026-09-30', '10-Q', '2026-11-02')]
- `16:20:12`    net income: tag NetIncomeLoss, 8 periods kept, full years [], the twelve months (None, None)
- `16:20:12` JPM: figures {"through": "2026-09-30", "filed": "2026-11-03", "form": "10-Q", "flows": {"revenue": 203153000000.0, "pretax_income": 85289000000.0, "income_tax": 19310000000.0, "net_income": 65931000000.0, "interest_expense": 98771000000.0, "depreciation": 9896000000.0, "operating_cash_flow": -84159000000.0, "dividends_paid": 17455000000.0, "eps_diluted": 23.839999999999996}}
- `16:20:12`    NetIncomeLoss [USD]: 245 periods; the newest: [('2025-01-01', '2025-12-31', '10-K', '2026-02-13'), ('2025-01-01', '2025-12-31', 'DEF 14A', '2026-04-06'), ('2026-01-01', '2026-03-31', '10-Q', '2026-05-01'), ('2026-01-01', '2026-06-30', '10-Q', '2026-08-06'), ('2026-04-01', '2026-06-30', '10-Q', '2026-08-06'), ('2026-01-01', '2026-09-30', '10-Q', '2026-11-03'), ('2026-07-01', '2026-09-30', '10-Q', '2026-11-03')]
- `16:20:12`    Revenues [USD]: 120 periods; the newest: [('2022-01-01', '2022-12-31', '10-K', '2025-02-14'), ('2023-01-01', '2023-12-31', '10-K', '2024-02-16'), ('2023-01-01', '2023-12-31', '10-K', '2025-02-14'), ('2023-01-01', '2023-12-31', '10-K', '2026-02-13'), ('2024-01-01', '2024-12-31', '10-K', '2025-02-14'), ('2024-01-01', '2024-12-31', '10-K', '2026-02-13'), ('2025-01-01', '2025-12-31', '10-K', '2026-02-13')]
- `16:20:12`    EarningsPerShareDiluted [USD/shares]: 240 periods; the newest: [('2025-07-01', '2025-09-30', '10-Q', '2026-11-03'), ('2025-01-01', '2025-12-31', '10-K', '2026-02-13'), ('2026-01-01', '2026-03-31', '10-Q', '2026-05-01'), ('2026-01-01', '2026-06-30', '10-Q', '2026-08-06'), ('2026-04-01', '2026-06-30', '10-Q', '2026-08-06'), ('2026-01-01', '2026-09-30', '10-Q', '2026-11-03'), ('2026-07-01', '2026-09-30', '10-Q', '2026-11-03')]
- `16:20:12`    net income: tag NetIncomeLoss, 14 periods kept, full years [('2024-01-01', '2024-12-31'), ('2025-01-01', '2025-12-31')], the twelve months (65931000000.0, '2026-09-30')
## 3. step 0 on its own: who filed, and their facts fresh from the SEC (25 filers; no copy put back)

- `16:20:23` in 11 s: {"index_days_read": [["2026-10-13", 200], ["2026-10-14", 200], ["2026-10-15", 200], ["2026-10-16", 200], ["2026-10-17", 403]], "filers_due": 36, "new_facts": 25, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 0}
- `16:20:23` ✗ the SEC's daily index was read for 4 days with filings (of 5 days asked); 36 of our filers filed a 10-K or 10-Q in them
- `16:20:23` ✅ of 25 filers asked: 25 sent new facts, 0 unchanged since the copy, 0 not fetched
- `16:20:26` their twelve months (ticker, as the copy has it, fresh from the SEC, form): [('ACN', '2026-08-31', '2026-08-31', '10-K'), ('MRSH', '2026-09-30', '2026-09-30', '10-Q'), ('TRV', '2026-09-30', '2026-09-30', '10-Q'), ('DPZ', '2026-09-06', '2026-09-06', '10-Q'), ('CMC', '2026-08-31', '2026-08-31', 'DEF 14A'), ('AZZ', '2026-08-31', '2026-08-31', '10-Q'), ('WS', '2026-08-31', '2026-08-31', '10-Q'), ('CHRN', '2026-08-31', '2026-08-31', '10-Q'), ('NRIX', '2026-08-31', '2026-08-31', '10-Q'), ('WINA', '2026-09-26', '2026-09-26', '10-Q'), ('PKE', '2026-08-30', '2026-08-30', '10-Q'), ('NGEN', None, None, None)]
- `16:20:26`    moved forward: 0 of 12
- `16:20:26` ✗ 1 check(s) failed
