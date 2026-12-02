# 7164 - the ratios worked out from SEC filings, beside FMP's (read-only), 2026-12-02T15:32+00:00

**Status:** success  
**Duration:** 68.5s  
**Finished:** 2026-12-02T15:33:32+00:00  

## Log
- `15:33:32` companies measured: 45 of 45; not read: []
- `15:33:32` FMP's fields seen: ratios-ttm ['priceToBookRatioTTM', 'priceToEarningsRatioTTM', 'priceToSalesRatioTTM']; errors []
- `15:33:32` P/E: both give one for 33 companies: within 2% on 15, 5% on 19, 10% on 26; median 3.5% apart | neither gives one (a loss, or no figure): 9 | only FMP: ['XOM', 'CEPO', 'TECK']
- `15:33:32`    the furthest apart (ticker, ours, FMP's): [('CVX', 20.56, 15.88), ('NVDA', 19.81, 16.07), ('MRK', 113.73, 146.43), ('GWW', 36.51, 31.75), ('CSCO', 30.53, 26.7), ('CZNC', 15.49, 13.69)]
- `15:33:32` P/S: both give one for 37 companies: within 2% on 21, 5% on 30, 10% on 33; median 1.7% apart | neither gives one (a loss, or no figure): 3 | only FMP: ['XOM', 'CZNC', 'TECK', 'GRDX']
- `15:33:32`    the furthest apart (ticker, ours, FMP's): [('JPM', 4.69, 2.88), ('NCEW', 1.23, 1.7), ('NVDA', 12.49, 10.01), ('ATLX', 353.49, 410.57), ('CAPS', 0.02, 0.02), ('CSCO', 6.33, 5.96)]
- `15:33:32` P/B: both give one for 40 companies: within 2% on 14, 5% on 25, 10% on 30; median 3.2% apart | neither gives one (a loss, or no figure): 3 | only FMP: ['CEPO', 'TECK']
- `15:33:32`    the furthest apart (ticker, ours, FMP's): [('CAPS', 0.11, 0.05), ('ZURA', 0.53, 0.75), ('GOVX', 0.74, 1.0), ('TSLA', 18.79, 15.39), ('NVDA', 16.52, 13.59), ('GRCE', 0.85, 0.71)]
- `15:33:32` ROE: both give one for 29 companies: within 2% on 5, 5% on 12, 10% on 20; median 6.7% apart | neither gives one (a loss, or no figure): 3 | only FMP: ['XOM', 'CEPO', 'TECK']
- `15:33:32`    the furthest apart (ticker, ours, FMP's): [('MRK', 0.08, 0.05), ('ORCL', 0.28, 0.43), ('CZNC', 0.07, 0.1), ('ALX', 0.84, 1.17), ('CRM', 0.25, 0.2), ('CVX', 0.11, 0.14)]
- `15:33:32`    AAPL: ours {'pe': 39.108, 'ps': 10.658, 'pb': 45.53, 'roe': 1.179} (twelve months to 2026-09-26, equity of 2026-09-26) | FMP {'pe': 38.984, 'ps': 10.66, 'pb': 45.657, 'roe': 1.276}
- `15:33:32`    MSFT: ours {'pe': 25.441, 'ps': 10.443, 'pb': 7.69, 'roe': 0.303} (twelve months to 2026-09-30, equity of 2026-09-30) | FMP {'pe': 24.589, 'ps': 10.12, 'pb': 7.451, 'roe': 0.332}
- `15:33:32`    NVDA: ours {'pe': 19.807, 'ps': 12.487, 'pb': 16.521, 'roe': 0.842} (twelve months to 2026-07-26, equity of 2026-07-26) | FMP {'pe': 16.075, 'ps': 10.011, 'pb': 13.587, 'roe': 1.067}
- `15:33:32`    AMZN: ours {'pe': 21.117, 'ps': 3.659, 'pb': 5.145, 'roe': 0.245} (twelve months to 2026-06-30, equity of 2026-06-30) | FMP {'pe': 20.896, 'ps': 3.553, 'pb': 4.611, 'roe': 0.267}
- `15:33:32`    JPM: ours {'pe': 13.52, 'ps': 4.691, 'pb': 2.299, 'roe': 0.177} (twelve months to 2026-09-30, equity of 2026-09-30) | FMP {'pe': 13.702, 'ps': 2.878, 'pb': 2.354, 'roe': 0.179}
- `15:33:32`    XOM: ours {'pe': None, 'ps': None, 'pb': 2.488, 'roe': None} (twelve months to None, equity of 2026-09-30) | FMP {'pe': 16.93, 'ps': 1.731, 'pb': 2.566, 'roe': 0.156}
- `15:33:32`    KO: ours {'pe': 30.17, 'ps': 8.374, 'pb': 12.271, 'roe': 0.407} (twelve months to 2026-04-03, equity of 2026-04-03) | FMP {'pe': 27.994, 'ps': 8.02, 'pb': 10.959, 'roe': 0.42}
- `15:33:32`    PG: ours {'pe': 25.905, 'ps': 4.534, 'pb': 7.205, 'roe': 0.29} (twelve months to 2026-09-30, equity of 2026-09-30) | FMP {'pe': 25.612, 'ps': 4.564, 'pb': 7.564, 'roe': 0.295}
- `15:33:32`    JNJ: ours {'pe': 41.179, 'ps': 6.567, 'pb': 8.001, 'roe': 0.197} (twelve months to 2026-09-27, equity of 2026-09-27) | FMP {'pe': 40.873, 'ps': 6.533, 'pb': 8.093, 'roe': 0.196}
- `15:33:32`    WMT: ours {'pe': 46.141, 'ps': 1.387, 'pb': 10.285, 'roe': 0.225} (twelve months to 2026-07-31, equity of 2026-07-31) | FMP {'pe': 49.031, 'ps': 1.372, 'pb': 10.165, 'roe': 0.213}
- `15:33:32` ✅ measured
