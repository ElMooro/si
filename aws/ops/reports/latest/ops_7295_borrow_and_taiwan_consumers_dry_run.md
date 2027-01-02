# ops 7295 - the two banks in five engines, dry run from the checkout, 2026-12-07 07:17 UTC

**Status:** success  
**Duration:** 11.6s  
**Finished:** 2026-12-07T07:17:40+00:00  

## Data

| failed |
|---|
| 0 |

## Log
- `07:17:29` ✅ the borrow reader reads the bank's table: day 2026-12-04, 19212 tickers, 3 days old (None)
- `07:17:29` ✅ the Taiwan reader reads the reading: month 2026-10, made 2026-12-07T05:11 (None)
## A - Fails to deliver desk, its handler in dry mode

- `07:17:39` ✅ nothing was written
- `07:17:39` ✅ version 1.4.0; borrow block ok=True (None); as of 2026-11-13, 14058 rows, desk 312,212 bytes, 10.1 s
- `07:17:39` borrow block: {"reader": "borrow_read 1.0.0", "bank": "justhodl-borrow-bank", "ok": true, "why": null, "day": "2026-12-04", "file_time_new_york": "2026-12-06 23:28:13", "tickers_in_the_bank": 19212, "sessions_held": 1, "market_fee_median": 1.22, "dear_from_pct": 10.0, "very_dear_from_pct": 50.0, "scarce_under_shares": 10000, "tickers_shown": 659, "failing_threshold_shares": 1491, "with_a_reading": 1380, "fee_median": 3.595, "dear": 406, "very_dear": 120, "over_100": 73, "dear_usd": 998971868.17, "dear_listed": 400, "board_rows": 400}
- `07:17:39` ✅ 1380 of 1491 balances of 10,000 shares or more have a reading; 406 cost 10% a year or more (120 of them 50%+, 73 over 100%); the middle one 3.595%; market middle 1.22%
- `07:17:39` ✅ the document carries a reading for 659 tickers of 19212 in the bank: an excerpt (cap 800)
- `07:17:39` ✅ the dear-to-borrow board lists 400 of 406
- `07:17:39` rows with a reading, by board: {'largest_usd': 57, 'largest_stocks_usd': 60, 'largest_funds_usd': 57, 'largest_of_shares_out': 55, 'largest_days_of_volume': 48, 'rises_usd': 58, 'new_on_the_list': 59, 'threshold_like': 13, 'standing': 51, 'cleared': 60, 'dear_to_borrow': 400}
- `07:17:39`    dear_to_borrow (symbol, fee %, shares on offer, capped, 5-session change, dollars, shares):
- `07:17:39`       ['CHSN', 4438.4777, 1000, 0, None, 10714.8, 17858]
- `07:17:39`       ['GDHG', 2244.2478, 91, 0, None, 9300.0, 10000]
- `07:17:39`       ['CLRO', 998.5543, 35000, 0, None, 140870.4, 40480]
- `07:17:39`       ['RZAI', 952.3426, 40000, 0, None, 80305.19, 37007]
- `07:17:39`       ['MEDS', 942.6967, 250000, 0, None, 17968.11, 20653]
- `07:17:39`       ['GP', 899.4914, 85000, 0, None, 1372219.98, 1115626]
- `07:17:39`       ['RAYA', 793.0262, 85000, 0, None, 7603.68, 15841]
- `07:17:39`       ['ZNB', 752.8381, 300000, 0, None, 8501.36, 12502]
- `07:17:39`       ['IMC', 724.5223, 7000, 0, None, 177286.34, 22078]
- `07:17:39`       ['LICN', 681.548, 1000, 0, None, 272084.08, 6802102]
- `07:17:39`       ['POAS', 636.8492, 25000, 0, None, 1319948.21, 438521]
- `07:17:39`       ['RETO', 588.8385, 15000, 0, None, 222525.76, 28676]
- `07:17:39`    largest_usd (symbol, fee %, shares on offer, capped, 5-session change, dollars, shares):
- `07:17:39`       ['SOXL', 1.4586, 5600000, 0, None, 537807462.26, 8207042]
- `07:17:39`       ['IDEQ', 6.7312, 300000, 0, None, 281618253.5, 8414050]
- `07:17:39`       ['FELC', 4.068, 200000, 0, None, 238762725.75, 5585093]
- `07:17:39`       ['CRWV', 0.3795, 3100000, 0, None, 181536576.0, 3207360]
- `07:17:39`       ['EMB', 1.5518, 1800000, 0, None, 160380161.06, 1755859]
- `07:17:39`       ['HYG', 0.3865, 8900000, 0, None, 149277075.66, 1939167]
- `07:17:39`       ['XTEN', 3.2322, 150000, 0, None, 146868188.74, 3413158]
- `07:17:39`       ['TQQQ', 0.7881, 10000000, 1, None, 111409015.44, 1860538]
- `07:17:39`       ['EWT', 0.6323, 300000, 0, None, 109548818.5, 1126466]
- `07:17:39`       ['SOXX', None, None, 0, None, 95103103.92, 613608]
- `07:17:39`       ['IBB', 1.6377, 350000, 0, None, 83872867.68, 392976]
- `07:17:39`       ['IREN', 0.4401, 8900000, 0, None, 80485847.16, 4131717]
- `07:17:39`    largest_stocks_usd (symbol, fee %, shares on offer, capped, 5-session change, dollars, shares):
- `07:17:39`       ['CRWV', 0.3795, 3100000, 0, None, 181536576.0, 3207360]
- `07:17:39`       ['IREN', 0.4401, 8900000, 0, None, 80485847.16, 4131717]
- `07:17:39`       ['MU', 0.25, 10000000, 1, None, 70989300.4, 88910]
- `07:17:39`       ['CBRS', 0.2985, 4400000, 0, None, 59850174.5, 612278]
- `07:17:39`       ['NVDA', 0.25, 10000000, 1, None, 50786500.67, 305593]
- `07:17:39`       ['AAPL', 0.25, 10000000, 1, None, 47680612.16, 134357]
- `07:17:39`       ['ABNB', 0.2782, 8600000, 0, None, 43532240.81, 240337]
- `07:17:39`       ['LOW', 0.4135, 4000000, 0, None, 40978966.14, 180159]
- `07:17:39`       ['PEP', 0.25, 6400000, 0, None, 40248483.72, 282922]
- `07:17:39`       ['MSTR', 0.4081, 10000000, 1, None, 40175872.37, 351157]
- `07:17:39`       ['XOM', 0.25, 10000000, 1, None, 35203373.66, 207347]
- `07:17:39`       ['HL', 0.4081, 9400000, 0, None, 33758158.35, 2528701]
- `07:17:39`    threshold_like (symbol, fee %, shares on offer, capped, 5-session change, dollars, shares):
- `07:17:39`       ['WORX', 104.3335, 200000, 0, None, 31750.0, 25000]
- `07:17:39`       ['YMT', 451.3155, 10000, 0, None, 450011.52, 1875048]
- `07:17:39`       ['OPTT', 39.5269, 600000, 0, None, 246332.04, 362253]
- `07:17:39`       ['UVIX', 73.2109, 5000, 0, None, 13086128.16, 380632]
- `07:17:39`       ['NVD', 15.2979, 1400000, 0, None, 7473996.8, 1167812]
- `07:17:39`       ['CHSN', 4438.4777, 1000, 0, None, 10714.8, 17858]
- `07:17:39`       ['OMH', 382.4572, 850000, 0, None, 998641.6, 197360]
- `07:17:39`       ['PARA', 69.4635, 7000, 0, None, 193183.5, 1931835]
- `07:17:39`       ['BBC', 24.2514, 2000, 0, None, 699169.98, 16207]
- `07:17:39`       ['MSFL', 14.2456, 5000, 0, None, 381118.54, 14317]
- `07:17:39`       ['AMZU', 8.843, 300000, 0, None, 7631457.75, 200775]
- `07:17:39`       ['STAK', 348.4753, 100000, 0, None, 458181.2, 301435]
- `07:17:39` ✅ the dear board is at 10% or more, dearest first
- `07:17:39` ✅ against the published desk (1.3.0): the same date and the same 7583 securities - the fails figures are untouched
## B - short book: the cost of each short

- `07:17:40` ✅ book of 0 rows (published v1.1.0): 0 matched; dear []; scarce []
- `07:17:40` ✅ the book's rows and scores are as published
## C - AI infrastructure stack: Taiwan's monthly sales beside the layers

- `07:17:40` ✅ stack of 12 layers (published v1.0.0): a reading on ['silicon', 'equipment', 'memory', 'foundry', 'networking', 'cooling', 'datacenter_buildout']
- `07:17:40` headline: Taiwan's hardware chain billed NT$4,420bn in 2026-10, +66.0% on the year (53 of 54 companies growing, growth quickening).
- `07:17:40`    silicon              Chip design: NT$98.5bn, +30.1% on the year, 7 companies; largest [('MediaTek', 5.77), ('Realtek', 55.15), ('Alchip', 515.81)]
- `07:17:40`    equipment            Chip equipment and test: NT$10.19bn, +111.6% on the year, 5 companies; largest [('Chroma ATE', 163.26), ('WinWay Technology', 62.62), ('Scientech', 25.55)]
- `07:17:40`    memory               Memory: NT$84.25bn, +348.5% on the year, 3 companies; largest [('Nanya Technology', 365.43), ('Winbond', 253.67), ('Macronix', 217.19)]
- `07:17:40`    foundry              Foundry+Packaging and test: NT$726.6bn, +55.4% on the year, 7 companies; largest [('TSMC', 59.71), ('ASE Technology', 47.13), ('UMC', 17.5)]
- `07:17:40`    networking           Networking and connectors: NT$59.71bn, +82.1% on the year, 3 companies; largest [('Accton Technology', 91.16), ('BizLink', 68.88), ('Lotes', 12.46)]
- `07:17:40`    cooling              Power and cooling: NT$123.29bn, +32.5% on the year, 5 companies; largest [('Delta Electronics', 30.12), ('Asia Vital Components', 34.35), ('Lite-On Technology', 32.01)]
- `07:17:40`    datacenter_buildout  Server makers+Server mechanics: NT$2329.72bn, +64.6% on the year, 8 companies; largest [('Hon Hai (Foxconn)', 49.33), ('Wistron', 117.56), ('Quanta Computer', 103.96)]
- `07:17:40` ✅ Taiwan filers among the stack's names carry their own month: [('ASX', {'month': '2026-10', 'revenue_twd_bn': 88.62, 'yoy': 47.13, 'mom': 0.55, 'yoy_3m': 46.11, 'quickening': 11.12, 'record': True}), ('UMC', {'month': '2026-11', 'revenue_twd_bn': 24.95, 'yoy': 17.5, 'mom': -0.98, 'yoy_3m': 20.88, 'quickening': -3.23, 'record': False}), ('TSM', {'month': '2026-10', 'revenue_twd_bn': 586.89, 'yoy': 59.71, 'mom': 14.66, 'yoy_3m': 56.02, 'quickening': 9.75, 'record': True})]
- `07:17:40` being filed: {"month": "2026-11", "filed": 254, "expected": 1990, "chain_filed": 13, "chain_yoy_so_far": 56.47, "note": "early filers only; the month is whole after the 10th of the next one"}
## D - APAC flows: the company-sales block and its bridges

- `07:17:40` ✅ the block: month 2026-10, chain {"month": "2026-10", "companies": 54, "revenue_twd_bn": 4420.5, "yoy": 65.95, "yoy_3m": 65.81, "quickening": 9.41, "growing_pct": 98.1, "growing": 53, "at_record": 27, "median_yoy": 65.12, "median_yoy_3_months_ago": 56.97, "trend": "quickening"}, 12 groups, 8 largest, US-listed ['ASX', 'TSM', 'UMC'], 7052 bytes
- `07:17:40`    Foundry                       4 companies  NT$  624.83bn    +57.5% on the year  three months   +54.3%  quickening
- `07:17:40`    Chip design                   7 companies  NT$    98.5bn    +30.1% on the year  three months   +34.0%  quickening
- `07:17:40`    Memory                        3 companies  NT$   84.25bn   +348.5% on the year  three months  +367.8%  quickening
- `07:17:40`    Packaging and test            3 companies  NT$  101.77bn    +44.1% on the year  three months   +43.2%  quickening
- `07:17:40`    Substrates and boards         8 companies  NT$   88.18bn    +99.6% on the year  three months   +87.5%  quickening
- `07:17:40`    Server makers                 6 companies  NT$ 2322.85bn    +64.5% on the year  three months   +67.8%  quickening
- `07:17:40`    PC and board makers           6 companies  NT$  480.68bn    +59.7% on the year  three months   +52.4%  quickening
- `07:17:40`    Power and cooling             5 companies  NT$  123.29bn    +32.5% on the year  three months   +30.6%  slowing
- `07:17:40`    Networking and connectors     3 companies  NT$   59.71bn    +82.1% on the year  three months   +64.5%  quickening
- `07:17:40`    Server mechanics              2 companies  NT$    6.87bn    +93.0% on the year  three months  +117.6%  slowing
- `07:17:40`    Chip equipment and test       5 companies  NT$   10.19bn   +111.6% on the year  three months  +118.6%  quickening
- `07:17:40`    Distribution                  2 companies  NT$  419.39bn    +99.5% on the year  three months   +95.0%  slowing
- `07:17:40` ✅ bridge 'Semiconductors (TW → US)': [('TSMC', '2026-10', 59.71), ('MediaTek', '2026-10', 5.77), ('UMC', '2026-11', 17.5), ('ASE Technology', '2026-10', 47.13)]
- `07:17:40` ✅ bridge 'AI Hardware / Foxconn build-out (TW → US)': [('Hon Hai (Foxconn)', '2026-11', 49.33), ('Quanta Computer', '2026-10', 103.96), ('Wistron', '2026-10', 117.56)]
- `07:17:40` ✅ bridge 'Memory / EV Battery (KR → US)': []
- `07:17:40` ✅ bridge 'Southbound → US-listed China (HK → US)': []
- `07:17:40` published apac-flows v1.1.0; its export-orders block today: {"export_orders_yoy_pct": null, "export_orders_read": null, "semiconductor_production_yoy_pct": null, "semiconductor_read": null, "semiconductor_inventory_yoy_pct": null, "as_of": null, "source": "Tai
## E - catalyst calendar: the Taiwan dates

- `07:17:40` ✅ 3 events
- `07:17:40`    2026-11-10  Taiwan hardware chain: October sales +66.0% on the year  -  53 of 54 chain companies growing, 27 at a record; TSMC, Hon Hai, Quanta and 51 more, as each filed it
- `07:17:40`    2026-12-10  Taiwan monthly sales due: November  -  Every Taiwan-listed company files its month by the 10th: TSMC, Hon Hai, Quanta and the rest of the chip and server chain; 13 of 54 chain companies have filed so far
- `07:17:40`    2027-01-11  Taiwan monthly sales due: December  -  Every Taiwan-listed company files its month by the 10th: TSMC, Hon Hai, Quanta and the rest of the chip and server chain
- `07:17:40` published calendar v2.0.0: 271 events, 193 ahead; types ['BANK_EARNINGS', 'EARNINGS', 'EARNINGS_ACTUAL', 'ECON', 'FOMC', 'GOV_CONTRACT', 'MARKET_HOLIDAY', 'OPEX', 'QUARTER_END', 'REBALANCE', 'VIX_EXPIRY', 'WITCHING']
## verdict

- `07:17:40` ✅ nothing was written by any part
