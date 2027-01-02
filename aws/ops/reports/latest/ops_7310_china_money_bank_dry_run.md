# ops 7310 - justhodl-china-money 1.0.0, a first fill in memory, 2026-12-07 09:39 UTC

**Status:** failure  
**Duration:** 138.0s  
**Finished:** 2026-12-07T09:41:59+00:00  

## Log
## 1. the run

- `09:41:59` requests 67, refused 0, stopped None; years still to fetch []; figures changed in 33 tables
- `09:41:59` ✅ the dry mode writes nothing (0 writes caught)
- `09:41:59` ✅ every year from 2016 was read without a problem: {'first_month': '2016-01', 'months_of_money': 130, 'months_of_financing_stock': 130, 'months_of_financing_flow': 130}
- `09:41:59` ✅ money and the financing stock cover the same months, from 2016-01: 130 and 130; flow 130
## 2. the reading it would publish

- `09:41:59` China, 2026-10: broad money +7.14% on the year, narrow money +4.37%, financing outstanding +7.2% (slowing), credit impulse -1.33 points.
- `09:41:59` month 2026-10, 2 months behind, stale False
- `09:41:59`    m2: {"level_trn": 359.06, "yoy_pct": 7.14, "yoy_pct_3m_ago": 7.75, "yoy_pct_12m_ago": 8.21, "trend": "slowing"}
- `09:41:59`    m1: {"level_trn": 116.9, "yoy_pct": 4.37, "yoy_pct_3m_ago": 3.97, "yoy_pct_12m_ago": 6.17, "trend": "slowing"}
- `09:41:59`    m0: {"level_trn": 15.0, "yoy_pct": 10.7, "yoy_pct_3m_ago": 11.56, "yoy_pct_12m_ago": 10.64, "trend": "slowing"}
- `09:41:59`    narrow less broad money growth: -2.76 points
- `09:41:59`    financing: {"stock_trn": 469.16, "stock_yoy_pct": 7.2, "stock_yoy_pct_3m_ago": 7.4, "stock_yoy_pct_12m_ago": 8.5, "trend": "slowing", "flow_month_trn": 1.14, "flow_12m_trn": 33.31, "flow_12m_yoy_pct": -7.7, "flow_year_to_date_trn": 28.61, "flow_year_to_date_change_trn": -2.29, "government_bonds_share_of_12m_flow_pct": 40.2, "other_than_government_bonds_yoy_pct": 5.2}
- `09:41:59`    credit impulse: {"pp": -1.33, "pp_3m_ago": -1.59, "pp_12m_ago": 0.54, "stock_growth_change_12m_pp": -1.3}
- `09:41:59` components, largest balance first:
- `09:41:59`    RMB loans                                            balance  279.31 trn ( 59.5% of all) growth    4.6% | month  -0.585 | 12 months   12.3 (change -3.58)
- `09:41:59`    Government bonds                                     balance  106.41 trn ( 22.7% of all) growth   14.4% | month   1.183 | 12 months  13.38 (change -1.63)
- `09:41:59`    Corporate bonds                                      balance   36.92 trn (  7.9% of all) growth    9.6% | month   0.345 | 12 months   3.67 (change 1.62)
- `09:41:59`    Equity financing by non-financial companies          balance   12.77 trn (  2.7% of all) growth    5.5% | month   0.035 | 12 months   0.66 (change 0.18)
- `09:41:59`    Loans written off                                    balance   12.74 trn (  2.7% of all) growth   15.7% | month   0.063 | 12 months   1.73 (change 0.31)
- `09:41:59`    Entrusted loans                                      balance   11.53 trn (  2.5% of all) growth    1.7% | month   0.186 | 12 months   0.22 (change 0.13)
- `09:41:59`    Trust loans                                          balance    4.49 trn (  1.0% of all) growth   -0.6% | month  -0.042 | 12 months  -0.03 (change -0.27)
- `09:41:59`    Undiscounted bankers' acceptances                    balance    2.05 trn (  0.4% of all) growth   -4.4% | month  -0.169 | 12 months  -0.09 (change -0.06)
- `09:41:59`    Foreign-currency loans                               balance    1.26 trn (  0.3% of all) growth    9.0% | month   0.009 | 12 months   0.16 (change 0.39)
- `09:41:59`    Asset-backed securities of depository institutions   balance    0.62 trn (  0.1% of all) growth  -11.7% | month  -0.001 | 12 months  -0.08 (change 0.04)
- `09:41:59` history: 130 months ['2016-01'] .. ['2026-10']
- `09:41:59`    m2_yoy                                     118 of 130 months | first [('2017-01', 10.7)] | lowest ('2024-06', 6.17) | highest ('2023-02', 12.85) | last six [8.56, 8.0, 7.75, 7.48, 7.23, 7.14]
- `09:41:59`    m1_yoy                                     118 of 130 months | first [('2017-01', 14.5)] | lowest ('2024-09', -3.3) | highest ('2017-02', 21.41) | last six [5.49, 3.97, 3.97, 4.09, 3.19, 4.37]
- `09:41:59`    financing_stock_yoy                        130 of 130 months | first [('2016-01', 13.1)] | lowest ('2026-09', 7.1) | highest ('2020-10', 13.7) | last six [7.7, 7.4, 7.4, 7.2, 7.1, 7.2]
- `09:41:59`    financing_other_than_government_bonds_yoy   82 of 130 months | first [('2020-01', 9.8)] | lowest ('2026-10', 5.2) | highest ('2020-09', 12.4) | last six [5.7, 5.6, 5.7, 5.5, 5.3, 5.2]
- `09:41:59`    financing_flow_12m_trn                     119 of 130 months | first [('2016-12', 17.82)] | lowest ('2016-12', 17.82) | highest ('2025-07', 37.38) | last six [34.45, 33.6, 33.87, 32.96, 32.99, 33.31]
- `09:41:59`    credit_impulse_pp                          106 of 130 months | first [('2018-01', -0.95)] | lowest ('2021-10', -3.5) | highest ('2021-02', 2.74) | last six [-1.12, -1.56, -1.59, -1.66, -1.57, -1.33]
## 3. the figures against each other

- `09:41:59` ✅ the components' balances add up to the total: 468.10 against 469.16 trillion yuan
- `09:41:59` ✗ the components' twelve-month flows add up to the total's: 31.92 against 33.31 trillion yuan
- `09:41:59` ✅ broad money growth stays in a believable range over the whole history: 6.17 to 12.85 percent
- `09:41:59` ✅ financing growth (the bank's own) likewise: 7.1 to 13.7 percent
- `09:41:59` narrow money growth through the change of definition: {'2024-06': -1.7, '2024-12': 1.2, '2025-01': 0.39, '2025-02': 0.11, '2025-06': 4.62, '2025-12': 3.78, '2026-01': 4.91}
- `09:41:59` narrow money growth's leaps of more than four points from one month to the next: [('2017-02', 14.5, 21.41), ('2018-02', 14.97, 8.5), ('2020-01', 4.41, -0.02), ('2020-02', -0.02, 4.84), ('2021-01', 8.61, 14.67), ('2021-02', 14.67, 7.38), ('2022-01', 3.49, -1.87), ('2022-02', -1.87, 4.74)]
- `09:41:59` ✅ outside the New Year months (January to March) narrow money growth never leaps four points in a month: []
- `09:41:59` the bank's stated growth beside twelve months of its flows over the balance a year earlier is told by the impulse; last three impulses: [-1.66, -1.57, -1.33]
- `09:41:59` tables read for this year: {"money": {"address": "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/11/2026111317321971322.htm", "newest": "2026-10", "changed_at": "2026-12-07T09:39:41Z"}, "afre_flow": {"address": "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/11/2026111317235249469.htm", "newest": "2026-10", "changed_at": "2026-12-07T09:39:41Z"}, "afre_stock": {"address": "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/11/2026111317240340459.htm", "newest": "2026-10", "changed_at": "2026-12-07T09:39:41Z"}}
- `09:41:59` the reading is 15,543 bytes; engine log line: [china-money] {"ok":true,"engine":"justhodl-china-money","version":"1.0.0","dry_run":true,"at":"2026-12-07T09:39:41Z","beijing_day":"2026-12-07","requests":67,"refused":0,"stopped":null,"problems":[],"figures_changed":{"2026 money":30,"2026 afre_flow":110,"2026 afre_stock":220,"2025 money":60,"2025 afre_flow":132,"2025 afre_stock":264,"2024 money":36,"2024 afre_flow":132,"2024 afre_stock":264,"2023 money":36,"2023 afre_flow":132,"2023 afre_stock":264,"2022 money":36,"2022 afre_flow":132,"2022 af
## Verdict

- `09:41:59` ✗ 1 checks failed
