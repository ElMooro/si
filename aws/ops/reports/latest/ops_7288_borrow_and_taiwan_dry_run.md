# ops 7288 - the two new banks, dry run from the checkout, 2026-12-07 04:07 UTC

**Status:** failure  
**Duration:** 804.6s  
**Finished:** 2026-12-07T04:20:36+00:00  

## Error

```
SystemExit: 1
```

## Data

| failed |
|---|
| 1 |

## Log
## 1. the borrow bank

- `04:07:31` the run: {"ok": true, "engine": "justhodl-borrow-bank", "version": "1.0.0", "dry_run": false, "day": "2026-12-06", "files": 18, "bytes": 4603726, "checksums_matching": "0 of 18", "sessions_in_month": 1, "objects_written": 22}
- `04:07:31` the United States table: {"tickers": 19212, "with_fee": 19078, "fee_median": 1.22, "fee_p90": 17.8704, "fee_p99": 167.5801, "fee_over_10": 3564, "fee_over_50": 771, "fee_over_100": 405, "capped": 769, "under_10k_shares": 3550, "left_out": {"not a ticker": 788, "not in dollars": 255}, "file_time_new_york": "2026-12-06 22:56:57", "file_age_hours": 0.17, "stale": false, "rows_in_file": 20255, "signature": "6fe0994754ce9b08a78f140f"}
- `04:07:31` it would write 22 objects: ['borrow-bank/_state.json.gz', 'borrow-bank/us/day/2026/2026-12-06.json.gz', 'borrow-bank/us/latest.json.gz', 'borrow-bank/us/panel/2026-12.json.gz', '... 18 originals']
- `04:07:31` ✅ every key is under borrow-bank/ and none ends .json or .html (nothing a stranger can read by name)
- `04:07:31` ✅ no ISIN or FIGI in any table (4 tables searched)
- `04:07:31` ✅ 19212 tickers in the United States table (the file had 20255 rows; left out: {'not a ticker': 788, 'not in dollars': 255})
- `04:07:31` ✅ the file is fresh: stamped 2026-12-06 22:56:57 New York, 0.17 hours before the run
- `04:07:31` the fifteen dearest to borrow (% a year, shares on offer): ['CHSN 4438% 1000', 'GDHG 2244% 91', 'PLTS 1450% 9000', 'CLRO 999% 35000', 'AHI 958% 75000', 'RZAI 952% 40000', 'MEDS 943% 250000', 'FGL 924% 10000', 'GP 899% 85000', 'JEM 895% 250000', 'WHLR 871% 100000', 'FXHO 848% 35000', 'SVRE 814% 100000', 'RAYA 793% 85000', 'WLDS 783% 400000']
- `04:07:31` large names: {'AAPL': [0.25, 3.63, 10000000, 1], 'NVDA': [0.25, 3.63, 10000000, 1], 'TSLA': [0.25, 3.63, 10000000, 1], 'GME': [0.4136, 3.4664, 10000000, 1], 'AMC': [0.2801, 3.5999, 10000000, 1], 'SPY': [0.25, 3.63, 6100000, 0], 'BRK.B': [0.25, 3.63, 9600000, 0]}
- `04:07:31` packed sizes: {'_state.json.gz': 578, '2026-12-06.json.gz': 190349, 'latest.json.gz': 204013, '2026-12.json.gz': 213190}; originals together 1904879 bytes
## 2. the Taiwan revenue bank (every month from 2013)

- `04:20:36` the run: {"ok": false, "engine": "justhodl-taiwan-revenue", "version": "1.0.0", "dry_run": false, "at": "2026-12-07T04:07:31Z", "taipei_day": "2026-12-07", "requests": 214, "months_changed": ["2026-11", "2026-10", "2026-09", "2026-08", "2026-07", "2026-06", "2026-05", "2026-04", "2026-03", "2026-02", "2026-01", "2025-12"], "months_changed_count": 104, "errors": ["2023-11 sii: HTTPError: HTTP Error 502: Bad Gateway", "2022-12 sii: an old month answered without a table (asked again next run)", "2022-11 sii: an old month answered without a table (asked again next run)", "2022-10 otc: an old month answered without a table (asked again next run)", "2021-03 sii: an old month answered without a table (asked again next run)", "2021-03 otc: an old month answered without a table (asked again next run)", "2019-12 sii: an old month answered without a table (asked again next run)", "2019-12 otc: an old month answered without a table (asked again next run)", "2019-11 otc: an old month answered without a table (asked again next run)", "2019-10 sii: an old month answered without a table (asked again next run)", "2019-10 otc: an old month answered without a table (asked again next run)", "2019-08 sii: an old month answered without a table (asked again next run)"], "months_held": 104, "months_still_to_fetch": 71, "stopped": "out of time with 60 months still to ask", "month": "2026-10", "in_progress": "2026-11", "filed_so_far": 254, "companies": 1990, "document_changed": true, "objects_written": 308, "chain": {"companies": 54, "median_yoy": 65.12, "median_yoy_3_months_ago": 56.97, "growing": 53, "at_record": 28}, "checks": {"name_differs": [], "not_in_the_files": []}}
- `04:20:36` ✗ every month answered: 214 requests, 104 months held, 71 left, errors ['2023-11 sii: HTTPError: HTTP Error 502: Bad Gateway', '2022-12 sii: an old month answered without a table (asked again next run)', '2022-11 sii: an old month answered without a table (asked again next run)', '2022-10 otc: an old month answered without a table (asked again next run)']
- `04:20:36` it would write 308 objects, 19840674 bytes packed; the panel 619637 bytes, the reading 49155 bytes
- `04:20:36` ✅ the reading is whole: month 2026-10, history from 2018-01, 1990 companies
- `04:20:36` ✅ every code in the hardware-chain list is filed under the name written beside it
- `04:20:36` ✅ every code in the list is in the files
- `04:20:36` the whole market, 2026-10: {"companies": 1976, "revenue": 6860483409, "yoy": 47.78, "yoy_3m": 47.33, "quickening": 4.95, "growing_pct": 70.4}; the last six months' change on the year: [('2026-05', 34.02), ('2026-06', 45.14), ('2026-07', 45.19), ('2026-08', 50.75), ('2026-09', 43.78), ('2026-10', 47.78)]
- `04:20:36` month being filed: {"month": "2026-11", "filed": 254, "expected": 1990, "chain_filed": 13, "all_filed_so_far": {"companies": 250, "revenue": 1738480035, "yoy": 50.28, "growing_pct": 74.4}}
- `04:20:36` early filers in the chain: [('2317', 'Hon Hai (Foxconn)', '1260.8', 49.33, '2026-12-07'), ('2408', 'Nanya Technology', '47.3', 365.43, '2026-12-07'), ('2344', 'Winbond', '30.5', 253.67, '2026-12-07'), ('2383', 'Elite Material', '26.5', 226.14, '2026-12-07'), ('2303', 'UMC', '24.9', 17.5, '2026-12-07'), ('2379', 'Realtek', '13.8', 55.15, '2026-12-07'), ('3665', 'BizLink', '11.0', 68.88, '2026-12-07'), ('8046', 'Nan Ya PCB', '6.7', 89.22, '2026-12-07'), ('6274', 'Taiwan Union Technology', '6.4', 111.94, '2026-12-07'), ('6213', 'ITEQ', '6.4', 113.24, '2026-12-07'), ('3189', 'Kinsus', '5.5', 55.4, '2026-12-07'), ('3324', 'Auras Technology', '4.2', 71.32, '2026-12-07'), ('5274', 'Aspeed', '2.1', 150.69, '2026-12-07')]
- `04:20:36` the chain together: {"companies": 54, "revenue": 4420498466, "yoy": 65.95, "yoy_3m": 65.81, "quickening": 9.41, "growing_pct": 98.1}; pulse {"companies": 54, "median_yoy": 65.12, "median_yoy_3_months_ago": 56.97, "growing": 53, "at_record": 28}
- `04:20:36`    Foundry                       4 companies, NT$624.8bn, on the year 57.46%, three months 54.34%, quickening 9.61, growing 100.0%
- `04:20:36`    Chip design                   7 companies, NT$98.5bn, on the year 30.11%, three months 34.04%, quickening 17.49, growing 100.0%
- `04:20:36`    Memory                        3 companies, NT$84.3bn, on the year 348.49%, three months 367.83%, quickening 6.5, growing 100.0%
- `04:20:36`    Packaging and test            3 companies, NT$101.8bn, on the year 44.11%, three months 43.24%, quickening 9.13, growing 100.0%
- `04:20:36`    Substrates and boards         8 companies, NT$88.2bn, on the year 99.57%, three months 87.48%, quickening 20.87, growing 100.0%
- `04:20:36`    Server makers                 6 companies, NT$2322.9bn, on the year 64.49%, three months 67.77%, quickening 10.58, growing 100.0%
- `04:20:36`    PC and board makers           6 companies, NT$480.7bn, on the year 59.68%, three months 52.37%, quickening 24.68, growing 83.3%
- `04:20:36`    Power and cooling             5 companies, NT$123.3bn, on the year 32.47%, three months 30.6%, quickening -18.81, growing 100.0%
- `04:20:36`    Networking and connectors     3 companies, NT$59.7bn, on the year 82.09%, three months 64.46%, quickening 6.87, growing 100.0%
- `04:20:36`    Server mechanics              2 companies, NT$6.9bn, on the year 92.96%, three months 117.6%, quickening -25.72, growing 100.0%
- `04:20:36`    Chip equipment and test       5 companies, NT$10.2bn, on the year 111.57%, three months 118.59%, quickening 33.09, growing 100.0%
- `04:20:36`    Distribution                  2 companies, NT$419.4bn, on the year 99.45%, three months 94.96%, quickening -25.99, growing 100.0%
## 2b. each company of the chain (newest month filed, NT$ bn, change on the year, three months, record month)

- `04:20:36`    2330 TSMC                               台積電 2026-10 NT$   586.9bn     59.71%  3m    56.02%  mom   14.66%  RECORD  36 months
- `04:20:36`    2303 UMC                                聯電 2026-11 NT$    24.9bn      17.5%  3m    20.88%  mom   -0.98%    36 months
- `04:20:36`    5347 Vanguard International Semiconductor 世界 2026-10 NT$     4.7bn     20.53%  3m    24.22%  mom   -20.2%    36 months
- `04:20:36`    6770 Powerchip (PSMC)                   力積電 2026-10 NT$     8.0bn     94.19%  3m    88.18%  mom    4.73%  RECORD  36 months
- `04:20:36`    2454 MediaTek                           聯發科 2026-10 NT$    55.0bn      5.77%  3m    15.71%  mom   -0.67%    36 months
- `04:20:36`    3661 Alchip                             世芯-KY 2026-10 NT$    10.3bn    515.81%  3m   409.98%  mom    2.82%  RECORD  36 months
- `04:20:36`    3443 Global Unichip                     創意 2026-10 NT$     8.4bn    126.96%  3m   112.15%  mom   18.02%  RECORD  36 months
- `04:20:36`    5274 Aspeed                             信驊 2026-11 NT$     2.1bn    150.69%  3m    142.0%  mom    3.79%  RECORD  36 months
- `04:20:36`    3034 Novatek                            聯詠 2026-10 NT$    10.1bn     27.59%  3m    26.28%  mom   -2.85%    36 months
- `04:20:36`    2379 Realtek                            瑞昱 2026-11 NT$    13.8bn     55.15%  3m    36.28%  mom   15.09%  RECORD  36 months
- `04:20:36`    3529 eMemory                            力旺 2026-10 NT$     0.7bn     16.61%  3m    22.49%  mom  309.27%  RECORD  36 months
- `04:20:36`    2408 Nanya Technology                   南亞科 2026-11 NT$    47.3bn    365.43%  3m   461.41%  mom    1.83%  RECORD  36 months
- `04:20:36`    2344 Winbond                            華邦電 2026-11 NT$    30.5bn    253.67%  3m   255.72%  mom    3.95%  RECORD  36 months
- `04:20:36`    2337 Macronix                           旺宏 2026-10 NT$     8.4bn    217.19%  3m   207.25%  mom    0.55%  RECORD  36 months
- `04:20:36`    3711 ASE Technology                     日月光投控 2026-10 NT$    88.6bn     47.13%  3m    46.11%  mom    0.55%  RECORD  36 months
- `04:20:36`    2449 King Yuan Electronics              京元電子 2026-10 NT$     4.4bn     29.47%  3m    28.46%  mom    8.72%  RECORD  36 months
- `04:20:36`    6239 Powertech                          力成 2026-10 NT$     8.7bn      25.2%  3m    25.53%  mom    2.59%  RECORD  36 months
- `04:20:36`    3037 Unimicron                          欣興 2026-10 NT$    19.0bn     67.62%  3m    62.84%  mom     1.8%  RECORD  36 months
- `04:20:36`    8046 Nan Ya PCB                         南電 2026-11 NT$     6.7bn     89.22%  3m    72.19%  mom    6.34%  RECORD  36 months
- `04:20:36`    3189 Kinsus                             景碩 2026-11 NT$     5.5bn      55.4%  3m     49.6%  mom    1.95%  RECORD  36 months
- `04:20:36`    2383 Elite Material                     台光電 2026-11 NT$    26.5bn    226.14%  3m   199.51%  mom    8.33%  RECORD  36 months
- `04:20:36`    6274 Taiwan Union Technology            台燿 2026-11 NT$     6.4bn    111.94%  3m   117.79%  mom   -1.05%    36 months
- `04:20:36`    6213 ITEQ                               聯茂 2026-11 NT$     6.4bn    113.24%  3m   114.46%  mom    5.87%  RECORD  36 months
- `04:20:36`    2368 Gold Circuit Electronics           金像電 2026-10 NT$     9.9bn     76.18%  3m    69.16%  mom    6.36%    36 months
- `04:20:36`    3044 Tripod Technology                  健鼎 2026-10 NT$    10.6bn     70.33%  3m    62.75%  mom    -0.1%    36 months
- `04:20:36`    2317 Hon Hai (Foxconn)                  鴻海 2026-11 NT$  1260.8bn     49.33%  3m    44.54%  mom   -3.41%    36 months
- `04:20:36`    2382 Quanta Computer                    廣達 2026-10 NT$   353.3bn    103.96%  3m   116.13%  mom    8.59%    36 months
- `04:20:36`    3231 Wistron                            緯創 2026-10 NT$   402.6bn    117.56%  3m    121.6%  mom    5.73%    36 months
- `04:20:36`    6669 Wiwynn                             緯穎 2026-10 NT$   165.1bn     80.94%  3m    76.22%  mom   -4.34%    36 months
- `04:20:36`    2356 Inventec                           英業達 2026-10 NT$    80.0bn     46.02%  3m    48.26%  mom  -18.93%    36 months
- `04:20:36`    3706 MiTAC Holdings                     神達 2026-10 NT$    16.6bn     36.35%  3m    73.02%  mom   -12.4%    36 months
- `04:20:36`    2324 Compal                             仁寶 2026-10 NT$    87.2bn     40.75%  3m     30.7%  mom   -7.71%    36 months
- `04:20:36`    4938 Pegatron                           和碩 2026-10 NT$   188.1bn     59.62%  3m    64.49%  mom  -12.42%    36 months
- `04:20:36`    2376 Gigabyte                           技嘉 2026-10 NT$    67.0bn    136.72%  3m   121.38%  mom    6.24%  RECORD  36 months
- `04:20:36`    2357 ASUS                               華碩 2026-10 NT$   107.6bn     62.25%  3m     41.6%  mom   10.67%  RECORD  36 months
- `04:20:36`    2377 MSI                                微星 2026-10 NT$    19.5bn     -5.64%  3m     -3.3%  mom   -2.26%    36 months
- `04:20:36`    2395 Advantech                          研華 2026-10 NT$    11.3bn     88.42%  3m     82.8%  mom    5.46%  RECORD  36 months
- `04:20:36`    2308 Delta Electronics                  台達電 2026-10 NT$    74.7bn     30.12%  3m    26.09%  mom   14.17%  RECORD  36 months
- `04:20:36`    2301 Lite-On Technology                 光寶科 2026-10 NT$    20.1bn     32.01%  3m    26.42%  mom    6.49%  RECORD  36 months
- `04:20:36`    3017 Asia Vital Components              奇鋐 2026-10 NT$    22.1bn     34.35%  3m    43.66%  mom    5.16%  RECORD  36 months
- `04:20:36`    3324 Auras Technology                   雙鴻 2026-11 NT$     4.2bn     71.32%  3m     46.8%  mom   24.15%  RECORD  36 months
- `04:20:36`    3653 Jentech Precision                  健策 2026-10 NT$     3.1bn     80.68%  3m    83.84%  mom    0.62%    36 months
- `04:20:36`    2345 Accton Technology                  智邦 2026-10 NT$    44.7bn     91.16%  3m    71.76%  mom   10.56%  RECORD  36 months
- `04:20:36`    3533 Lotes                              嘉澤 2026-10 NT$     3.2bn     12.46%  3m    15.99%  mom   -4.78%    36 months
- `04:20:36`    3665 BizLink                            貿聯-KY 2026-11 NT$    11.0bn     68.88%  3m    62.52%  mom   -6.78%    36 months
- `04:20:36`    2059 King Slide Works                   川湖 2026-10 NT$     4.6bn    191.06%  3m   242.04%  mom    2.18%    36 months
- `04:20:36`    8210 Chenbro Micom                      勤誠 2026-10 NT$     2.3bn      15.8%  3m    22.36%  mom   -6.78%    36 months
- `04:20:36`    2360 Chroma ATE                         致茂 2026-10 NT$     6.3bn    163.26%  3m   175.21%  mom   -8.82%    36 months
- `04:20:36`    6515 WinWay Technology                  穎崴 2026-10 NT$     1.1bn     62.62%  3m   118.63%  mom  -11.51%    36 months
- `04:20:36`    3131 Grand Process Technology           弘塑 2026-10 NT$     0.8bn     30.54%  3m    44.12%  mom    0.79%    36 months
- `04:20:36`    6187 All Ring Tech                      萬潤 2026-10 NT$     1.0bn    217.75%  3m   130.56%  mom  -15.71%    36 months
- `04:20:36`    3583 Scientech                          辛耘 2026-10 NT$     1.1bn     25.55%  3m    14.88%  mom    5.81%  RECORD  36 months
- `04:20:36`    3036 WT Microelectronics                文曄 2026-10 NT$   270.1bn    112.86%  3m    89.11%  mom   25.08%  RECORD  36 months
- `04:20:36`    3702 WPG Holdings                       大聯大 2026-10 NT$   149.3bn     79.04%  3m    103.4%  mom  -32.01%    36 months
## 2c. industries and movers

- `04:20:36`    Computers and peripherals           111 companies, NT$   1685.2bn, on the year   75.62%, three months   76.27%, growing 72.1%
- `04:20:36`    Other electronics                    95 companies, NT$   1431.2bn, on the year   45.01%, three months   43.95%, growing 75.8%
- `04:20:36`    Semiconductors                      207 companies, NT$   1092.7bn, on the year   63.62%, three months   62.27%, growing 78.7%
- `04:20:36`    Electronics distribution             38 companies, NT$    629.5bn, on the year   92.23%, three months   95.13%, growing 78.9%
- `04:20:36`    Electronic components               210 companies, NT$    353.2bn, on the year   41.25%, three months   36.21%, growing 76.7%
- `04:20:36`    Shipping and transport               34 companies, NT$    184.1bn, on the year   57.41%, three months   48.78%, growing 79.4%
- `04:20:36`    Communications and networking        92 companies, NT$    162.7bn, on the year   35.79%, three months   34.15%, growing 75.0%
- `04:20:36`    Finance and insurance                31 companies, NT$    153.4bn, on the year  -32.49%, three months  -18.19%, growing 45.2%
- `04:20:36`    Optoelectronics                     115 companies, NT$    112.1bn, on the year   16.16%, three months    7.35%, growing 58.3%
- `04:20:36`    Plastics                             25 companies, NT$    106.1bn, on the year   43.59%, three months   34.24%, growing 68.0%
- `04:20:36`    Iron and steel                       48 companies, NT$     92.0bn, on the year   27.21%, three months    20.4%, growing 79.2%
- `04:20:36`    Oil, gas and electricity             12 companies, NT$     88.7bn, on the year   75.85%, three months   66.97%, growing 83.3%
- `04:20:36` ✅ every industry has its English name
- `04:20:36` movers above NT$1bn a month (438 companies): up [('5455', '昇益', 36299.42), ('2442', '新美齊', 6975.21), ('2530', '華建', 2703.91), ('2258', '鴻華先進-創', 1346.14), ('3311', '閎暉', 629.14), ('8926', '台汽電', 586.69)]; down [('2881', '富邦金', -74.48), ('2905', '三商', -65.58), ('2851', '中再保', -56.73), ('3712', '永崴投控', -55.07), ('2883', '凱基金', -50.97), ('2882', '國泰金', -45.76)]
- `04:20:36` TSMC's own line: 98 months from 2018-01; first [79740672], a year ago [343613802], newest [586890319, None] (thousand NT$)
- `04:20:36` companies a month: first [('2018-01', 1691)], lowest ('2026-11', 254), newest three [('2026-09', 1990), ('2026-10', 1990), ('2026-11', 254)]
