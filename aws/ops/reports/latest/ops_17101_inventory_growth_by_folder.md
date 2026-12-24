# ops 17101 - bucket growth by folder from S3 Inventory (read-only), 2026-12-24T02:16+00:00

**Status:** success  
**Duration:** 66.1s  
**Finished:** 2026-12-24T02:17:57+00:00  

## Log
- `02:16:52` inventories: {"versions-daily": ["2026-12-19T01-00Z", "2026-12-20T01-00Z", "2026-12-21T01-00Z", "2026-12-22T01-00Z", "2026-12-23T01-00Z"]}
- `02:17:06` 2026-12-20T01-00Z: current 5,943,299, old copies 7,274,042, delete markers 117,903, 1540.9 GB
- `02:17:21` 2026-12-21T01-00Z: current 5,966,274, old copies 7,247,490, delete markers 142,482, 1538.6 GB
- `02:17:41` 2026-12-22T01-00Z: current 5,984,591, old copies 7,349,682, delete markers 167,225, 1544.3 GB
- `02:17:57` 2026-12-23T01-00Z: current 6,021,118, old copies 7,744,115, delete markers 387,988, 1541.5 GB
## Search library in the newest inventory

- `02:17:57` 20261214: 2 rebuilds, current 0, old copies 45671, markers 45671
- `02:17:57` 20261215: 1 rebuilds, current 0, old copies 23031, markers 23031
- `02:17:57` 20261216: 1 rebuilds, current 0, old copies 24199, markers 24199
- `02:17:57` 20261217: 1 rebuilds, current 0, old copies 24204, markers 24204
- `02:17:57` 20261218: 1 rebuilds, current 0, old copies 24604, markers 24604
- `02:17:57` 20261219: 1 rebuilds, current 0, old copies 24627, markers 24627
- `02:17:57` 20261220: 1 rebuilds, current 0, old copies 24625, markers 24625
- `02:17:57` 20261221: 1 rebuilds, current 0, old copies 24623, markers 24623
- `02:17:57` 20261222: 6 rebuilds, current 0, old copies 147848, markers 147848
- `02:17:57` 20261223: 3 rebuilds, current 52900, old copies 23448, markers 23448
- `02:17:57` whole folder: 826,660 rows
## What the newest inventory holds by the day it was written

- `02:17:57` 2026-12-10: current 37,221, old 71,971, markers 1
- `02:17:57` 2026-12-11: current 27,358, old 93,937, markers 1
- `02:17:57` 2026-12-12: current 26,565, old 131,257, markers 246
- `02:17:57` 2026-12-13: current 27,856, old 112,050, markers 1
- `02:17:57` 2026-12-14: current 39,579, old 192,398, markers 2
- `02:17:57` 2026-12-15: current 36,270, old 189,541, markers 22,645
- `02:17:57` 2026-12-16: current 44,386, old 252,605, markers 23,032
- `02:17:57` 2026-12-17: current 35,423, old 258,369, markers 23,033
- `02:17:57` 2026-12-18: current 30,124, old 191,274, markers 24,209
- `02:17:57` 2026-12-19: current 24,672, old 191,260, markers 24,230
- `02:17:57` 2026-12-20: current 29,182, old 151,128, markers 24,622
- `02:17:57` 2026-12-21: current 27,001, old 160,718, markers 24,752
- `02:17:57` 2026-12-22: current 137,435, old 257,029, markers 148,341
- `02:17:57` 2026-12-23: current 132,559, old 24,546, markers 72,736
## Growth 2026-12-20T01-00Z -> 2026-12-21T01-00Z

- `02:17:57` all folders: +21002
- `02:17:57` data/warm/factor-book/                                        -53051  (current +0, old -53051, markers +0, -0.16 GB)
- `02:17:57` data/search-lib/g/                                            +49229  (current +21, old +24604, markers +24604, +0.54 GB)
- `02:17:57` audit-private/20260909-originals/financial-statement-research/    +15154  (current +6024, old +9130, markers +0, +0.09 GB)
- `02:17:57` data/warm/polygon-full/                                       -12581  (current +0, old -12581, markers +0, -0.26 GB)
- `02:17:57` data/warm/fmp/                                                -12270  (current +2065, old -14335, markers +0, -0.76 GB)
- `02:17:57` data/warm/tv-bars/                                             -6657  (current +0, old -6657, markers +0, -7.07 GB)
- `02:17:57` data/etf-holdings/s/                                           +4984  (current +2, old +4982, markers +0, +0.04 GB)
- `02:17:57` data/smart-money-footprints/t/                                 +4555  (current +0, old +4555, markers +0, +0.01 GB)
- `02:17:57` data/stock-compare/t/                                          +4251  (current +0, old +4251, markers +0, +0.02 GB)
- `02:17:57` data/desktop/e2e/                                              -3872  (current +12, old -3842, markers -42, -0.55 GB)
- `02:17:57` data/warm/etf-universe/                                        +3782  (current +0, old +3782, markers +0, +0.02 GB)
- `02:17:57` data/etf-holdings/f/                                           +3746  (current +0, old +3746, markers +0, +0.10 GB)
- `02:17:57` data/ownership-feed/t/                                         -3222  (current +7, old -3229, markers +0, -0.01 GB)
- `02:17:57` data/warm/free-lanes/                                          +2863  (current +1272, old +1591, markers +0, +0.04 GB)
- `02:17:57` data/warm/etf-holdings/                                        +2815  (current +0, old +2815, markers +0, +0.02 GB)
- `02:17:57` data/xbrl-fundamentals/                                        +2215  (current +14, old +2201, markers +0, +0.56 GB)
## Growth 2026-12-21T01-00Z -> 2026-12-22T01-00Z

- `02:17:57` all folders: +145252
- `02:17:57` data/search-lib/g/                                            +49250  (current -4, old +24627, markers +24627, +0.54 GB)
- `02:17:57` data/warm/factor-book/                                        +26147  (current +1, old +26146, markers +0, +0.08 GB)
- `02:17:57` data/warm/fmp/                                                +18253  (current +1698, old +16555, markers +0, +0.90 GB)
- `02:17:57` data/warm/history-book/                                        -7873  (current +1, old -7874, markers +0, -0.01 GB)
- `02:17:57` data/warm/tv-bars/                                             -5360  (current +0, old -5360, markers +0, -4.68 GB)
- `02:17:57` data/etf-holdings/s/                                           +5244  (current +7, old +5237, markers +0, +0.04 GB)
- `02:17:57` data/etf-holdings/f/                                           +4666  (current +3, old +4663, markers +0, +0.12 GB)
- `02:17:57` audit-private/20260909-originals/fx-research/                  +4502  (current +2174, old +2328, markers +0, +0.02 GB)
- `02:17:57` data/warm/etf-universe/                                        +4303  (current +3, old +4300, markers +0, +0.03 GB)
- `02:17:57` data/stock-compare/t/                                          +4249  (current +1, old +4248, markers +0, +0.02 GB)
- `02:17:57` data/warm/etf-holdings/                                        +3238  (current +3, old +3235, markers +0, +0.03 GB)
- `02:17:57` data/desktop/e2e/                                              +2276  (current +48, old +2236, markers -8, +0.47 GB)
- `02:17:57` data/warm/massive-standin/                                     -2006  (current +1, old -2007, markers +0, -0.00 GB)
- `02:17:57` data/library/p/                                                +1995  (current +0, old +1995, markers +0, +0.02 GB)
- `02:17:57` data/stock-signals/t/                                          +1947  (current +11, old +1936, markers +0, +0.00 GB)
- `02:17:57` data/                                                          +1937  (current +6, old +1931, markers +0, +0.36 GB)
## Growth 2026-12-22T01-00Z -> 2026-12-23T01-00Z

- `02:17:57` all folders: +651723
- `02:17:57` data/search-lib/g/                                           +444740  (current +3652, old +220544, markers +220544, +4.94 GB)
- `02:17:57` data/warm/history-book/                                       +32317  (current +165, old +32152, markers +0, +0.07 GB)
- `02:17:57` data/warm/factor-book/                                        +27455  (current +72, old +27383, markers +0, +0.11 GB)
- `02:17:57` data/warm/polygon-full/                                       +25656  (current +12, old +25644, markers +0, +0.51 GB)
- `02:17:57` data/warm/tv-bars/                                            -21183  (current +0, old -21183, markers +0, -21.59 GB)
- `02:17:57` audit-private/20260909-originals/financial-statement-research/    +15172  (current +6158, old +9014, markers +0, +0.04 GB)
- `02:17:57` data/dark-pool-weekly/t/                                      +14293  (current +51, old +14242, markers +0, +0.06 GB)
- `02:17:57` beta-leaders-bank/v2/px/                                       +9607  (current +1895, old +7712, markers +0, +0.42 GB)
- `02:17:57` data/library/p/                                                +5393  (current +646, old +4747, markers +0, +0.19 GB)
- `02:17:57` data/etf-holdings/s/                                           +5224  (current +0, old +5224, markers +0, +0.04 GB)
- `02:17:57` data/warm/etf-universe/                                        +4844  (current +2, old +4842, markers +0, +0.03 GB)
- `02:17:57` data/etf-holdings/f/                                           +4655  (current +1, old +4654, markers +0, +0.11 GB)
- `02:17:57` audit-private/20260909-originals/fx-research/                  +4496  (current +2168, old +2328, markers +0, +0.02 GB)
- `02:17:57` data/warm/massive-standin/                                     +4490  (current +2, old +4488, markers +0, +0.01 GB)
- `02:17:57` data/stock-compare/t/                                          +4255  (current +18, old +4237, markers +0, +0.02 GB)
- `02:17:57` data/warm/etf-holdings/                                        +3886  (current +1, old +3885, markers +0, +0.03 GB)
- `02:17:57` ✅ read-only; nothing changed
