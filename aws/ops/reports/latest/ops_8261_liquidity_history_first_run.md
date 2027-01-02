- `05:26:50` deployed 2026-12-16T05:26:37.000+0000, 512 MB, 300 s
- `05:26:50` schedule cron(35 14 * * ? *) ENABLED
**Status:** success  
**Duration:** 261.4s  
**Finished:** 2026-12-16T05:27:10+00:00  

## Log
- `05:26:52` ✅ bucket schedule manifest: added justhodl-liquidity-history-daily (backup backups/liquidity-history-20261216T052651Z/)
- `05:27:09` log: INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `05:27:09` ✅ wrote data/liquidity-history.json, as of 2026-12-09, 1252 weeks, inputs missing: []
- `05:27:09` source BOGMBASE: 1959-01-01 to 2026-10-01 (814)
- `05:27:09` source DEXJPUS: 1971-01-04 to 2026-12-11 (14022)
- `05:27:09` source DEXUSEU: 1999-01-04 to 2026-12-11 (7007)
- `05:27:09` source DTWEXBGS: 2006-01-02 to 2026-12-11 (5269)
- `05:27:09` source ECBASSETSW: 1999-01-01 to 2026-12-11 (1459)
- `05:27:09` source IOER: 2008-10-09 to 2021-07-28 (4676)
- `05:27:09` source IORB: 2021-07-29 to 2026-12-14 (1965)
- `05:27:09` source JPNASSETS: 1998-04-01 to 2026-11-01 (344)
- `05:27:09` source M2SL: 1959-01-01 to 2026-10-01 (814)
- `05:27:09` source RRPONTSYD: 2003-02-07 to 2026-12-15 (3388)
- `05:27:09` source SOFR: 2018-04-03 to 2026-12-11 (2171)
- `05:27:09` source TOTRESNS: 1959-01-01 to 2026-10-01 (814)
- `05:27:09` source WALCL: 2002-12-18 to 2026-12-09 (1252)
- `05:27:09` source WCURCIR: 2002-12-18 to 2026-12-09 (1252)
- `05:27:09` source WLCFLL: 2002-12-18 to 2026-12-09 (1252)
- `05:27:09` source WRESBAL: 1984-01-04 to 2026-12-09 (2241)
- `05:27:09` source WSHOSHO: 2002-12-18 to 2026-12-09 (1252)
- `05:27:09` source WTREGEN: 2002-12-18 to 2026-12-09 (1252)
- `05:27:09` source BTC-USD: 2014-09-17 to 2026-12-16 (4474)
- `05:27:09` source ^GSPC: 1970-01-02 to 2026-12-14 (14360)
- `05:27:09` NOW {"as_of": "2026-12-09", "net_bn": 5875.3, "word": "FLAT", "group": "flat", "turning": null, "chg_4w_bn": 31.0, "chg_4w_rank": 65.7, "chg_13w_bn": 18.4, "chg_13w_pct": 0.31, "chg_13w_rank": 55.3, "yoy_pct": 3.52, "high_bn": 7137.1, "high_date": "2021-09-15", "spx_after": {"fwd_4w": {"n": 223, "mean_pct": 0.66, "median_pct": 1.02, "up_pct": 62.3}, "fwd_13w": {"n": 216, "mean_pct": 2.92, "median_pct": 3.13, "up_pct": 75.5}, "fwd_26w": {"n": 206, "mean_pct": 5.01, "median_pct": 5.97, "up_pct": 80.1}}, "spx_all": {"fwd_4w": {"n": 673, "mean_pct": 0.91, "up_pct": 65.5}, "fwd_13w": {"n": 664, "mean_pct": 3.03, "up_pct": 76.2}, "fwd_26w": {"n": 651, "mean_pct": 6.1, "up_pct": 79.0}}, "btc_after": {"fwd_4w": {"n": 210, "mean_pct": 4.36, "median_pct": 1.13, "up_pct": 52.9}, "fwd_13w": {"n": 203, "mean_pct": 14.79, "median_pct": 5.88, "up_pct": 60.1}, "fwd_26w": {"n": 193, "mean_pct": 30.86, "median_pct": 16.9, "up_pct": 59.1}}, "btc_all": {"fwd_4w": {"n": 635, "mean_pct": 5.22, "up_pct": 56.7}, "fwd_13w": {"n": 626, "mean_pct": 20.61, "up_pct": 59.3}, "fwd_26w": {"n": 613, "mean_pct": 49.83, "up_pct": 63.9}}, "spx_after_since_2003": {"fwd_13w": {"n": 408, "mean_pct": 2.6, "median_pct": 3.42, "up_pct": 71.6}, "fwd_26w": {"n": 401, "mean_pct": 3.94, "median_pct": 5.69, "up_pct": 77.8}}, "breadth_adds": 35.0}
- `05:27:09` HEAT Net liquidity (2026-12-09, level 5875.3): {'1w': (101.1, 95.9), '4w': (31.0, 65.7), '13w': (18.4, 55.3), '26w': (-21.6, 28.1), '52w': (200.0, 65.9)}
- `05:27:09` HEAT Fed balance sheet (2026-12-09, level 6743.1): {'1w': (5.3, 65.2), '4w': (-15.8, 24.8), '13w': (2.5, 46.3), '26w': (17.7, 51.9), '52w': (203.8, 66.9)}
- `05:27:09` HEAT Treasury account (2026-12-09, level 867.5): {'1w': (-95.2, 99.0), '4w': (-46.9, 81.0), '13w': (-15.8, 73.0), '26w': (39.4, 29.2), '52w': (8.6, 44.9)}
- `05:27:09` HEAT Reverse repo (2026-12-09, level 0.3): {'1w': (-0.6, 72.7), '4w': (0.1, 30.0), '13w': (-0.1, 68.2), '26w': (-0.1, 65.3), '52w': (-4.7, 70.2)}
- `05:27:09` HEAT Bank reserves (2026-12-09, level 2992.3): {'1w': (86.9, 94.8), '4w': (31.7, 68.0), '13w': (1.0, 52.4), '26w': (-88.4, 25.4), '52w': (60.2, 62.0)}
- `05:27:09` HEAT Fed + ECB + BoJ, in dollars (2026-12-09, level 17044.1): {'1w': (-3.8, 42.8), '4w': (-262.0, 7.6), '13w': (-642.4, 7.0), '26w': (-754.2, 10.0), '52w': (-973.8, 13.9)}
- `05:27:09` HEAT Broad dollar index (2026-12-09, level 124.56): {'1w': (0.12, 43.4), '4w': (2.01, 9.2), '13w': (5.67, 4.6), '26w': (3.88, 19.6), '52w': (3.22, 32.8)}
- `05:27:09` HEAT Repo pressure (SOFR less IORB) (2026-12-09, level 1.0): {'1w': (-8.0, 95.1), '4w': (2.0, 23.7), '13w': (2.0, 27.8), '26w': (7.0, 12.3), '52w': (1.0, 43.0)}
- `05:27:09` HEAT Fed lending to banks (2026-12-09, level 8.87): {'1w': (-0.27, 72.7), '4w': (-0.41, 64.9), '13w': (2.96, 8.6), '26w': (2.21, 13.0), '52w': (0.45, 19.5)}
- `05:27:09` HEAT Dealers' Treasury fails (2026-12-02, level 230.08): {'1w': (31.12, 24.8), '4w': (7.06, 42.8), '13w': (20.95, 36.0), '26w': (-18.39, 65.3), '52w': (-16.11, 64.3)}
- `05:27:09` HEAT M2 money supply (2026-11-01, level 23532.8): {'1w': None, '4w': (0.0, 8.0), '13w': (0.81, 16.2), '26w': (2.07, 22.3), '52w': (5.62, 40.0)}
- `05:27:09` STUDY spx since 2013 from 2013-12-25 cuts -1.58/1.71: {'draining': (1.52, 68.2, 4.55), 'flat': (2.92, 75.5, 5.01), 'rising': (4.62, 84.9, 8.65)}
- `05:27:09` STUDY spx_since_2003 since 2003 from 2003-03-19 cuts -0.49/2.26: {'draining': (2.59, 70.2, 5.33), 'flat': (2.6, 71.6, 3.94), 'rising': (2.4, 73.5, 6.02)}
- `05:27:09` STUDY btc since 2014 from 2014-09-17 cuts -1.81/1.23: {'draining': (6.99, 46.4, 53.56), 'flat': (14.79, 60.1, 30.86), 'rising': (39.76, 71.2, 63.52)}
- `05:27:09` REL spx: 13w -0.091 52w 0.362 best lag 10 (0.363), last5y 0.329, since 2003 13w -0.382
- `05:27:09` REL btc: 13w 0.09 52w 0.216 best lag 10 (0.142), last5y 0.474, since 2003 13w 0.09
- `05:27:09` LONG 372 months 1996-01..2026-12 base_vs_net {'level_corr': 0.998, 'level_months': 288, 'yoy_corr': 0.944, 'yoy_months': 276}
- `05:27:09` ✅ public https://justhodl-dashboard-live.s3.amazonaws.com/data/liquidity-history.json: 200, 247163 bytes
- `05:27:10` ✅ public https://justhodl.ai/data/liquidity-history.json: 200, 247163 bytes
