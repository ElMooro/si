## 1. Refresh after the macro feed

**Status:** success  
**Duration:** 137.9s  
**Finished:** 2026-12-16T05:40:13+00:00  

## Data

| hot | last_as_high | median | ranked | state |
|---|---|---|---|---|
| 3 | 2025-03 | 46.4 | 44 | calm |

## Log
- `05:37:56` retime: 1 items
- `05:37:56` disable: 0 items
- `05:37:56` rule justhodl-crisis-plumbing-refresh: cron(42 15 * * ? *) -> cron(0 16 * * ? *) : [{"kind": "rule", "name": "justhodl-crisis-plumbing-refresh", "op": "retime", "status": "applied"}]
- `05:37:56` read-back: cron(0 16 * * ? *) | ENABLED | targets ['justhodl-crisis-plumbing']
- `05:37:56` ✅ bucket manifest declares cron(0 16 * * ? *) for justhodl-crisis-plumbing-refresh (backup backups/schedule-manifest/20261216T053755Z/)
## 2. Visuals engine deployed and scheduled

- `05:39:26` deployed 2026-12-16T05:39:13.000+0000, 1024 MB, 600 s
- `05:39:26` schedule justhodl-crisis-plumbing-visuals-daily: cron(5 17 * * ? *) ENABLED
- `05:39:27` ✅ bucket manifest: added justhodl-crisis-plumbing-visuals-daily (backup backups/schedule-manifest/20261216T053927Z/)
## 3. Catch-up run of the research packet

- `05:39:57` log justhodl-crisis-plumbing: INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `05:39:57` ✅ packet 2026-12-16T05:39:29.083987+00:00: 62 measurements, status {"fresh": 57, "stale_observation": 2, "unavailable": 3}
- `05:39:57` not fresh DRTSCLM: unavailable, date None
- `05:39:57` not fresh IR3TIB01JPM156N: stale_observation, date 2026-09-01
- `05:39:57` not fresh OFRFSI: unavailable, date None
- `05:39:57` not fresh USSLIND: stale_observation, date 2020-02-01
- `05:39:57` not fresh WCBSL: unavailable, date None
- `05:39:57` comparison ccc_bb: 1150.0 bp, date 2026-12-11
- `05:39:57` comparison hy_ig: 281.00 bp, date 2026-12-11
- `05:39:57` comparison obfr_iorb: -2.00 bp, date 2026-12-14
- `05:39:57` comparison sofr_iorb: -1.00 bp, date 2026-12-14
- `05:39:57` comparison usd_eur_overnight: 169.700 bp, date 2026-12-14
- `05:39:57` comparison usd_jpy_three_month: None bp, date 2026-12-11
- `05:39:57` comparison usd_three_month_eur_overnight: 192.800 bp, date 2026-12-11
## 4. First run of the visuals engine

- `05:40:13` log justhodl-crisis-plumbing-visuals: INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `05:40:13` ✅ visuals 2026-12-16T05:40:05+00:00 (8.3 s): Calm
- `05:40:13` band counts {"high": 0, "elevated": 3, "watch": 7, "normal": 10, "calm": 24}; breadth now {"m": "2026-12", "n": 36, "hot": 8.3, "median": 46.4}
- `05:40:13` sources {"STLFSI4": {"warehouse": 1719, "warehouse_first": "1993-12-31", "packet": 1719, "packet_first": "1993-12-31", "last": "2026-12-04"}, "KCFSI": {"warehouse": 442, "warehouse_first": "1990-02-01", "packet": 442, "packet_first": "1990-02-01", "last": "2026-11-01"}, "NFCI": {"warehouse": 2918, "warehouse_first": "1971-01-08", "packet": 2918, "packet_first": "1971-01-08", "last": "2026-12-04"}, "ANFCI": {"warehouse": 2918, "warehouse_first": "1971-01-08", "packet": 2918, "packet_first": "1971-01-08", "last": "2026-12-04"}, "NFCICREDIT": {"warehouse": 2918, "warehouse_first": "1971-01-08", "packet": 2918, "packet_first": "1971-01-08", "last": "2026-12-04"}, "NFCILEVERAGE": {"warehouse": 2918, "warehouse_first": "1971-01-08", "packet": 2918, "packet_first": "1971-01-08", "last": "2026-12-04"}, "NFCINONFINLEVERAGE": {"warehouse": 2918, "warehouse_first": "1971-01-08", "packet": 2918, "packet_first": "1971-01-08", "last": "2026-12-04"}, "NFCIRISK": {"warehouse": 2918, "warehouse_first": "1971-01-08", "packet": 2918, "packet_first": "1971-01-08", "last": "2026-12-04"}, "ofr_fsi:ofr_fsi": {"warehouse": 0, "warehouse_first": null, "packet": 6821, "packet_first": "2000-01-03", "last": "2026-12-10"}, "ofr_fsi:credit": {"warehouse": 0, "warehouse_first": null, "packet": 6821, "packet_first": "2000-01-03", "last": "2026-12-10"}, "ofr_fsi:equity_valuation": {"warehouse": 0, "warehouse_first": null, "packet": 6821, "packet_first": "2000-01-03", "last": "2026-12-10"}, "ofr_fsi:safe_assets": {"w
- `05:40:13` errors {}
- `05:40:13` top: DTWEXBGS Broad dollar index rank 96.6 (125.1602, 2026-12-11)
- `05:40:13` top: DTWEXAFEGS Dollar vs rich countries rank 96.6 (118.3467, 2026-12-11)
- `05:40:13` top: DTWEXEMEGS Dollar vs emerging markets rank 95.4 (133.8595, 2026-12-11)
- `05:40:13` top: sofr_iorb SOFR minus interest on reserves rank 87.1 (-1.0, 2026-12-14)
- `05:40:13` top: ccc_bb CCC-and-lower minus BB spread rank 86.0 (1150.0, 2026-12-11)
- `05:40:13` top: RECPROUSM156N Recession odds (smoothed) rank 83.6 (1.18, 2026-10-01)
- `05:40:13` riser: RECPROUSM156N rank 83.6, 3m ago 43.4
- `05:40:13` riser: BAMLH0A2HYB rank 39.8, 3m ago 3.5
- `05:40:13` riser: hy_ig rank 33.7, 3m ago 3.2
- `05:40:13` riser: NFCIRISK rank 60.6, 3m ago 30.6
- `05:40:13` riser: PERMIT rank 82.8, 3m ago 55.2
- `05:40:13` group Dollar: median 96.6, 3 of 3 hot
- `05:40:13` group Funding rates: median 81.8, 0 of 2 hot
- `05:40:13` group Yield curve: median 72.0, 0 of 2 hot
- `05:40:13` group Official stress indexes: median 58.5, 0 of 8 hot
- `05:40:13` group Bank credit: median 45.7, 0 of 5 hot
- `05:40:13` group OFR stress index and parts: median 39.7, 0 of 9 hot
- `05:40:13` group Jobs and the economy: median 30.4, 0 of 5 hot
- `05:40:13` group Credit spreads: median 28.5, 0 of 10 hot
- `05:40:13` spread hy_ig: first 1996-12, latest {"date": "2026-12-11", "value": 281.0, "packet_value": "281.00", "packet_date": "2026-12-11"}, monthly points 361
- `05:40:13` spread ccc_bb: first 1996-12, latest {"date": "2026-12-11", "value": 1150.0, "packet_value": "1150.0", "packet_date": "2026-12-11"}, monthly points 361
- `05:40:13` spread sofr_iorb: first 2018-04, latest {"date": "2026-12-14", "value": -1.0, "packet_value": "-1.00", "packet_date": "2026-12-14"}, monthly points 105
- `05:40:13` spread obfr_iorb: first 2016-03, latest {"date": "2026-12-14", "value": -2.0, "packet_value": "-2.00", "packet_date": "2026-12-14"}, monthly points 130
- `05:40:13` spread usd_eur_overnight: first 2019-10, latest {"date": "2026-12-14", "value": 169.7, "packet_value": "169.700", "packet_date": "2026-12-14"}, monthly points 87
- `05:40:13` spread usd_three_month_eur_overnight: first 2019-10, latest {"date": "2026-12-11", "value": 192.8, "packet_value": "192.800", "packet_date": "2026-12-11"}, monthly points 87
- `05:40:13` spread usd_jpy_three_month: first 2002-04, latest {"date": "2026-11-01", "value": 244.08, "packet_value": null, "packet_date": "2026-12-11"}, monthly points 296
- `05:40:13` series starting after 1996: [('ofr_fsi:ofr_fsi', '2000-01'), ('ofr_fsi:credit', '2000-01'), ('ofr_fsi:equity_valuation', '2000-01'), ('ofr_fsi:safe_assets', '2000-01'), ('ofr_fsi:funding', '2000-01'), ('ofr_fsi:volatility', '2000-01'), ('ofr_fsi:united_states', '2000-01'), ('ofr_fsi:other_advanced_economies', '2000-01'), ('ofr_fsi:emerging_markets', '2000-01'), ('BAMLEMCBPIOAS', '1998-12'), ('BAMLEM4BRRBLCRPIOAS', '1998-12'), ('DPCREDIT', '2003-01'), ('DTWEXBGS', '2006-01'), ('DTWEXAFEGS', '2006-01'), ('DTWEXEMEGS', '2006-01'), ('DEXUSEU', '1999-01'), ('SOFR', '2018-04'), ('IORB', '2021-07'), ('OBFR', '2016-03'), ('IR3TIB01JPM156N', '2002-04'), ('ECBESTRVOLWGTTRMDMNRT', '2019-10'), ('RRPONTSYD', '2003-02'), ('WTREGEN', '2002-12'), ('DFII10', '2003-01'), ('T10YIE', '2003-01')]
- `05:40:13` breadth months 372 (1996-01 .. 2026-12), recessions [['2001-04', '2001-11'], ['2008-01', '2009-06'], ['2020-03', '2020-04']]
- `05:40:13` breadth 2000-12: hot 35.1%, median 88.6
- `05:40:13` breadth 2002-09: hot 54.1%, median 91.8
- `05:40:13` breadth 2007-12: hot 25.0%, median 81.2
- `05:40:13` breadth 2008-10: hot 76.2%, median 98.2
- `05:40:13` breadth 2011-09: hot 35.0%, median 85.5
- `05:40:13` breadth 2015-12: hot 0.0%, median 66.0
- `05:40:13` breadth 2020-03: hot 40.5%, median 88.7
- `05:40:13` breadth 2022-10: hot 18.2%, median 76.0
- `05:40:13` breadth 2023-03: hot 9.5%, median 68.8
- `05:40:13` breadth 2025-04: hot 6.8%, median 61.4
- `05:40:13` ✅ public data/crisis-plumbing-visuals.json answers 200 (815562 bytes)
