# ops 7676 - SEC 2023-on, FINRA fix, Bank of England curves, library

**Status:** success  
**Duration:** 2235.0s  
**Finished:** 2026-12-13T04:34:18+00:00  

## Data

| failures | first | last | quarters | series |
|---|---|---|---|---|
|  | 2014-04-01 | 2026-09-30 | 49 | 491 |
| 1 |  |  |  |  |

## Log
## A. SEC quarters 2023 on

- `03:57:03` a run already holds the lease until 1797134684.2675326: watching it
- `03:57:03`     0 s: quarters done 12, errors {}, lease 1797134684.2675326
- `03:57:49`    46 s: quarters done 13, errors {}, lease 1797134684.2675326
- `03:58:34`    91 s: quarters done 14, errors {}, lease 1797134684.2675326
- `03:59:19`   136 s: quarters done 15, errors {}, lease 1797134684.2675326
- `04:00:04`   181 s: quarters done 16, errors {}, lease 1797134684.2675326
- `04:00:50`   226 s: quarters done 17, errors {}, lease 1797135349.5341413
- `04:01:35`   272 s: quarters done 18, errors {}, lease 1797135349.5341413
- `04:02:20`   317 s: quarters done 19, errors {}, lease 1797135349.5341413
- `04:03:05`   362 s: quarters done 20, errors {}, lease 1797135349.5341413
- `04:03:50`   407 s: quarters done 21, errors {}, lease 1797135349.5341413
- `04:04:36`   452 s: quarters done 22, errors {}, lease 1797135349.5341413
- `04:05:21`   498 s: quarters done 24, errors {}, lease 1797135349.5341413
- `04:06:06`   543 s: quarters done 25, errors {}, lease 1797135349.5341413
- `04:06:51`   588 s: quarters done 27, errors {}, lease 1797135349.5341413
- `04:07:36`   633 s: quarters done 28, errors {}, lease 1797135349.5341413
- `04:08:22`   679 s: quarters done 30, errors {}, lease 1797135349.5341413
- `04:09:07`   724 s: quarters done 31, errors {}, lease 1797135349.5341413
- `04:09:52`   769 s: quarters done 33, errors {}, lease 1797135349.5341413
- `04:10:37`   814 s: quarters done 35, errors {}, lease 1797135349.5341413
- `04:11:22`   859 s: quarters done 37, errors {}, lease 1797135349.5341413
- `04:12:08`   904 s: quarters done 39, errors {}, lease 1797135349.5341413
- `04:12:53`   950 s: quarters done 41, errors {}, lease 1797136038.4504356
- `04:13:38`   995 s: quarters done 43, errors {}, lease 1797136038.4504356
- `04:14:23`  1040 s: quarters done 46, errors {}, lease 1797136038.4504356
- `04:15:08`  1085 s: quarters done 48, errors {}, lease 1797136038.4504356
- `04:15:54`  1131 s: quarters done 49, errors {'2014_q1': "Market Activity by Security and Exchange 2014 Q1/individual_security_exchange_2014_q1.zip: no Date/Exchange column in header ['PK\\x03\\x04\\x14\\x00\\x00\\x00\\x08\\x00�m�D:�;ĝ<�\\x01D\\x11K\\x05\\t\\x00\\x00\\x00j", '2012_q1': 'Market Activity by Security and Exchange 2012 Q1/individual_security_exchange_2012_q1.zip: no Date/Exchange column in header ["PK\\x03\\x04\\x14\\x00\\x00\\x00\\x08\\x00�H�D��\'�yXZ\\x01��7\\x04\\t\\x00\\x00\\x00jan'}, lease 0
- `04:18:55` per quarter (days, columns, groups, seconds): {'2014_q2': (63, 12, 25, 17.2), '2014_q3': (64, 12, 24, 16.8), '2014_q4': (64, 12, 24, 17.0), '2015_q1': (61, 12, 24, 16.2), '2015_q2': (63, 12, 24, 17.0), '2015_q3': (64, 12, 24, 17.8), '2015_q4': (64, 12, 24, 17.8), '2016_q2': (0, 12, 0, 21.8), '2016_q3': (0, 12, 0, 21.5), '2016_q4': (0, 12, 0, 21.1), '2017_q1': (62, 12, 25, 20.6), '2017_q2': (63, 12, 24, 21.1), '2017_q3': (63, 12, 25, 23.3), '2017_q4': (63, 12, 25, 23.7), '2018_q1': (61, 12, 25, 23.3), '2018_q2': (64, 12, 26, 25.9), '2018_q3': (63, 12, 26, 27.8), '2018_q4': (63, 12, 26, 28.7), '2019_q1': (61, 12, 26, 27.9), '2019_q2': (63, 12, 26, 29.2), '2019_q3': (64, 12, 26, 29.9), '2019_q4': (64, 12, 26, 29.4), '2020_q1': (62, 12, 26, 29.6), '2020_q2': (63, 12, 26, 30.1), '2020_q3': (64, 12, 28, 30.7), '2020_q4': (64, 12, 28, 33.2), '2021_q1': (61, 12, 28, 35.4), '2021_q2': (63, 12, 28, 38.4), '2021_q3': (64, 12, 28, 40.7), '2021_q4': (64, 12, 28, 42.9), '2022_q1': (62, 12, 28, 43.2), '2022_q2': (62, 12, 28, 44.1), '2022_q3': (64, 12, 28, 37.1), '2022_q4': (63, 12, 28, 36.3), '2023_q1': (62, 12, 28, 42.7), '2023_q2': (62, 12, 28, 41.6), '2023_q3': (63, 12, 28, 43.0), '2023_q4': (63, 12, 28, 43.2), '2024_q1': (61, 12, 28, 42.4), '2024_q2': (63, 12, 28, 43.7), '2024_q3': (64, 12, 28, 45.0), '2024_q4': (64, 12, 28, 45.4), '2025_q1': (60, 12, 28, 40.7), '2025_q2': (62, 12, 28, 42.3), '2025_q3': (64, 12, 28, 44.7), '2025_q4': (64, 12, 28, 46.0), '2026_q1': (61, 12, 28, 44.5), '2026_q2': (62, 12, 28, 46.1), '2026_q3': (64, 12, 28, 49.5)}
- `04:18:55` groups: ['By exchange', 'By security type', 'Every security', 'Stocks by market-cap decile']
- `04:18:55` latest, all securities: {"all.cancel_to_trade": {"name": "All securities: Cancel-to-trade ratio", "unit": "ratio", "date": "2026-09-30", "value": 56.255872}, "all.odd_lot_rate": {"name": "All securities: Odd-lot rate (share of trades)", "unit": "%", "date": "2026-09-30", "value": 103.055101}, "all.hidden_rate": {"name": "All securities: Hidden rate (share of trades executed off the visible book)", "unit": "%", "date": "2026-09-30", "value": 32.051347}, "all.trade_to_order_vol": {"name": "All securities: Trade-to-order volume ratio", "unit": "%", "date": "2026-09-30", "value": 0.476977}, "all.odd_lot_vol_rate": {"name": "All securities: Odd-lot volume share", "unit": "%", "date": "2026-09-30", "value": 22.64659}, "all.hidden_vol_rate": {"name": "All securities: Hidden volume share", "unit": "%", "date": "2026-09-30", "value": 30.146764}, "all.cancels": {"name": "All securities: Cancels", "unit": "orders", "date": "2026-09-30", "value": 1555481671.0}, "all.hidden": {"name": "All securities: Hidden trades", "unit": "trades", "date": "2026-09-30", "value": 13042549.0}, "all.hiddenvol": {"name": "All securities: Hidden volume", "unit": "thousand shares", "date": "2026-09-30", "value": 1214954.664}, "all.littrades": {"name": "All securities: Lit trades", "unit": "trades", "date": "2026-09-30", "value": 27650121.0}, "all.litvol": {"name": "All securities: Lit trade volume", "unit": "thousand shares", "date": "2026-09-30", "value": 2815178.282}, "all.oddlots": {"name": "All securities: Odd-lot trades", "uni
- `04:18:55` OK   quarters added: 49
## B. FINRA re-assemble

- `04:21:37` finra-agg assembled_version 1.0.1
- `04:21:37` OK   finra-agg 1.0.1 re-assembled
## C. provider series boe, finra, sec-midas

- `04:21:37` started provider series for ['boe', 'finra', 'sec-midas', 'defillama', 'deribit']
- `04:24:09` boe: status built series 1517 ext None shards 19 note Bank of England: the full UK yield curves (nominal and real gilts, implied inflation, SONIA OIS, and the bank liability curve until 2021), spot and forward, daily since 1979 at whole-year maturities and month end at every published maturity, read from the Bank's own curve archives, plus the 35 datab
- `04:24:09` boe categories: [('Nominal gilt curve, daily', 88), ('Nominal gilt curve, month end', 270), ('Real (index-linked) gilt curve, daily', 76), ('Real (index-linked) gilt curve, month end', 218), ('Implied inflation curve, daily', 76), ('Implied inflation curve, month end', 218), ('SONIA (OIS) curve, daily', 58), ('SONIA (OIS) curve, month end', 210), ('Bank liability curve (stopped 2021), daily', 58), ('Bank liability curve (stopped 2021), month end', 210), ('Bank of England database (IADB)', 35)]
- `04:24:09` OK   boe rebuilt with 1517 series
- `04:24:09` finra: status built series 229 ext None shards 1 note FINRA's public OTC market data added up across every issue: weekly and monthly off-exchange and ATS (dark pool) shares and trades by summary type and NMS tier, daily Reg SHO short sale volume with its short share, short interest with days to cover, and block trading. 6 datasets; summary types are ke
- `04:24:09` finra categories: [('Weekly off-exchange and ATS volume', 72), ('Monthly off-exchange and ATS volume', 18), ('Daily short sale volume (Reg SHO)', 36), ('Short interest', 55), ('ATS block trading', 24), ('OTC block trading', 24)]
- `04:24:09` OK   finra rebuilt with 229 series
- `04:24:09` sec-midas: status built series 491 ext None shards 10 note The SEC's MIDAS market structure metrics added up across every security: daily trades, cancels, odd lots, hidden trades, order and trade volume, and the SEC's own ratios, for all securities, stocks, ETFs, each exchange and stocks by market-cap decile. 49 quarterly files from 2014_q2 to 2026_q3.
- `04:24:09` sec-midas categories: [('Every security', 18), ('By security type', 36), ('Stocks by market-cap decile', 180), ('By exchange', 257)]
- `04:24:09` OK   sec-midas rebuilt with 491 series
- `04:24:09` defillama: status built series 133 ext None shards 2 note DefiLlama's daily histories: total DeFi value locked since 2018, the 40 largest chains and 30 largest protocols, stablecoin supply by peg and for the 25 largest coins, and DEX, fee, revenue, options and perpetuals totals. Read from DefiLlama public API (api.llama.fi, stablecoins.llama.fi).
- `04:24:09` defillama categories: [('Value locked (TVL)', 1), ('Value locked by chain', 40), ('Value locked by protocol', 30), ('Stablecoins', 32), ('Stablecoins by coin', 25), ('Volume, fees and revenue', 5)]
- `04:24:09` OK   defillama rebuilt with 133 series
- `04:24:09` deribit: status built series 9 ext None shards 1 note Deribit's DVOL implied volatility indexes, daily close, high and low since 2021. Read from Deribit public API, DVOL volatility index.
- `04:24:09` deribit categories: [('Implied volatility (DVOL)', 9)]
- `04:24:09` OK   deribit rebuilt with 9 series
- `04:24:09` OK   no FINRA identifier series (229 rows)
- `04:24:09` boe sample ids: ['boe:CFMBI59', 'boe:CFMBJ84', 'boe:IUDBEDR', 'boe:IUDLNZC', 'boe:IUDMNZC', 'boe:IUDSNZC', 'boe:IUDSOIA', 'boe:IUMB482', 'boe:IUMBV34', 'boe:IUMBV42', 'boe:IUMCCTL', 'boe:IUMSOIA']
- `04:24:09` OK   boe 10-year gilt daily and SONIA listed (1517 rows)
## D. data library

- `04:34:18` FAIL library rebuilt
