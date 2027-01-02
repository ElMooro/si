# 7045 - swap lines by central bank, Treasuries by country, the resolver, 2026-11-29T15:38+00:00

**Status:** success  
**Duration:** 8.7s  
**Finished:** 2026-11-29T15:38:39+00:00  

## Log
## 1. NY Fed swap operations

- `15:38:30` fxs-history.json.gz (written 2026-11-29 05:22): {"source": "NY Fed Markets API -- fxs", "endpoint": "https://markets.newyorkfed.org/api/fxs/all/search.json", "banked_at": "2026-08-16T15:45:41.365106+00:00", "n_rows": 1623, "earliest": "2010-05-18", "latest": "2026-11-25", "rows": "list[1623] of {'operationType': 'str', 'counterparty': 'str', 'currency': 'str', 'tradeDate': 'str', 'settlementDate': 'str', 'maturityDate': 'str', 'termInDays': 'int', 'amount': 'int', 'interestRate': 'float', 'isSmallValue': 'str', 'lastUpdated': 'str'}", "refreshed_at": "2026-11-29T05:22:43+00:00"}
- `15:38:30`   1623 operations; fields ['amount', 'counterparty', 'currency', 'interestRate', 'isSmallValue', 'lastUpdated', 'maturityDate', 'operationType', 'settlementDate', 'termInDays', 'tradeDate']
- `15:38:30`   first {"operationType": "U.S. Dollar Liquidity Swap", "counterparty": "European Central Bank", "currency": "USD", "tradeDate": "2010-12-22", "settlementDate": "2010-12-23", "maturityDate": "2011-01-06", "termInDays": 14, "amount": 75000000, "interestRate": 1.17, "isSmallValue": "", "lastUpdated": "2010-12-22 09:00:00"}
- `15:38:30`   last  {"operationType": "U.S. Dollar Liquidity Swap", "counterparty": "Swiss National Bank", "currency": "USD", "tradeDate": "2026-11-25", "settlementDate": "2026-11-27", "maturityDate": "2026-12-03", "termInDays": 6, "amount": 1000000.0, "interestRate": 4.13, "isSmallValue": "", "lastUpdated": "2026-11-27 16:00:00"}
- `15:38:30`   tradeDate from 2010-05-18 to 2026-11-25
- `15:38:30`   by counterparty: [('European Central Bank', 847), ('Bank of Japan', 441), ('Swiss National Bank', 125), ('Bank of England', 109), ('Monetary Authority of Singapore', 39), ('Bank of Canada', 21), ('Banco de Mexico', 14), ('Danmarks Nationalbank', 10), ('Bank of Korea', 9), ('Reserve Bank of Australia', 4), ('Norges Bank', 4)]
- `15:38:30`   currency {'USD': 1575, 'EUR': 9, 'JPY': 10, 'GBP': 11, 'CHF': 9, 'CAD': 9} | operationType {'U.S. Dollar Liquidity Swap': 1575, 'Non-U.S. Dollar Liquidity Swap': 48}
- `15:38:30`   by year {'2010': 25, '2011': 40, '2012': 88, '2013': 51, '2014': 39, '2015': 56, '2016': 85, '2017': 93, '2018': 80, '2019': 85, '2020': 401, '2021': 114, '2022': 90, '2023': 99, '2024': 94, '2025': 91, '2026': 92}
- `15:38:30`   not yet matured today: [('European Central Bank', 117000000, '2026-11-27', '2026-12-03', 'USD'), ('Swiss National Bank', 1000000.0, '2026-11-27', '2026-12-03', 'USD')]
- `15:38:30`   largest dollars outstanding by counterparty (as the operations add up): [('Bank of Japan', 225839000000, '2020-05-27'), ('European Central Bank', 144981400000, '2020-06-10'), ('Bank of England', 37700000350, '2020-04-02'), ('Bank of Korea', 18787000000, '2020-05-08'), ('Swiss National Bank', 11403000000, '2020-04-20'), ('Monetary Authority of Singapore', 10028000000, '2020-05-27'), ('Banco de Mexico', 6590000000, '2020-04-08'), ('Norges Bank', 5400000000, '2020-04-27'), ('Danmarks Nationalbank', 5290000000, '2020-04-17'), ('Reserve Bank of Australia', 1170000000, '2020-05-01'), ('Bank of Canada', 60000, '2022-02-07')]
- `15:38:30` fxs_all.json.gz (written 2026-11-29 02:29): {"family": "fxs_all", "endpoint": "/fxs/all/search.json?startDate=2000-01-01", "as_of": "2026-11-29T02:29:39+00:00", "hist_mark": "nyfed-hist-v1b ops4963", "n_hint": 3083, "payload": {"fxSwaps": {"operations": "list"}}}
- `15:38:30`   no list of operations found
## 2. Treasuries by country

- `15:38:31` top keys: ['additional_independent_votes', 'call', 'calls_eligible', 'composite_tic_stress', 'contract', 'execution_eligible', 'foreign_manifest', 'foreign_output', 'generated_at', 'holder_coverage', 'holder_splits', 'holdings_table', 'independent_evidence_root', 'individual', 'interpretation', 'legacy_preservation', 'method', 'n_holders', 'net_purchases', 'observation_date', 'quality', 'regime', 'replay', 'schema_version', 'sizing_eligible', 'source_generated_at', 'source_histories', 'top_holders', 'top_reasons', 'total_foreign_holdings', 'version']
- `15:38:31` holdings_table: {"distribution_checks": 325, "history": {"bytes": 120107, "key": "data/foreign-research/histories/a77fc00c34bdf575eb890093d2037446fc4023", "kind": "major_holders_table", "sha256": "a77fc00c34bdf575eb890093d2037446fc40238a8681b2f48c8d84747a9cf893"}, "matching_checks": 325, "months": "list[13] of 2026-09-01", "quality": {"acquired_at": "2026-11-28T21:30:13.625835+00:00", "calendar_expires_at": "2026-12-16T05:00:00+00:00", "date_represents": "monthly_period_label", "max_acquisition_age_hours": 26, "max_observation_age_days": 100, "missing_value": false, "nominal_expected_observation_month": "2026-09-01", "observation_age_days": 59, "observation_date": "2026-09-01", "observation_period_end": "2026-09-30", "publication_time_verified": false, "source_disagreement": false, "status": "fresh"}, "rows": 25}
- `15:38:31` months: ['2026-09-01', '2026-08-01', '2026-07-01', '2026-06-01', '2026-05-01', '2026-04-01', '2026-03-01', '2026-02-01', '2026-01-01', '2025-12-01', '2025-11-01', '2025-10-01', '2025-09-01']
- `15:38:31` foreign_output: {"bytes": 3253790, "key": "data/foreign-research/outputs/66e25f25feea17213a3df8e50ad5f4c56d0826d52fe658a73a70069c5d8eaef6.json", "sha256": "66e25f25feea17213a3df8e50ad5f4c56d0826d52fe658a73a70069c5d8eaef6"}
- `15:38:31` foreign_manifest: {"key": "data/foreign-research/runs/b84d51084063bb2f198b3105a9fbe9234ea347ad3afb39c0e52296b69ada4bb9.json", "sha256": "b84d51084063bb2f198b3105a9fbe9234ea347ad3afb39c0e52296b69ada4bb9"}
- `15:38:31` holder_coverage: "Selected named jurisdictions; this is not an exhaustive global ranking."
- `15:38:31` mfh.txt: 73 lines; lines 1-14:
- `15:38:31`    | 
- `15:38:31`    | 
- `15:38:31`    | 
- `15:38:31`    |                                              MAJOR FOREIGN HOLDERS OF TREASURY SECURITIES
- `15:38:31`    |                                                        (in billions of dollars)
- `15:38:31`    |                                                      HOLDINGS 1/ AT END OF PERIOD
- `15:38:31`    | 
- `15:38:31`    | 
- `15:38:31`    |                                   Jan     Dec     Nov     Oct     Sep     Aug     Jul     Jun     May     Apr     Mar     Feb     Jan
- `15:38:31`    | Country                           2023    2022    2022    2022    2022    2022    2022    2022    2022    2022    2022    2022    2022
- `15:38:31`    |                                 ------  ------  ------  ------  ------  ------  ------  ------  ------  ------  ------  ------  ------
- `15:38:31`    | 
- `15:38:31`    | Japan                           1104.4  1076.3  1082.3  1064.4  1116.4  1196.0  1230.7  1232.7  1219.9  1215.0  1229.0  1303.0  1299.9
- `15:38:31`    | China, Mainland                  859.4   867.1   870.2   877.9   901.7   938.6   939.2   938.8   951.8   976.0  1013.2  1028.7  1033.8
- `15:38:31` mfhhis01.txt: 1353 lines; lines 1-14:
- `15:38:31`    | 			MAJOR FOREIGN HOLDERS OF TREASURY SECURITIES											
- `15:38:31`    | 				    (in billions of dollars)										
- `15:38:31`    | 				HOLDINGS 1/ AT END OF PERIOD										
- `15:38:31`    | 														
- `15:38:31`    | 														
- `15:38:31`    | 	Dec	Nov	Oct	Sep	Aug	Jul	Jun	May	Apr	Mar	Feb	Jan		
- `15:38:31`    | Country	2025	2025	2025	2025	2025	2025	2025	2025	2025	2025	2025	2025		
- `15:38:31`    | 	------	------	------	------	------	------	------	------	------	------	------	------		
- `15:38:31`    | 														
- `15:38:31`    | Japan	1185.5	1202.7	1200	1189.3	1183.9	1155.4	1154.8	1142.8	1140.9	1135.1	1130.3	1079.3		
- `15:38:31`    | United Kingdom	863.1	879.8	875.4	862.5	901.3	895.9	855.6	809.4	807.6	779.2	750.3	740.2		
- `15:38:31`    | "China, Mainland"	684.4	683.9	687.7	699.2	699.7	695.6	731.4	732.7	743.6	765.4	784.3	760.8		
- `15:38:31`    | Belgium	477.3	481	465.5	463.6	451.1	425.4	430.3	415.5	411	402.1	394.7	377.7		
- `15:38:31`    | Canada	468.3	472.4	419	476.1	444	381.8	438.9	430.1	368.5	426.3	406.4	350.8		
- `15:38:31` slt1d.txt: 216 lines; lines 1-14:
- `15:38:31`    | 
- `15:38:31`    | 
- `15:38:31`    | 
- `15:38:31`    |                                                         
- `15:38:31`    |                 TABLE 1D:  U.S. Long-Term Securities Held by Foreign Residents in January 2023
- `15:38:31`    |                                               Millions of dollars
- `15:38:31`    | 
- `15:38:31`    | 
- `15:38:31`    |                                          Total U.S.           U.S.           U.S.           U.S.           U.S.
- `15:38:31`    |                                           Long-Term       Treasury         Agency      Corporate      Corporate
- `15:38:31`    |                                          Securities                         Bonds      and Other         Stocks
- `15:38:31`    |                                                                                            Bonds
- `15:38:31`    |                                          ----------       --------         ------      ---------      ---------
- `15:38:31`    | 
- `15:38:31` tic-full manifest: {
 "as_of": "2026-11-29T02:31:37+00:00",
 "engine": "justhodl-tic-full",
 "version": "1.0.0",
 "files": 8,
 "mb": 0.24,
 "failures": 4,
 "invalid_named": [
  "bcctry.txt",
  "blctry.txt",
  "netfdi.txt",
  "ticpress.txt"
 ],
 "note": "TIC banking + flows text mirror (bctype claims on foreigners, bltype liabilities, country detail, SLT, MFH) verbatim since publication; 12h refresh -- eurodollar-desk source"
}
## 3. The resolver, six of the desk's FRED series

- `15:38:32` DTWEXBGS: 1.10 s, 123792 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'mirror_points_added', 'ms', 'n', 'name', 'obs'], 5255 obs, first [['2006-01-02', 101.4155]], last [['2026-11-20', 123.5978]], source warehouse:fred-scoped/Exchange_Rates
- `15:38:33` TWEXBGSMTH: 0.44 s, 6223 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'ms', 'n', 'name', 'obs', 'provider'], 250 obs, first [['2006-01-01', 100.0]], last [['2026-10-01', 121.4781]], source warehouse:fred-scoped/Exchange_Rates
- `15:38:34` TWEXBGSANL: 0.45 s, 807 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'ms', 'n', 'name', 'obs', 'provider'], 20 obs, first [['2006-01-01', 98.6005]], last [['2025-01-01', 122.7203]], source warehouse:fred-scoped/Exchange_Rates
- `15:38:35` RBUSBIS: 0.54 s, 8746 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'ms', 'n', 'name', 'obs', 'provider'], 394 obs, first [['1994-01-01', 88.66]], last [['2026-10-01', 108.89]], source warehouse:fred-scoped/International_Data (+1 obs tail from FRED, bank healed)
- `15:38:36` TWEXMTHY: 0.54 s, 7868 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'ms', 'n', 'name', 'obs', 'provider'], 336 obs, first [['1971-01-01', 120.4]], last [['1998-12-01', 94.605]], source warehouse:fred-scoped/On_Demand
- `15:38:37` RTWVDCA684NMFRBDAL: 0.41 s, 10434 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'ms', 'n', 'name', 'obs', 'provider'], 426 obs, first [['1988-01-01', 100.0]], last [['2023-06-01', 126.0149]], source warehouse:fred-scoped/On_Demand
- `15:38:38` CCRETT01USQ661N: 0.42 s, 5818 bytes, keys ['as_of', 'cache_age_s', 'cached', 'first', 'freq', 'id', 'last', 'ms', 'n', 'name', 'obs', 'provider'], 227 obs, first [['1970-01-01', 125.9781]], last [['2026-07-01', 115.7096]], source warehouse:fred-scoped/International_Data
- `15:38:39` ✅ read only: nothing was written, invoked or changed
