# 7155 - justhodl-actions-index: dry run on the runner (read-only), 2026-12-02T13:38+00:00

**Status:** success  
**Duration:** 47.8s  
**Finished:** 2026-12-02T13:39:26+00:00  

## Log
## 1. the engine's own dry run

- `13:38:51` listed 13271 (from data/warm/polygon-bank/tickers-stocks-active/latest.json.gz); 12 s; peak memory 617 MB
- `13:38:51` dividends: {"months": 296, "months_read": 296, "bank_last_written": "2026-12-01T23:17+00:00", "rows_from_the_bank": 341497, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 7518, "rows": 341497, "changed": 13271, "written": 0, "rows_kept": 341497}
- `13:38:51` splits: {"months": 321, "months_read": 321, "bank_last_written": "2026-12-01T22:09+00:00", "rows_from_the_bank": 5555, "frozen": false, "rows_from_fmp": 0, "tickers": 13271, "with_rows": 3056, "rows": 5555, "changed": 13271, "written": 0, "rows_kept": 5555}
- `13:38:51` ✅ every month file was read and nothing was refused (296 and 321 files)
- `13:38:51` ✅ a document for each of 13271 listings; 7518 have dividends, 3056 have splits
- `13:38:51` ✅ the bank is fed (2026-12-01T23:17+00:00): FMP adds nothing today
- `13:38:51` ✅ it fits the function: 12 s of 600, 617 MB of 2,048
## 2. a document beside Massive's live answer

- `13:38:52` KO: the document 95 rows 2003-06-11 .. 2026-12-01 | Massive now 95 rows | the same rows: True
- `13:38:52` AAPL: the document 58 rows 2012-08-09 .. 2026-11-12 | Massive now 58 rows | the same rows: True
- `13:38:53` MUB: the document 230 rows 2007-11-01 .. 2026-12-01 | Massive now 230 rows | the same rows: True
- `13:38:54` O: the document 277 rows 2003-11-26 .. 2026-11-30 | Massive now 277 rows | the same rows: True
- `13:38:54` NVDA: the document 57 rows 2012-11-20 .. 2026-12-02 | Massive now 57 rows | the same rows: True
- `13:38:55` JEPI: the document 78 rows 2020-07-01 .. 2026-12-01 | Massive now 78 rows | the same rows: True
- `13:38:56` BRK.B: the document 0 rows None .. None | Massive now 0 rows | the same rows: True
- `13:38:56` TSLA: the document 0 rows None .. None | Massive now 0 rows | the same rows: True
- `13:38:57` SPY: the document 94 rows 2003-03-21 .. 2026-09-18 | Massive now 94 rows | the same rows: True
- `13:38:58` T: the document 95 rows 2003-07-08 .. 2026-10-09 | Massive now 95 rows | the same rows: True
- `13:38:58` ✅ dividends: 10 of 10 documents are Massive's live answer, row for row (one may differ by a row declared today)
- `13:39:11` AAPL splits: the document [('2000-06-21', 1, 2), ('2005-02-28', 1, 2), ('2014-06-09', 1, 7), ('2020-08-31', 1, 4)] | Massive now [('1987-06-16', 1, 2), ('2000-06-21', 1, 2), ('2005-02-28', 1, 2), ('2014-06-09', 1, 7), ('2020-08-31', 1, 4)] | the same since June 1993: True
- `13:39:11` NVDA splits: the document [('2006-04-07', 1, 2), ('2007-09-11', 2, 3), ('2021-07-20', 1, 4), ('2024-06-10', 1, 10)] | Massive now [('2006-04-07', 1, 2), ('2007-09-11', 2, 3), ('2021-07-20', 1, 4), ('2024-06-10', 1, 10)] | the same since June 1993: True
- `13:39:12` GOOGL splits: the document [('2022-07-18', 1, 20)] | Massive now [('2022-07-18', 1, 20)] | the same since June 1993: True
- `13:39:12` TSLA splits: the document [('2020-08-31', 1, 5), ('2022-08-25', 1, 3)] | Massive now [('2020-08-31', 1, 5), ('2022-08-25', 1, 3)] | the same since June 1993: True
- `13:39:12` ✅ splits: 4 of 4 documents are Massive's live answer since June 1993 (the bank's months begin there)
## 3. the stand-in answering from the documents

- `13:39:13` ✅ corporate-actions' question: the stand-in gives 95 rows (2003-06-11 .. 2026-12-01); Massive now 95; the same rows: True, in the same order: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `13:39:14` ✅ asset-compass' question: the stand-in gives 5 rows (2025-12-01 .. 2026-12-01); Massive now 5; the same rows: True, in the same order: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `13:39:14` ✅ gap-metrics' question: the stand-in gives 13 rows (2025-12-01 .. 2026-12-01); Massive now 13; the same rows: True, in the same order: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `13:39:15` ✅ a company that pays nothing: the stand-in gives 0 rows; Massive now 0; the same rows: True, in the same order: True; {'source': 'shelf dividends', 'as_of': '2026-12-02', 'built_from': ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]}
- `13:39:16` ✅ corporate-actions' splits question: the stand-in gives 4 rows (2006-04-07 .. 2024-06-10); Massive now 4; the same rows: True, in the same order: True; {'source': 'shelf splits', 'as_of': '2026-12-02', 'built_from': ["polygon-bank splits (Massive's own rows, months since 1993-06)"]}
## 4. the day the bank is frozen (ten days from now, nothing written)

- `13:39:25` dividends: frozen True; FMP would add 26 rows to 25 tickers, dated 2026-12-02 .. 2026-12-31; e.g. [('AGM.A', '2026-12-15', 1.6), ('AKO.A', '2026-12-11', 0.19099), ('AKO.B', '2026-12-11', 0.21114), ('BCPC', '2026-12-31', 0.3984), ('BF.A', '2026-12-07', 0.2356), ('BF.B', '2026-12-07', 0.2356), ('COWS', '2026-12-29', 0.051731), ('GEF.B', '2026-12-17', 0.92), ('GTN.A', '2026-12-15', 0.08), ('ICL', '2026-12-02', 0.04881)]
- `13:39:25` ✅ dividends: only rows dated after the bank's last day (2026-12-01), and few of them while Massive is still feeding it
- `13:39:26` splits: frozen True; FMP would add 0 rows to 0 tickers, dated None .. None; e.g. []
- `13:39:26` ✅ splits: only rows dated after the bank's last day (2026-12-01), and few of them while Massive is still feeding it
- `13:39:26` ✅ DRY RUN CLEAN
