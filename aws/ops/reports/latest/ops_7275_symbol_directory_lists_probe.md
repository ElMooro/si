# ops 7275 - the symbol directory and Massive's ticker lists (read only), 2026-12-06 22:54 UTC

**Status:** success  
**Duration:** 10.5s  
**Finished:** 2026-12-06T22:54:20+00:00  

## Log
## 1. the lists the warehouse keeps

- `22:54:10` shelf keeps these folders: ['tickers-stocks-active']
- `22:54:10`     shelf/tickers-stocks-active: 13277 rows, written 12-06 04:21 UTC (0.8 days ago), 299798 bytes; fields ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']; identifier fields present: 0
- `22:54:10` polygon-bank keeps these folders: ['tickers-crypto', 'tickers-fx', 'tickers-indices', 'tickers-otc', 'tickers-stocks-active', 'tickers-stocks-inactive']
- `22:54:10`     polygon-bank/tickers-crypto: 625 rows, written 10-26 22:42 UTC (41.0 days ago), 11298 bytes; fields ['active', 'base_currency_name', 'base_currency_symbol', 'currency_name', 'currency_symbol', 'last_updated_utc', 'locale', 'market', 'name', 'ticker']; identifier fields present: 0
- `22:54:10`     polygon-bank/tickers-fx: 1207 rows, written 12-05 11:08 UTC (1.5 days ago), 17678 bytes; fields ['active', 'base_currency_name', 'base_currency_symbol', 'currency_name', 'currency_symbol', 'last_updated_utc', 'locale', 'market', 'name', 'ticker']; identifier fields present: 0
- `22:54:10`     polygon-bank/tickers-indices: 13492 rows, written 12-06 22:42 UTC (0.0 days ago), 119153 bytes; fields ['active', 'locale', 'market', 'name', 'source_feed', 'ticker']; identifier fields present: 0
- `22:54:11`     polygon-bank/tickers-otc: 18050 rows, written 12-05 15:50 UTC (1.3 days ago), 574499 bytes; fields ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']; identifier fields present: 2
- `22:54:11`     polygon-bank/tickers-stocks-active: 13277 rows, written 12-06 22:41 UTC (0.0 days ago), 492929 bytes; fields ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']; identifier fields present: 3
- `22:54:11`     polygon-bank/tickers-stocks-inactive: 23730 rows, written 12-05 11:07 UTC (1.5 days ago), 966846 bytes; fields ['active', 'currency_name', 'delisted_utc', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']; identifier fields present: 3
- `22:54:11` the stand-in answers these markets: ['crypto', 'fx', 'indices', 'stocks']; a list older than 45 days is not an answer
## 2. each market: the stand-in's answer beside Massive's own first page

- `22:54:13` stocks   the stand-in: 13277 rows in 14 pages ({"source": "shelf tickers-stocks-active/latest", "as_of": "2026-12-06", "listed": 13277}); types {'ETF': 5630, 'CS': 5289, 'PFD': 424, 'WARRANT': 411, 'ADRC': 379, 'FUND': 329}; exchanges 6 | Massive's own: 1000 rows on the first page, more: True; of its first page 1000 are in ours, 1000 in the same place; the fields the directory reads agree on {'name': 1000, 'type': 1000, 'primary_exchange': 1000}; no name 0
- `22:54:13`          a row of ours has fields ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type']; a row of Massive's ['active', 'currency_name', 'last_updated_utc', 'locale', 'market', 'name', 'primary_exchange', 'ticker', 'type'] (identifier fields in Massive's: 3)
- `22:54:13` otc      the stand-in has NO answer | Massive's own: 1000 rows on the first page, more: True; types ['ADRC', 'CS', 'ETF', 'FUND', 'GDR', 'OS', 'OTHER', 'PFD']
- `22:54:14` indices  the stand-in: 13492 rows in 14 pages ({"source": "polygon-bank tickers-indices/latest", "as_of": "2026-12-06", "listed": 13492}); types {'None': 13492}; exchanges 1 | Massive's own: 1000 rows on the first page, more: True; of its first page 1000 are in ours, 1000 in the same place; the fields the directory reads agree on {'name': 1000, 'type': 1000, 'primary_exchange': 1000}; no name 396
- `22:54:14`          a row of ours has fields ['active', 'locale', 'market', 'name', 'source_feed', 'ticker']; a row of Massive's ['active', 'locale', 'market', 'name', 'source_feed', 'ticker'] (identifier fields in Massive's: 0)
- `22:54:15` crypto   the stand-in: 625 rows in 1 pages ({"source": "polygon-bank tickers-crypto/latest", "as_of": "2026-10-26", "listed": 625}); types {'None': 625}; exchanges 1 | Massive's own: 625 rows on the first page, more: False; of its first page 625 are in ours, 625 in the same place; the fields the directory reads agree on {'name': 625, 'type': 625, 'primary_exchange': 625}; no name 0
- `22:54:15`          a row of ours has fields ['active', 'base_currency_name', 'base_currency_symbol', 'currency_name', 'currency_symbol', 'last_updated_utc', 'locale', 'market', 'name', 'ticker']; a row of Massive's ['active', 'base_currency_name', 'base_currency_symbol', 'currency_name', 'currency_symbol', 'last_updated_utc', 'locale', 'market', 'name', 'ticker'] (identifier fields in Massive's: 0)
- `22:54:16` fx       the stand-in: 1207 rows in 2 pages ({"source": "polygon-bank tickers-fx/latest", "as_of": "2026-12-05", "listed": 1207}); types {'None': 1207}; exchanges 1 | Massive's own: 1000 rows on the first page, more: True; of its first page 1000 are in ours, 1000 in the same place; the fields the directory reads agree on {'name': 1000, 'type': 1000, 'primary_exchange': 1000}; no name 0
- `22:54:16`          a row of ours has fields ['active', 'base_currency_name', 'base_currency_symbol', 'currency_name', 'currency_symbol', 'last_updated_utc', 'locale', 'market', 'name', 'ticker']; a row of Massive's ['active', 'base_currency_name', 'base_currency_symbol', 'currency_name', 'currency_symbol', 'last_updated_utc', 'locale', 'market', 'name', 'ticker'] (identifier fields in Massive's: 0)
## 3. the directory itself

- `22:54:16` justhodl-symdir: handler lambda_function.lambda_handler, 6144 MB, 900 s, last changed 2026-11-19T21:35, state Active
- `22:54:16`     it has a function address of its own (auth NONE)
- `22:54:17`     schedule justhodl-symdir-ustbank: cron(33 23 ? * MON-FRI *), ENABLED, input {"mode":"ustbank"}
- `22:54:17`     schedule justhodl-symdir-build: cron(40 5 * * ? *), ENABLED, input {"mode":"build"}
- `22:54:17`     schedule justhodl-symdir-codelists: cron(11 14 ? * MON-FRI *), ENABLED, input {"mode": "codelists", "fanout": {"ecb": 1, "eurostat": 4}}
- `22:54:17`     schedule justhodl-symdir-fredfresh: cron(31 23 * * ? *), ENABLED, input {"mode":"fredfresh","limit":400}
- `22:54:17`     schedule justhodl-symdir-fredupdates: cron(12 14 ? * MON-FRI *), ENABLED, input {"mode":"fredupdates"}
- `22:54:17`     schedule justhodl-symdir-warm: cron(13 14 ? * MON-FRI *), ENABLED, input {"mode":"warm"}
- `22:54:17`     schedule justhodl-symdir-titles: cron(32 23 * * ? *), ENABLED, input {"mode":"titles"}
- `22:54:18`     runs over a minute in three days (the builds): ['12-03 23:34 156 s']
- `22:54:19`     data/symdir/build-log.json: not there (NoSuchKey)
- `22:54:20`     data/symdir/_build.json: not there (NoSuchKey)
- `22:54:20`     data/symdir/manifest.json (written 12-06 05:44 UTC): version 1.10.0, instruments {"counts": {"crypto": 625, "finviz-only": 54, "fx": 1207, "indices": 13492, "otc": 18030, "stocks": 13277, "tv-dictionary": 9620}, "docs": 56305, "finviz": 11799, "identifier_relationships_qualified": false, "s": 5.9, "symbology": 10341, "symbology_status": "received_population"}, errors []
