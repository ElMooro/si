# 7079 - the ETF bank (issuers' own fund data): first light, 2026-11-30T04:54+00:00

**Status:** failure  
**Duration:** 425.9s  
**Finished:** 2026-11-30T05:01:26+00:00  

## Error

```
SystemExit: 1
```

## Data

| covered_tn | failed_checks | funds_exact | holdings | ran |
|---|---|---|---|---|
| 8.16 | 1 | 1296 | 271 | 2026-11-30T04:54:22+00:00 |

## Log
## The function, its code, its schedule

- `04:54:20` justhodl-etf-bank: python3.12, 1536 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T04:47:41
- `04:54:21` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'eb_parse.py']
- `04:54:21` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `04:54:21` ✅ the function and justhodl-etf-bank-daily cron(40 11 * * ? *) (UTC, target justhodl-etf-bank) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `04:54:22` ✅ manifest uploaded: 1052 entries + justhodl-etf-bank-daily cron(40 11 * * ? *); backup backups/schedule-manifest/20261130T045421Z/ in the private bucket
## First light: one run

- `04:54:22` ONE run started by hand at 04:54:22 UTC (HTTP 202)
- `05:00:58` data/warm/etf-bank/manifest.json was written 05:00:56 UTC, 393 s after the start
## What it wrote

- `05:01:04` version 1.0.0, generated 2026-11-30T05:00:55+00:00, run 392.3 s, dry False; universe 7450 funds as of 2026-11-29
- `05:01:04` ✅ the manifest is a real run's, not a dry run's
- `05:01:04` ishares   {"status": "ok", "funds_in_ledger": 528, "funds_read_now": 661, "newest_day": "2026-11-27", "funds_on_newest_day": 661, "rows_added": 636331, "restated": 0, "requests": 151, "bytes_read": 673936847, "errors": {"workbook status 400": 14, "iShares workbook sheets": 3, "workbooks read": 133}, "seconds": 383.3, "ledger_bytes": 947381}
- `05:01:05` ✅ ishares: 528 funds, newest day 2026-11-27, 133 funds with 60 days or more, 925 KB
- `05:01:05` ssga      {"status": "ok", "funds_in_ledger": 188, "funds_read_now": 188, "newest_day": "2026-11-27", "funds_on_newest_day": 3, "rows_added": 188, "restated": 0, "requests": 1, "bytes_read": 871909, "errors": {}, "seconds": 0.2, "ledger_bytes": 5745}
- `05:01:05` ✅ ssga: 188 funds, newest day 2026-11-27, 0 funds with 60 days or more, 6 KB
- `05:01:05` invesco   {"status": "ok", "funds_in_ledger": 251, "funds_read_now": 251, "newest_day": "2026-11-27", "funds_on_newest_day": 251, "rows_added": 251, "restated": 0, "requests": 373, "bytes_read": 125950, "errors": {"not this fund's document": 110, "holdings status 500": 12, "holdings left for the next run": 108}, "seconds": 3.6, "ledger_bytes": 8474}
- `05:01:05` ✅ invesco: 251 funds, newest day 2026-11-27, 0 funds with 60 days or more, 8 KB
- `05:01:05` proshares {"status": "ok", "funds_in_ledger": 191, "funds_read_now": 191, "newest_day": "2026-11-27", "funds_on_newest_day": 164, "rows_added": 102436, "restated": 0, "requests": 191, "bytes_read": 10329082, "errors": {}, "seconds": 2.9, "ledger_bytes": 1069421}
- `05:01:05` ✅ proshares: 191 funds, newest day 2026-11-27, 189 funds with 60 days or more, 1044 KB
- `05:01:05` direxion  {"status": "ok", "funds_in_ledger": 138, "funds_read_now": 138, "newest_day": "2026-11-27", "funds_on_newest_day": 138, "rows_added": 138, "restated": 0, "requests": 198, "bytes_read": 683236, "errors": {"not this fund's file": 29, "status 403": 31}, "seconds": 9.7, "ledger_bytes": 4004}
- `05:01:05` ✅ direxion: 138 funds, newest day 2026-11-27, 0 funds with 60 days or more, 4 KB
- `05:01:05` fmp       {"status": "ok", "funds_in_ledger": 7299, "funds_read_now": 7299, "newest_day": "2026-11-29", "funds_on_newest_day": 7299, "rows_added": 7299, "restated": 0, "requests": 0, "bytes_read": 0, "errors": {}, "seconds": 0.2, "ledger_bytes": 223496}
- `05:01:05` ✅ fmp: 7299 funds, newest day 2026-11-29, 0 funds with 60 days or more, 218 KB
- `05:01:05` ✅ issuers' own figures: $8.16tn in 1296 funds
## Against ETF Global's file in the warehouse

- `05:01:06` ETF Global rows on file: 229331 (['2026-10.json.gz', '2026-11.json.gz'])
- `05:01:06` IVV: ishares 2026-11-27 shares 1,158,450,000 nav 731.388835 (420 days); fmp 2026-11-29 shares 1,158,448,154 nav 731.9 (1 days) | ETF Global 2026-11-27 shares 1,159,250,000
- `05:01:06` QQQ: invesco 2026-11-27 shares 701,650,000 nav 650.449204 (1 days); fmp 2026-11-29 shares 701,649,140 nav 650.99 (1 days) | ETF Global 2026-11-27 shares 701,650,000
- `05:01:06` SPY: ssga 2026-11-25 shares 1,064,574,737 nav 716.71 (1 days); fmp 2026-11-29 shares 1,064,574,737 nav 728.32 (1 days) | ETF Global 2026-11-27 shares 1,069,232,116
- `05:01:06` TQQQ: proshares 2026-11-27 shares 609,650,000 nav 48.7521 (420 days); fmp 2026-11-29 shares 612,226,123 nav 48.85 (1 days) | ETF Global 2026-11-25 shares 600,200,000
- `05:01:06` SOXL: direxion 2026-11-27 shares 412,200,060 nav 36.57 (1 days); fmp 2026-11-29 shares 317,600,059 nav 36.57 (1 days) | ETF Global 2026-11-27 shares 412,200,060
- `05:01:06` IWM: ishares 2026-11-27 shares 278,050,000 nav 273.652033 (420 days); fmp 2026-11-29 shares 278,052,065 nav 273.79 (1 days) | ETF Global 2026-11-27 shares 277,850,000
- `05:01:06` XLK: ssga 2026-11-25 shares 678,001,797 nav 155.8 (1 days); fmp 2026-11-29 shares 678,001,797 nav 160.15 (1 days) | ETF Global 2026-11-27 shares 679,211,794
- `05:01:06` RSP: invesco 2026-11-27 shares 476,172,663 nav 218.230182 (1 days); fmp 2026-11-29 shares 476,173,060 nav 218.38 (1 days) | ETF Global 2026-11-27 shares 476,172,663
- `05:01:06` ✅ ishares: shares agree with ETF Global's within 0.5% (or a split apart) on 98.7% of 1149 fund-days
- `05:01:06` ✅ invesco: shares agree with ETF Global's within 0.5% (or a split apart) on 97.6% of 251 fund-days
- `05:01:06` ✗ proshares: shares agree with ETF Global's within 0.5% (or a split apart) on 88.0% of 1032 fund-days
- `05:01:06` ✅ direxion: shares agree with ETF Global's within 0.5% (or a split apart) on 99.3% of 136 fund-days
- `05:01:06` ssga: shares agree with ETF Global's within 0.5% (or a split apart) on 99.5% of 186 fund-days
## Holdings kept

- `05:01:24` 271 funds' holdings in the bucket: {'Direxion daily file': 138, 'iShares fund download': 133}
- `05:01:24` ✅ holdings are kept for 271 funds; no row carries an identifier column, and none stands in a ticker's place or in a name (0 found)
- `05:01:24` IVV (iShares fund download) as of 2026-11-27, shares 1158450000.0, 509 rows; first [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54, "loc": "United States", "ccy": "USD"}, {"t": "MSFT", "n": "MICROSOFT", "sector": "Information Technology", "cls": "Equity", "mv": 49265286000.0, "w": 5.81, "q": 99960000.0, "px": 492.85, "loc": "United States", "ccy": "USD"}]
- `05:01:24` SOXL (Direxion daily file) as of 2026-11-27, shares 412200060.0, 44 rows; first [{"t": "AMD", "n": "ADVANCED MICRO DEVICES", "q": 1945772.0, "px": 406.03, "mv": 790041805.16, "w": 5.9796479898}, {"t": "ADI", "n": "ANALOG DEVICES INC", "q": 1264923.0, "px": 333.105, "mv": 421352175.92, "w": 3.1891194558}]
## The run's own account

- `05:01:26` ✅ no error, timeout or memory failure in its log: []
