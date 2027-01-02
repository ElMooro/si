# 7033 - Global Markets 2.0 goes live, 2026-11-29T03:38+00:00

**Status:** success  
**Duration:** 48.9s  
**Finished:** 2026-11-29T03:39:16+00:00  

## Data

| failed_checks | markets | one_off_run_utc | schedule |
|---|---|---|---|
| 0 | 51 | 2026-11-29 03:39:10 | cron(46 23 ? * * *) |

## Log
## 1. The deployed function

- `03:38:28` function: 1024 MB, 300 s, python3.12, code changed 2026-11-29T03:37:21, description: Global Markets 2.0: every stock market the warehouse prices, in dollars and local currency, with bonds, sovereign CDS, SovCISS, leading companies and what was behind the move. Reads the site's bucket only.
- `03:38:28` ✅ the function that is deployed is the 2.0 engine: its eight modules are in the zip (372 files), it reads the bucket only, 1024 MB / 300 s
## 2. Its schedule: 07:15 -> 23:46 UTC, after the banks it reads

- `03:38:28` before: cron(15 7 ? * * *) | ENABLED | tz UTC | targets ['justhodl-global-markets'] | input None
- `03:38:29` ✅ it is this engine's one trigger (no classic rule [], no other schedule []), in UTC
- `03:38:29` ✅ global-markets-sched: applied -> now cron(46 23 ? * * *) | ENABLED | targets ['justhodl-global-markets']
- `03:38:29` ✅ the declaration (live bucket and repository) names the new time: patched
## 3. One run by hand, quiet

- `03:38:29` before: desk None; the first document version 1.0.0, generated 2026-11-28T07:15:38, regime GLOBAL_BROAD_BEAR
- `03:39:10` ONE-OFF RUN at 03:39:10 UTC, 40.5 s by the clock here: function error None | {"success": true, "version": "2.0.0", "dry_run": false, "n_etfs": 15, "n_with_data": 15, "composite_regime": "GLOBAL_BROAD_BEAR", "spy_20d": -5.33, "intl_avg_20d": -3.73, "us_minus_intl_20d_pp": -1.6, "top_3": ["INDA", "EWZ", "EWU"], "alert_sent": false, "countries": 65, "with_stocks": 51, "booming": ["ARE"], "dumping": ["ARG", "CHL", "COL", "PER", "ITA", "FIN", "AUT", "POL", "TUR", "ISR", "ZAF", "JPN", "HKG", "TWN", "KOR", "IDN", "MYS", "SGP", "THA", "VNM", "AUS"], "as_of": "2026-11-27", "left_out": 1, "reads": 322, "country_documents_written": 51, "elapsed_seconds": 39.9}
- `03:39:10` ✅ the run ended well: 65 countries, 51 with a stock market, 51 country documents written, no message sent
## 4. What it wrote

- `03:39:16` ✅ the desk: global-markets-desk.v1 2.0.0, generated 2026-11-29T03:38:30+00:00, as of 2026-11-27; coverage {'by_companies': 4, 'by_fund': 11, 'by_index': 36, 'countries': 65, 'with_bond': 44, 'with_cds': 60, 'with_ciss': 13, 'with_leaders': 48, 'with_sovciss': 17, 'with_stocks': 51, 'with_why': 51}
- `03:39:16` booming ['ARE'] | dumping ['ARG', 'CHL', 'COL', 'PER', 'ITA', 'FIN', 'AUT', 'POL', 'TUR', 'ISR', 'ZAF', 'JPN', 'HKG', 'TWN', 'KOR', 'IDN', 'MYS', 'SGP', 'THA', 'VNM', 'AUS'] | left out ['^MERV'] | notes ['United States: market value not believed (above $10 trillion as filed), left out of the basket: BRK-A, BRK-B']
- `03:39:16` ✅ one document per country: 51 written (3.0 MB), the desk names 51, the state holds 51
- `03:39:16` ✅ Japan's document: 507 days of its index, 60 companies, 46 headlines, 32 releases
- `03:39:16` ✅ the first engine's document, key for key: 15 funds, regime GLOBAL_BROAD_BEAR (Only 1/15 regions positive 20d — broad risk-off), and it points at the desk
- `03:39:16` ✅ nothing its readers used is gone: fields missing from a fund's row [], keys missing []
- `03:39:16` ✅ no security identifier and no key in what was published
- `03:39:16` ✅ LIVE: the 2.0 engine is deployed, runs daily at 23:46 UTC, and its documents are in the bucket
