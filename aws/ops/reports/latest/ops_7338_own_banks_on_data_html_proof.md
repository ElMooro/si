# ops 7338 - the own banks on data.html, in a browser (read only)

**Status:** success  
**Duration:** 0.5s  
**Finished:** 2026-12-07T23:16:25+00:00  

## Data

| failures | status | waiting |
|---|---|---|
| 0 | WAITING | 1 |

## Log
## 1. the catalog

- `23:16:25` the catalog was made ; 110 providers; totals {"providers": 110, "datasets": 960779, "keys": 2835216, "bytes": <account>, "gb": 619.59}
- `23:16:25` ⚠ the catalog is from before the six were added (its engine runs at 22:13 UTC): the cards cannot be there yet
- `23:16:25`    fundamentals-history   {"slug": "fundamentals-history", "name": "Fundamentals history - companies' own SEC filings (our bank)", "api": "our bank, built from the SEC's company facts (no provider is asked)", "datasets": 4218, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 4218, "total_bytes": 91568403, "total_mb": 91.57, "hot_feeds": 0, "seri
- `23:16:25`    taiwan-revenue         {"slug": "taiwan-revenue", "name": "Taiwan - monthly company sales (Market Observation Post System)", "api": "mopsov.twse.com.tw (open government data)", "datasets": 505, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 505, "total_bytes": 30757479, "total_mb": 30.76, "hot_feeds": 0, "series_count": null, "catalog_note"
- `23:16:25`    china-money            {"slug": "china-money", "name": "People's Bank of China - money and credit", "api": "pbc.gov.cn (the bank's own monthly tables)", "datasets": 3, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 3, "total_bytes": 37270, "total_mb": 0.04, "hot_feeds": 0, "series_count": null, "catalog_note": null, "freshest_h": 11.0}
- `23:16:25`    korea-trade            {"slug": "korea-trade", "name": "Korea - monthly exports by product (trade ministry)", "api": "motir.go.kr (the ministry's monthly release)", "datasets": 3, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 3, "total_bytes": 11238, "total_mb": 0.01, "hot_feeds": 0, "series_count": null, "catalog_note": null, "freshest_h"
- `23:16:25`    rents-housing          {"slug": "rents-housing", "name": "Rents and housing - BLS research rents and the system's own series", "api": "bls.gov research workbook + the system's series store", "datasets": 4, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 4, "total_bytes": 98496, "total_mb": 0.1, "hot_feeds": 0, "series_count": null, "catalog_
- `23:16:25`    borrow-cost            {"slug": "borrow-cost", "name": "Borrow cost - shortable stocks (published excerpt)", "api": "the broker's public file of shortable stocks; the whole table stays closed", "datasets": 1, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 1, "total_bytes": 74811, "total_mb": 0.07, "hot_feeds": 0, "series_count": null, "cata
## 2. each bank's own provider document

- `23:16:25`    fundamentals-history   fields {"slug": "fundamentals-history", "name": "Fundamentals history - companies' own SEC filings (our bank)", "api": "our bank, built from the SEC's company facts (no provider is asked)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 4218, "derived": null, "total_bytes": 91568403, "total_mb": 91.57, "freshest_h": 2.0, "series": "dict of 3", "page_size": 500, "n_pages": 9, "keys": "list of 100"}
- `23:16:25`    taiwan-revenue         fields {"slug": "taiwan-revenue", "name": "Taiwan - monthly company sales (Market Observation Post System)", "api": "mopsov.twse.com.tw (open government data)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 505, "derived": null, "total_bytes": 30757479, "total_mb": 30.76, "freshest_h": 11.7, "series": null, "page_size": 500, "n_pages": 1, "keys": "list of 100"}
- `23:16:25`    china-money            fields {"slug": "china-money", "name": "People's Bank of China - money and credit", "api": "pbc.gov.cn (the bank's own monthly tables)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 3, "derived": null, "total_bytes": 37270, "total_mb": 0.04, "freshest_h": 11.0, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 3"}
- `23:16:25`    korea-trade            fields {"slug": "korea-trade", "name": "Korea - monthly exports by product (trade ministry)", "api": "motir.go.kr (the ministry's monthly release)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 3, "derived": null, "total_bytes": 11238, "total_mb": 0.01, "freshest_h": 5.8, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 3"}
- `23:16:25`    rents-housing          fields {"slug": "rents-housing", "name": "Rents and housing - BLS research rents and the system's own series", "api": "bls.gov research workbook + the system's series store", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 4, "derived": null, "total_bytes": 98496, "total_mb": 0.1, "freshest_h": 5.6, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 4"}
- `23:16:25`    borrow-cost            fields {"slug": "borrow-cost", "name": "Borrow cost - shortable stocks (published excerpt)", "api": "the broker's public file of shortable stocks; the whole table stays closed", "engines": "list of 2", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 1, "derived": null, "total_bytes": 74811, "total_mb": 0.07, "freshest_h": 2.4, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 1"}
## 3. data.html in a browser

- `23:16:25` not opened: the catalog has not been made since the six were added
## Screenshots

## Verdict

