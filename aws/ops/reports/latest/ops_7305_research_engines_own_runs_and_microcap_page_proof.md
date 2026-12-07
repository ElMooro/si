# ops 7305 - the four research engines after their own runs, and the microcap page's borrow columns (read only)

**Status:** failure  
**Duration:** 1.9s  
**Finished:** 2026-12-07T23:55:07+00:00  

## Error

```
SystemExit: 1
```

## Log
## 1. the site serves the changed files

- `23:55:06` ✅ /jh-microcap-observations.js is served with the change
- `23:55:06` ✅ /microcap-float-squeeze.html is served with the change
## 2. what each engine has published since its deploy

- `23:55:07` its price step, as it has been: 179 of 600 records carry price rows; what its requests met: {"quote: not_requested_original_universe_gate": 600, "historical-price-eod/full: not_requested_original_nominal_gate": 421, "historical-price-eod/full: received": 179}
- `23:55:07` ✅ microcap float squeeze 1.2.0, generated 2026-12-07T22:01: borrow context read (None) - 600 tickers asked, 596 with a reading, 5 at 10% or more, 0 at 50% or more, 1 scarce; table of 2026-12-07
- `23:55:07` ✅ its research is as it was: no borrow rate, score, call or size on any of 600 records (596 carry a reading as context)
- `23:55:07` ✅ it names the shared reader among the files that made the document
- `23:55:07` public source files referenced by its records: 179 (the broker's table is not one of them: no reference to it exists in the document: False)
- `23:55:07` ✗ the document names no key of the closed table
- `23:55:07` ✅ squeeze pre-trigger 2.1.0, generated 2026-12-07T23:32: borrow context descriptive_excerpt, day 2026-12-07, 4 boards (dearest 120, falling 120, rising 120, scarce 120), flags False: True
- `23:55:07` ✅ Asia leads 1.5.0, generated 2026-12-07T14:01: Taiwan company sales ok True (None), month 2026-10; Taiwan's hardware chain billed NT$4,420bn in 2026-10, +66.0% on the year (53 of 54 companies growing, growth quickening).
- `23:55:07` ✅ boom stage 1.8.0: the TW-semis pair stands on 'Taiwan chip companies' monthly sales on the year, 2026-10 (foundry, chip design, memory, packaging and test; as filed)' (61.83% on the year), stage EARLY_PRICE_LED; filed-sales context: month 2026-10, chip companies 61.83% (None)
- `23:55:07` ✅ Taiwan export orders 1.1.0: orders 2026-07 at 61.85% on the year (door: open-data platform copy; 5 months behind, stale True); production 2026-07 at 50.98% (door: open-data platform copy; stale True); document stale True
- `23:55:07` its headline: Taiwan export orders 56.16% YoY (3mma), semiconductor production 43.99% YoY — the global tech supply chain's forward pulse. STALE: the newest month is 5 months old (2026-07).
- `23:55:07` ✅ APAC flows 1.2.1: the Taiwan block is filled again - as of 2026-07, orders 56.16%, production 43.99%, 5 months behind, stale True, door open-data platform copy
- `23:55:07` canary grid: Taiwan export orders (tech-demand lead) | available False | stale — latest reading is 132d old (>95d); excluded to keep the grid forward-loo | latest None | stale None
- `23:55:07` canary grid: Taiwan semiconductor production (chip cycle) | available False | stale — latest reading is 132d old (>95d); excluded to keep the grid forward-loo | latest None | stale None
## 3. microcap-float-squeeze.html in a browser

- `23:55:07` ✗ 1 checks failed before the browser step
