# ops 7338 - the own banks on data.html, in a browser (read only)

**Status:** failure  
**Duration:** 39.8s  
**Finished:** 2026-12-07T23:18:37+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7338_own_banks_on_data_html_proof.py", line 161, in main
    page.click('#g a.card[href$="p=fundamentals-history"]')
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 16300, in click
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 124, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/page.py", line 1125, in click
    return await self._main_frame.click(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/frame.py", line 587, in click
    return await self._channel.click(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 387, in finish
    raise e from None
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 352, in finish
    result = await zone.run_async(lambda: awaitable)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 58, in run_async
    return await func()
           ^^^^^^^^^^^^
playwright._impl._errors.TimeoutError: Page.click: Timeout 30000ms exceeded.
Call log:
  - waiting for locator("#g a.card[href$=\"p=fundamentals-history\"]")
    - locator resolved to <a class="card" href="/provider.html?p=fundamentals-history">…</a>
  - attempting click action
    - waiting for element to be visible, enabled and stable
    - element is visible, enabled and stable
    - scrolling into view if needed
    - done scrolling
    - <a class="card" href="/provider.html?p=sec-edgar">…</a> intercepts pointer events
  - retrying click action
    - waiting for element to be visible, enabled and stable
    - element is visible, enabled and stable
    - scrolling into view if needed
    - done scrolling
    - <div class="fr">freshest 0.1h</div> from <a class="card" href="/provider.html?p=cftc">…</a> subtree intercepts pointer events
  - retrying click action
    - waiting 20ms
    2 × waiting for element to be visible, enabled and stable
      - element is visible, enabled and stable
      - scrolling into view if needed
      - done scrolling
      - <a class="card" href="/provider.html?p=sec-edgar">…</a> intercepts pointer events
    - retrying click action
      - waiting 100ms
    14 × waiting for element to be visible, enabled and stable
       - element is visible, enabled and stable
       - scrolling into view if needed
       - done scrolling
       - <a class="card" href="/provider.html?p=sec-edgar">…</a> intercepts pointer events
     - retrying click action
       - waiting 500ms
       - waiting for element to be visible, enabled and stable
       - element is visible, enabled and stable
       - scrolling into view if needed
       - done scrolling
       - <div class="nm">Bank of England — IADB</div> from <a class="card" href="/provider.html?p=boe">…</a> subtree intercepts pointer events
     - retrying click action
       - waiting 500ms
       - waiting for element to be visible, enabled and stable
       - element is visible, enabled and stable
       - scrolling into view if needed
       - done scrolling
       - <div class="fr">freshest 0.1h</div> from <a class="card" href="/provider.html?p=cftc">…</a> subtree intercepts pointer events
     - retrying click action
       - waiting 500ms
       - waiting for element to be visible, enabled and stable
       - element is visible, enabled and stable
       - scrolling into view if needed
       - done scrolling
       - <a class="card" href="/provider.html?p=sec-edgar">…</a> intercepts pointer events
     - retrying click action
       - waiting 500ms
    - waiting for element to be visible, enabled and stable
    - element is visible, enabled and stable
    - scrolling into view if needed
    - done scrolling
    - <a class="card" href="/provider.html?p=sec-edgar">…</a> intercepts pointer events
  - retrying click action
    - waiting 500ms
    - waiting for element to be visible, enabled and stable
    - element is visible, enabled and stable
    - scrolling into view if needed
    - done scrolling
    - <div class="nm">Bank of England — IADB</div> from <a class="card" href="/provider.html?p=boe">…</a> subtree intercepts pointer events
  - retrying click action
    - waiting 500ms


```

## Log
## 1. the catalog

- `23:17:58` the catalog was written 2026-12-07 22:20 UTC (its own stamp: 2026-12-07T22:13:21+00:00); 110 providers; totals {"providers": 110, "datasets": 960779, "keys": 2835216, "bytes": <account>, "gb": 619.59}
- `23:17:58` ✅ the six own banks are in the catalog: ['fundamentals-history', 'taiwan-revenue', 'china-money', 'korea-trade', 'rents-housing', 'borrow-cost']
- `23:17:58`    fundamentals-history   {"slug": "fundamentals-history", "name": "Fundamentals history - companies' own SEC filings (our bank)", "api": "our bank, built from the SEC's company facts (no provider is asked)", "datasets": 4218, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 4218, "total_bytes": 91568403, "total_mb": 91.57, "hot_feeds": 0, "seri
- `23:17:58`    taiwan-revenue         {"slug": "taiwan-revenue", "name": "Taiwan - monthly company sales (Market Observation Post System)", "api": "mopsov.twse.com.tw (open government data)", "datasets": 505, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 505, "total_bytes": 30757479, "total_mb": 30.76, "hot_feeds": 0, "series_count": null, "catalog_note"
- `23:17:58`    china-money            {"slug": "china-money", "name": "People's Bank of China - money and credit", "api": "pbc.gov.cn (the bank's own monthly tables)", "datasets": 3, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 3, "total_bytes": 37270, "total_mb": 0.04, "hot_feeds": 0, "series_count": null, "catalog_note": null, "freshest_h": 11.0}
- `23:17:58`    korea-trade            {"slug": "korea-trade", "name": "Korea - monthly exports by product (trade ministry)", "api": "motir.go.kr (the ministry's monthly release)", "datasets": 3, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 3, "total_bytes": 11238, "total_mb": 0.01, "hot_feeds": 0, "series_count": null, "catalog_note": null, "freshest_h"
- `23:17:58`    rents-housing          {"slug": "rents-housing", "name": "Rents and housing - BLS research rents and the system's own series", "api": "bls.gov research workbook + the system's series store", "datasets": 4, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 4, "total_bytes": 98496, "total_mb": 0.1, "hot_feeds": 0, "series_count": null, "catalog_
- `23:17:58`    borrow-cost            {"slug": "borrow-cost", "name": "Borrow cost - shortable stocks (published excerpt)", "api": "the broker's public file of shortable stocks; the whole table stays closed", "datasets": 1, "datasets_target": null, "coverage_pct": null, "coverage_note": null, "coverage_basis": null, "denied_source_side": null, "unit": "keys", "n_keys": 1, "total_bytes": 74811, "total_mb": 0.07, "hot_feeds": 0, "series_count": null, "cata
## 2. each bank's own provider document

- `23:17:58`    fundamentals-history   fields {"slug": "fundamentals-history", "name": "Fundamentals history - companies' own SEC filings (our bank)", "api": "our bank, built from the SEC's company facts (no provider is asked)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 4218, "derived": null, "total_bytes": 91568403, "total_mb": 91.57, "freshest_h": 2.0, "series": "dict of 3", "page_size": 500, "n_pages": 9, "keys": "list of 100"}
- `23:17:58`    taiwan-revenue         fields {"slug": "taiwan-revenue", "name": "Taiwan - monthly company sales (Market Observation Post System)", "api": "mopsov.twse.com.tw (open government data)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 505, "derived": null, "total_bytes": 30757479, "total_mb": 30.76, "freshest_h": 11.7, "series": null, "page_size": 500, "n_pages": 1, "keys": "list of 100"}
- `23:17:58`    china-money            fields {"slug": "china-money", "name": "People's Bank of China - money and credit", "api": "pbc.gov.cn (the bank's own monthly tables)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 3, "derived": null, "total_bytes": 37270, "total_mb": 0.04, "freshest_h": 11.0, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 3"}
- `23:17:58`    korea-trade            fields {"slug": "korea-trade", "name": "Korea - monthly exports by product (trade ministry)", "api": "motir.go.kr (the ministry's monthly release)", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 3, "derived": null, "total_bytes": 11238, "total_mb": 0.01, "freshest_h": 5.8, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 3"}
- `23:17:58`    rents-housing          fields {"slug": "rents-housing", "name": "Rents and housing - BLS research rents and the system's own series", "api": "bls.gov research workbook + the system's series store", "engines": "list of 1", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 4, "derived": null, "total_bytes": 98496, "total_mb": 0.1, "freshest_h": 5.6, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 4"}
- `23:17:58`    borrow-cost            fields {"slug": "borrow-cost", "name": "Borrow cost - shortable stocks (published excerpt)", "api": "the broker's public file of shortable stocks; the whole table stays closed", "engines": "list of 2", "as_of": "2026-12-07T22:13:21+00:00", "n_keys": 1, "derived": null, "total_bytes": 74811, "total_mb": 0.07, "freshest_h": 2.4, "series": null, "page_size": 500, "n_pages": 0, "keys": "list of 1"}
## 3. data.html in a browser

- `23:17:59` installing playwright
- `23:18:04` ✅ desk: data.html draws 110 provider cards; totals ['110 PROVIDERS', '960,779 DATASETS / FILES', '2,835,216 S3 KEYS', '619.59 GB WARM + HOT', '5 ORPHAN', '6 CANCEL']
- `23:18:04` ✅ desk: the six own banks each have a card
- `23:18:04`    fundamentals-history card: Fundamentals history - companies' own SEC filings (our bank) | our bank, built from the SEC's company facts (no provider is asked) | 4218 keys | 91.57 MB | freshest 2h
- `23:18:04`    taiwan-revenue card: Taiwan - monthly company sales (Market Observation Post System) | mopsov.twse.com.tw (open government data) | 505 keys | 30.76 MB | freshest 11.7h
- `23:18:04`    china-money card: People's Bank of China - money and credit | pbc.gov.cn (the bank's own monthly tables) | 3 keys | 0.04 MB | freshest 11h
- `23:18:04`    korea-trade card: Korea - monthly exports by product (trade ministry) | motir.go.kr (the ministry's monthly release) | 3 keys | 0.01 MB | freshest 5.8h
- `23:18:04`    rents-housing card: Rents and housing - BLS research rents and the system's own series | bls.gov research workbook + the system's series store | 4 keys | 0.1 MB | freshest 5.6h
- `23:18:04`    borrow-cost card: Borrow cost - shortable stocks (published excerpt) | the broker's public file of shortable stocks; the whole table stays closed | 1 keys | 0.07 MB | freshest 2.4h
- `23:18:04` ✗ desk: nothing is wider than the screen (177 px over)
- `23:18:05` ✅ desk: the card opens its provider page: Fundamentals history - companies' own SEC filings (our bank); API: our bank, built from the SEC's company facts (no provider is asked) · Referenced collectors: justhodl-fundamentals-history; status Catalogue producer: justhodl-provider-catalog. 4218 indexed keys; 9 continuation pages. Counts describe the published catalogue, not verified source freshness.
- `23:18:05`    desk provider page: 100 files listed (100 of 100 keys in this selected page. Filters apply to this page only.); first ["data/warm/fundamentals-history/panel.json.gz live 2871280 2 ", "data/fundamentals-history.json live 365890 2 ", "data/warm/fundamentals-history/_state.json.gz live 146742 2 "]; series: This provider has no reviewed series-extractor page contract. All catalogue pages and returned metadata remain available above. 
- `23:18:05` ✅ desk: the provider page is not wider than the screen (0 px over)
- `23:18:05` ✅ desk: no script error
- `23:18:07` ✅ phone: data.html draws 110 provider cards; totals ['110 PROVIDERS', '960,779 DATASETS / FILES', '2,835,216 S3 KEYS', '619.59 GB WARM + HOT', '5 ORPHAN', '6 CANCEL']
- `23:18:07` ✅ phone: the six own banks each have a card
- `23:18:07`    fundamentals-history card: Fundamentals history - companies' own SEC filings (our bank) | our bank, built from the SEC's company facts (no provider is asked) | 4218 keys | 91.57 MB | freshest 2h
- `23:18:07`    taiwan-revenue card: Taiwan - monthly company sales (Market Observation Post System) | mopsov.twse.com.tw (open government data) | 505 keys | 30.76 MB | freshest 11.7h
- `23:18:07`    china-money card: People's Bank of China - money and credit | pbc.gov.cn (the bank's own monthly tables) | 3 keys | 0.04 MB | freshest 11h
- `23:18:07`    korea-trade card: Korea - monthly exports by product (trade ministry) | motir.go.kr (the ministry's monthly release) | 3 keys | 0.01 MB | freshest 5.8h
- `23:18:07`    rents-housing card: Rents and housing - BLS research rents and the system's own series | bls.gov research workbook + the system's series store | 4 keys | 0.1 MB | freshest 5.6h
- `23:18:07`    borrow-cost card: Borrow cost - shortable stocks (published excerpt) | the broker's public file of shortable stocks; the whole table stays closed | 1 keys | 0.07 MB | freshest 2.4h
- `23:18:07` ✗ phone: nothing is wider than the screen (521 px over)
