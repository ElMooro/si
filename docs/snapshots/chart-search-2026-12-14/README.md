# Chart symbol search: restore point (2026-12-14)

Khalid, 2026-12-14 00:51 UTC: "I like tradingview search bar. Mine should be like it. Save my current search
criterias just in case we need to come back to it ..."

This folder holds the whole symbol search as it stood before the TradingView-style rebuild, at commit
`40f6cfe0` (includes the "Chart this formula" row added a few minutes earlier).

| file | what it is |
|---|---|
| `jh-uni-search.js.txt` | the search dialog: tabs (All, Stocks, Funds, Futures, Forex, Crypto, Indices, Bonds, Economy, Datasets, Stored files), the `classify()` type rules, ranking (`BENCH` table), groups, provider chips, "+ Add all" |
| `jh-tv-watchlist.js.txt` | the watchlist that search rows are added to |
| `jh-chart-catalog.js.txt` | the JustHodl catalog the dialog asks for suggestions (`JHChartCatalog.suggest`) |
| `justhodl-symdir-lambda_function.py.txt` | the server side of `/symsearch`, `/browse`, `/explorer` with its `SEARCH_POLICY` ranking |
| `chart.html-script-tags.txt` | the three script tags in chart.html that load the above (unchanged by the rebuild) |

## Revert (Git Bash, inside the si clone)

    git pull
    git checkout 40f6cfe0 -- jh-uni-search.js jh-tv-watchlist.js jh-chart-catalog.js
    git commit -m "revert chart search to the 2026-12-14 restore point [skip-ops]"
    git push

The push redeploys the site (Pages stamps `?v=` with a content hash, no cache-bust edit needed).
If the commit is ever rewritten, the `.txt` copies here are the same bytes (sha256 in `SHA256SUMS`):

    cp docs/snapshots/chart-search-2026-12-14/jh-uni-search.js.txt jh-uni-search.js

The new search library (data/search-lib/, engine justhodl-search-library, client jh-search-lib.js) is additive:
deleting the library leaves the old dialog working exactly as before, because it falls back to the
symbol directory when the library is missing.

Older restore points: `docs/snapshots/chart-search-2026-11-10/`.
