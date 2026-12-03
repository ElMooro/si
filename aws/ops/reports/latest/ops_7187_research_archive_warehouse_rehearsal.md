# 7187 - the research archive with the warehouse as a named provider: rehearsal (read-only), 2026-12-03T00:55+00:00

**Status:** success  
**Duration:** 21.0s  
**Finished:** 2026-12-03T00:55:37+00:00  

## Data

| a | b | c | massive_questions | same_close | same_session | universe |
|---|---|---|---|---|---|---|
| 197 | 197 | 197 | 199 | 193 | 197 | 198 |

## Log
## 1. the report's own universe (from its last run)

- `00:55:17` last run 2026-12-02T16:35:08.955123+00:00: universe 198 stocks, 198 retained, errors {}
- `00:55:17` the last run's providers: ['polygon']
## 2. three collections

- `00:55:23` A  Massive answers: retained 198 of 198 ({'polygon': 198}); Massive asked 198 times; collector errors {}; compiled 197; compiler errors {'SQ': 'INVALID_SOURCE_RESPONSE'}
- `00:55:31` B  Massive refuses: retained 197 of 198 ({'warehouse': 197}); Massive asked 198 times; collector errors {'SQ': 'HTTP_403'}; compiled 197; compiler errors {}
- `00:55:37` C  the warehouse first: retained 198 of 198 ({'warehouse': 197, 'polygon': 1}); Massive asked 1 times; collector errors {}; compiled 197; compiler errors {'SQ': 'INVALID_SOURCE_RESPONSE'}
- `00:55:37` ✅ A: 197 of 198 compiled, every original Polygon's own
- `00:55:37` ✅ B: 197 compiled from the warehouse (A: 197); every original under the name warehouse; missing against A: []
- `00:55:37` ✅ C: Massive asked 1 times for 198 stocks; 197 compiled
- `00:55:37` ✅ B: nothing was retained under Polygon's name (198 objects, all under data/evidence/warehouse/ or coingecko)
## 3. A beside B, stock by stock

- `00:55:37` 197 stocks in both; the same session on 197; the same close (0.1%) and the same changes (0.15 points) on 193
- `00:55:37`    apart: FDX  session 2026-12-01 / 2026-12-01  close 322.5 / 322.5  widest change gap 28.533 points  history 276 / 276 rows
- `00:55:37`    apart: CMCSA  session 2026-12-01 / 2026-12-01  close 25.35 / 25.35  widest change gap 5.725 points  history 276 / 276 rows
- `00:55:37`    apart: HON  session 2026-12-01 / 2026-12-01  close 233.86 / 233.86  widest change gap 5.719 points  history 276 / 276 rows
- `00:55:37`    apart: BRK.B  session 2026-12-01 / 2026-12-01  close 573.72 / 574.46  widest change gap 0.147 points  history 276 / 276 rows
- `00:55:37` ✅ the warehouse carries the same session as Massive on 197 of 197
- `00:55:37` ✅ the same close and changes on 193 of 197
- `00:55:37` volume, warehouse over Massive: median 0.998, tenth 0.941, ninetieth 1.000
- `00:55:37` B: 197 of 197 rows fresh; the wording of a row: price_kind = completed ET daily close from the warehouse end-of-day files
- `00:55:37` B: the files named by the answers: ['fmp-price-bank', 'fmp-price-bank+day-files+forming-bar', 'fmp-price-bank+forming-bar']
## 4. the replay checks on B

- `00:55:37` ✅ the engine's replay check accepts all 198 originals
- `00:55:37` ✅ the sector engines' check accepts every warehouse original (refused: [])
- `00:55:37` ✅ a warehouse answer under Polygon's name is refused by the compiler: response origin differs from the provider named
- `00:55:37` an original's address as it would be published: https://justhodl-dashboard-live.s3.amazonaws.com/data/warm/fmp/historical-price-eod-full/AAPL.json.gz?symbol=AAPL&range=2025-10-27_2026-12-01&sort=desc&limit=50000
## 5. what would be kept each day

- `00:55:37` warehouse originals: 197 objects, 1198.9 KB in all compressed (median 6.2 KB, largest 7.2 KB) - about 312 MB a year at one a weekday
- `00:55:37` stand-in version 1.5.0; the switch read by this runner says: auto
- `00:55:37` ✅ clean
