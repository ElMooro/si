# ops 7678 - New York Fed provider page

**Status:** success  
**Duration:** 675.2s  
**Finished:** 2026-12-13T04:50:53+00:00  

## Data

| failures |
|---|
| 1 |

## Log
## A. NY Fed fetch (all dealer series CSV + catalog)

- `04:40:18` nyfed-markets-full watched 40 s
- `04:40:18` pd_all: {'ok': True, 'bytes': 27300625, 'lines': 770294, 'catalog': 1539, 'as_of': '2026-12-13T04:39:39+00:00', 'epoch': 1797136795.5858092}
- `04:40:18` OK   dealer CSV stored (27300625 bytes, catalog 1539)
## B. provider series nyfed

- `04:40:18` started provider series for ['atlantafed', 'chicagofed', 'clevelandfed', 'nyfed', 'regionalfed']
- `04:40:48` atlantafed: status built series 95 ext None shards 1 note Atlanta Fed GDPNow (kept), wage growth tracker, sticky and flexible prices and business expectations.
- `04:40:48` atlantafed categories: [('GDPNow', 1), ('Wages', 69), ('Prices and inflation', 20), ('Activity and nowcasts', 1), ('Business surveys', 2), ('Other series', 2)]
- `04:40:48` OK   atlantafed rebuilt with 95 series
- `04:40:48` chicagofed: status built series 123 ext None shards 1 note Chicago Fed financial conditions (kept weekly since 1971), national activity, Midwest economy, retail and survey series.
- `04:40:48` chicagofed categories: [('National financial conditions', 6), ('Financial conditions and stress', 6), ('Activity and nowcasts', 93), ('Business surveys', 14), ('Jobs and labor', 1), ('Prices and inflation', 3)]
- `04:40:48` OK   chicagofed rebuilt with 123 series
- `04:40:48` clevelandfed: status built series 87 ext None shards 0 note Cleveland Fed median and trimmed-mean CPI, expected inflation 1 to 30 years, the SORCE index and financial stress parts.
- `04:40:48` clevelandfed categories: [('Financial conditions and stress', 22), ('Prices and inflation', 38), ('Business surveys', 27)]
- `04:40:48` OK   clevelandfed rebuilt with 87 series
- `04:40:48` nyfed: status built series 2384 ext None shards 6 note New York Fed markets data: every primary dealer statistics series since 1998 (2288 series, named from the NY Fed's catalog; positions, financing, fails and transactions), the five reference rates with percentiles and volumes, repo and reverse repo operations, agency MBS and Treasury operations, doll
- `04:40:48` nyfed categories: [('Reference rates (with percentiles and volume)', 40), ('Repo and reverse repo operations', 10), ('Agency MBS and Treasury operations', 13), ('Central bank liquidity swaps', 24), ('SOMA holdings (Fed balance sheet securities)', 9), ('Primary dealers: transactions', 390), ('Primary dealers: earlier reporting forms (series no longer published)', 751), ('Primary dealers: fails to deliver and receive', 288), ('Primary dealers: financing (repo, reverse repo, securities borrowed and lent)', 751), ('Primary dealers: positions', 104), ('Primary dealers: other statistics', 4)]
- `04:40:48` OK   nyfed rebuilt with 2384 series
- `04:40:48` regionalfed: status built series 3131 ext None shards 0 note Every regional Federal Reserve Bank series the platform can open: those FRED hosts for the banks, and the surveys and indexes read straight from each bank's site, grouped by bank.
- `04:40:48` regionalfed categories: [('Dallas Fed: Dollar value by state', 50), ('Dallas Fed: Other series', 123), ('Dallas Fed: Business surveys', 352), ('Dallas Fed: Activity and nowcasts', 25), ('Dallas Fed: Jobs and labor', 1698), ('Dallas Fed: Prices and inflation', 51), ('Dallas Fed: Wages', 24), ('Philadelphia Fed: Business surveys', 248), ('New York Fed: Other series', 12), ('New York Fed: Business surveys', 232), ('New York Fed: Financial conditions and stress', 1), ('Chicago Fed: Financial conditions and stress', 6), ('Chicago Fed: Activity and nowcasts', 93), ('Chicago Fed: Business surveys', 14), ('Chicago Fed: Jobs and labor', 1), ('Chicago Fed: Prices and inflation', 3), ('Atlanta Fed: Wages', 69), ('Atlanta Fed: Prices and inflation', 20), ('Atlanta Fed: Activity and nowcasts', 1), ('Atlanta Fed: Business surveys', 2), ('Atlanta Fed: Other series', 2), ('Cleveland Fed: Financial conditions and stress', 22), ('Cleveland Fed: Prices and inflation', 38), ('Cleveland Fed: Business surveys', 27), ('St. Louis Fed: Financial conditions and stress', 5), ('St. Louis Fed: Activity and nowcasts', 1), ('Kansas City Fed: Financial conditions and stress', 3), ('Kansas City Fed: Jobs and labor', 2), ('San Francisco Fed: Activity and nowcasts', 4), ('Richmond Fed: Jobs and labor', 2)]
- `04:40:48` OK   regionalfed rebuilt with 3131 series
- `04:40:48` nyfed rows 2384; sample ['lib:nyfed/ops.ambs.purchases', 'lib:nyfed/ops.ambs.sales', 'lib:nyfed/ops.repo.accepted', 'lib:nyfed/ops.repo.accepted.agency', 'lib:nyfed/ops.repo.accepted.mortgage-backed', 'lib:nyfed/ops.repo.accepted.treasury', 'lib:nyfed/ops.repo.submitted', 'lib:nyfed/ops.rrp.accepted', 'lib:nyfed/ops.rrp.accepted.agency', 'lib:nyfed/ops.rrp.accepted.mortgage-backed']
- `04:40:48` OK   nyfed lists dealer series, SOMA and the old SOFR id (2384 rows)
- `04:40:49` OK   Cleveland lists its own series and no St. Louis data (87 rows)
- `04:40:49` regionalfed rows 3131, categories 30
- `04:40:49` OK   regional Fed page lists 3131 series
## C. data library

- `04:50:53` FAIL library rebuilt
