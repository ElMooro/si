- `16:51:01` 173 engines, 173 with the new version; not yet: []
- `16:51:01` ran since: 12, errors: []
**Status:** success  
**Duration:** 88.2s  
**Finished:** 2026-12-25T16:52:22+00:00  

## Log
- `16:52:22` grid 2026-12-25T16:25:50.174165+00:00 -> 2026-12-25T16:52:15.494555+00:00
- `16:52:22` {"key": "swiss_reserves", "name": "Swiss reserve assets (SNB, from the IMF's own file)", "sub_grid": "funding_plumbing", "lead_months": 3, "unit": "%12m", "available": true, "value": 1.39, "as_of": "2026-10-01", "age_days": 85, "stale_warning": true, "fred_series": "lib:ns-imf-money/CHE.TRGNV_REVS_USD.M", "transform": "mom", "zscore": -0.46, "stress": 60.2, "read": "Swiss reserve assets are shrinking -- the SNB leg of the global reserve composite (FRED id 
- `16:52:22` {"key": "ea_reserves", "name": "Euro-area reserve assets (ECB)", "sub_grid": "funding_plumbing", "lead_months": 3, "unit": "%12m", "available": true, "value": -8.42, "as_of": "2026-11", "age_days": 54, "stale_warning": false, "fred_series": "ecb:RAS/M.N.U2.W1.S121.S1.LE.A.FA.R.F._Z.USD.X1._X.N.ALL", "transform": "mom", "zscore": -1.48, "stress": 82.6, "read": "Euro-area reserve assets are shrinking -- the EA leg of the reserve composite (FRED series stale-
- `16:52:22` {"key": "euribor3m", "name": "3m Euribor repricing (euro rate path)", "sub_grid": "funding_plumbing", "lead_months": 2, "unit": "ppt 6m", "available": true, "value": 0.56, "as_of": "2026-11", "age_days": 54, "stale_warning": false, "fred_series": "ecb:FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA", "transform": "diff", "zscore": 0.9, "stress": 69.7, "read": "3-month Euribor is repricing sharply higher -- the euro front end (the successor to the eurodollar-futures sig
- `16:52:22` chart symbol engine: reserved 0
