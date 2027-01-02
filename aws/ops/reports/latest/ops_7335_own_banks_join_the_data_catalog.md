# ops 7335 - the system's own banks join the catalog behind data.html (apply, safe to run again)

**Status:** success  
**Duration:** 4.6s  
**Finished:** 2026-12-07T19:03:56+00:00  

## Data

| failures | status |
|---|---|
| 0 | GREEN |

## Log
## 1. the file as it is

- `19:03:52` data/providers/extra-providers.json: 8049 bytes, 18 providers: ['activist-radar', 'biotech-catalysts', 'earnings-transcripts', 'eia-bank', 'factor-book', 'fmp-bank', 'fmp-walker', 'ici-flows', 'ipo-calendar', 'polygon-bank', 'polygon-eod', 'prediction-markets', 'provider-bank', 'regsho', 'retail-attention', 'sentiment-surveys', 'usaspending', 'uspto-patents']
- `19:03:52` the catalog now: 104 providers, made 2026-12-06T22:13:22+00:00; of the six, already carded: []
- `19:03:52` ✅ none of the six names is a provider of the engine's own registry (none)
## 2. what each bank holds

- `19:03:54` ✅ fundamentals-history: 4216 objects, 61.2 MB under ['data/warm/fundamentals-history/']; its reading {'data/fundamentals-history.json': 200}
- `19:03:54` ✅ taiwan-revenue: 504 objects, 30.7 MB under ['data/warm/taiwan-revenue/']; its reading {'data/taiwan-revenue.json': 200}
- `19:03:54` ✅ china-money: 2 objects, 0.0 MB under ['data/warm/china-money/']; its reading {'data/china-money.json': 200}
- `19:03:55` ✅ korea-trade: 2 objects, 0.0 MB under ['data/warm/korea-trade/']; its reading {'data/korea-trade.json': 200}
- `19:03:55` ✅ rents-housing: 3 objects, 0.0 MB under ['data/warm/rents-housing/']; its reading {'data/rents-housing.json': 200}
- `19:03:55` ✅ borrow-cost: 0 objects, 0.0 MB under (no folder listed); its reading {'data/borrow-desk.json': 200}
## 3. the file with the six

- `19:03:56` ✅ written: 24 providers in the file, added ['fundamentals-history', 'taiwan-revenue', 'china-money', 'korea-trade', 'rents-housing', 'borrow-cost']; every entry that was there is unchanged; the file as it was is backed up privately under 20261207T190355Z
- `19:03:56` the cards appear on data.html after the catalog engine's own run (22:13 UTC); it is not run here
## Verdict

