# ops 7679 - CFTC provider page

**Status:** success  
**Duration:** 260.2s  
**Finished:** 2026-12-13T04:57:00+00:00  

## Data

| failures |
|---|
| 0 |

## Log
## A. provider series cftc

- `04:54:11` state: {"status": "built", "reason": null, "series": 51559, "shards": 104, "seconds": 87.5, "built_at": "2026-12-13T04:54:08.944110+00:00"}
- `04:54:11` categories: [('Legacy, futures only: Agriculture', 781), ('Legacy, futures only: Natural Resources', 7007), ('Legacy, futures only: Other', 165), ('Legacy, futures only: Financial Instruments', 2409), ('Disaggregated, futures only: Agriculture', 646), ('Disaggregated, futures only: Natural Resources', 11609), ('Disaggregated, futures only: Other', 19), ('Traders in Financial Futures, futures only: Financial Instruments', 2640), ('Traders in Financial Futures, futures only: Other', 280), ('Legacy, futures and options combined: Agriculture', 715), ('Legacy, futures and options combined: Natural Resources', 7194), ('Legacy, futures and options combined: Other', 165), ('Legacy, futures and options combined: Financial Instruments', 2145), ('Disaggregated, futures and options combined: Agriculture', 760), ('Disaggregated, futures and options combined: Natural Resources', 12065), ('Disaggregated, futures and options combined: Other', 19), ('Traders in Financial Futures, futures and options combined: Financial Instruments', 2660), ('Traders in Financial Futures, futures and options combined: Other', 280)]
- `04:54:11` OK   cftc built with 51559 series
- `04:54:11` cftc rows 51559; WTI sample [('lib:cftc/legacy.067651.oi', '1986-01-15', '2026-12-08', 1945), ('lib:cftc/legacy.067651.noncomm.long', '1986-01-15', '2026-12-08', 1945), ('lib:cftc/legacy.067651.noncomm.short', '1986-01-15', '2026-12-08', 1945), ('lib:cftc/legacy.067651.noncomm.net', '1986-01-15', '2026-12-08', 1945), ('lib:cftc/legacy.067651.noncomm.spread', '1986-01-15', '2026-12-08', 1945), ('lib:cftc/legacy.067651.comm.long', '1986-01-15', '2026-12-08', 1945)]
- `04:54:11` OK   WTI positions reach back before 2000
## B. data library

- `04:57:00` library cftc entry: {"slug": "cftc", "name": "CFTC (Commitments of Traders)", "group": "us-official", "api": "publicreporting.cftc.gov", "series": 51559, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 191, "mb": 237.24, "freshest_h": 0.1, "level": "series", "n_categories": 18, "desks": [["/cftc.html", "CFTC desk"]]}
- `04:57:00` OK   library rebuilt
