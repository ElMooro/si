# ops 7673 - Swiss National Bank first fill, Hong Kong again

**Status:** success  
**Duration:** 3127.1s  
**Finished:** 2026-12-13T04:20:12+00:00  

## Data

| cubes | failures | held | series |
|---|---|---|---|
| 0 |  | 0 | 0 |
|  | 2 |  |  |

## Log
## A. first fill

- `03:28:52` first run 47 s, error=None: {"engine": "justhodl-snb", "version": "1.1.0", "cubes": 0, "listed_new": 1150, "kept_rejected": [0, 400], "pending": 750, "checked": 0, "fetched": 0, "left": 750, "errors": {}, "chained": null, "left_s": 734}
- `03:28:52` listing calls (path, HTTP, bytes, ids): [["getTopicsWithRootSubTopics", null, 200, 12839, 20], ["getNavigationTree", "snb", 200, 3588, 21], ["getNavigationTree", "banken", 200, 12373, 55], ["getNavigationTree", "ziredev", 200, 8150, 39], ["getNavigationTree", "finma", 200, 2423, 18], ["getNavigationTree", "uvo", 200, 8502, 46], ["getNavigationTree", "aube", 200, 10801, 50], ["getNavigationTree", "cross", 200, 1443, 13], ["getNavigationTree", "BSTA", 200, 92720, 670], ["getNavigationTree", "KRED", 200, 3118, 14], ["getNavigationTree", "SNB1A", 200, 1418, 11], ["getNavigationTree", "DDUM", 200, 1948, 16], ["getNavigationTree", "WKI", 200, 1310, 7], ["getNavigationTree", "ZAST", 200, 24694, 166], ["getNavigationTree", "ZAHL", 200, 4585, 28]]
- `03:28:52` listing found 1150 (warehouse 912), new 1150; pending 750, rejected 400
- `03:28:53`    48 s: cubes 0, held 0, series 0, left 0, pending 750
- `03:31:34` topics (0): {}
- `03:31:34` sample: {}
- `03:31:34` errors: {}
- `03:31:34` warehouse cubes kept 0; rejected sample {"BIZ@SNB.DDUM.FXD": 400, "BIZ@SNB.DDUM.FXD.FET": 400, "BIZ@SNB.DDUM.FXD.FET.BLE": 400, "BIZ@SNB.DDUM.FXD.FET.FOT": 400, "BIZ@SNB.DDUM.FXD.FET.FOT.CUS": 400, "BIZ@SNB.DDUM.FXD.FET.FOT.FEO": 400, "BIZ@SNB.DDUM.FXD.FET.FOT.FES": 400, "BIZ@SNB.DDUM.FXD.FET.FOT.OUF": 400, "BIZ@SNB.DDUM.FXD.FET.SPT": 400, "BIZ@SNB.DDUM.FXD.IRD": 400, "BIZ@SNB.DDUM.FXD.IRD.FRA": 400, "BIZ@SNB.DDUM.FXD.IRD.OPT": 400, "BIZ@SNB.DDUM.FXD.IRD.SWP": 400, "BIZ@SNB.DDUM.FXD.IRD.SWP.OIS": 400, "BIZ@SNB.DDUM.FXD.IRD.SWP.OTH": 400, "BIZ@SNB.DDUM.STI": 400, "BSTA@SNB.AUR_U.ODF": 400, "BSTA@SNB.AUR_U.ODF.BTI": 400, "BSTA@SNB.AUR_U.ODF.DEV": 400, "BSTA@SNB.AUR_U.ODF.EDM": 400}
- `03:31:34` FAIL SNB cubes held: 0
## B. provider series snb, hk-data

- `03:31:34` started provider series for snb, hk-data
- `04:17:24` snb: status empty series None note the stored files hold no series this reader could open
- `04:17:24` snb categories: []
- `04:17:24` hk-data: status built series 65 note Hong Kong government open data the platform keeps (trade and Census and Statistics tables).
- `04:17:24` hk-data categories: [('Hk censtatd tablechart b1020002', 6), ('Hk censtatd tablechart fa100079', 6), ('Hk censtatd tablechart fa100282', 15), ('Hk hkma econhist trade total', 4), ('Hk tlb tlb mpb', 22), ('Hk tlb tlb div5 1 mpb', 12)]
- `04:17:24` FAIL snb built with None series
- `04:17:24` OK   hk-data built with 65 series
## C. data library

- `04:20:12` library snb: {"slug": "snb", "name": "Swiss National Bank", "group": "central-banks", "api": "data.snb.ch", "series": 0, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 24, "mb": 27.06, "freshest_h": 0.1, "level": "files", "n_categories": 0, "desks": [["/snb-detail.html", "SNB desk"]]}
- `04:20:12` library hk-data: {"slug": "hk-data", "name": "Hong Kong \u2014 data.gov.hk", "group": "international", "api": "data.gov.hk CKAN", "series": 65, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 187, "mb": 1.25, "freshest_h": 174.2, "level": "series", "n_categories": 6, "desks": []}
- `04:20:12` library census-us: {"slug": "census-us", "name": "US Census Bureau (files)", "group": "us-official", "api": "api.census.gov/data/timeseries", "series": 123277, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": 0, "files": 363, "mb": 38.73, "freshest_h": 14.9, "level": "series", "n_categories": 14, "desks": [["/census.html", "Census desk"]]}
- `04:20:12` library fed-board: {"slug": "fed-board", "name": "Federal Reserve Board \u2014 DDP", "group": "central-banks", "api": "federalreserve.gov/datadownload", "series": 53673, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 43, "mb": 117.04, "freshest_h": 0.4, "level": "series", "n_categories": 17, "desks": []}
- `04:20:12` OK   library rebuilt
