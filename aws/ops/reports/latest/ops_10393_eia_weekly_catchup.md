- `17:47:48` weekly routes: ['/natural-gas/pri/fut', '/natural-gas/stor/wkly', '/petroleum/cons/wpsup', '/petroleum/move/wimpc', '/petroleum/move/wkly', '/petroleum/pnp/wiup', '/petroleum/pnp/wprodb', '/petroleum/pnp/wprode', '/petroleum/pnp/wprodr', '/petroleum/pnp/wprodrb', '/petroleum/pri/fut', '/petroleum/pri/gnd', '/petroleum/pri/spt', '/petroleum/pri/wfr', '/petroleum/stoc/wstk', '/petroleum/sum/sndw']
- `17:48:49` bank run 1: {"engine": "justhodl-eia-bank", "version": "1.1.0", "phase": "BACKFILL", "key_status": "ok", "leaves": 232, "leaves_complete": 211, "objects": 37335, "bytes": 2376716114, "calls": 48, "puts": 32, "unchanged": 16, "seconds": 60.4}
**Status:** success  
**Duration:** 151.0s  
**Finished:** 2026-12-20T17:50:19+00:00  

## Data

| picks | weekly_routes |
|---|---|
|  | 16 |
| 4 |  |

## Log
- `17:48:49`    weekly routes still short: {}
- `17:49:33` series run 1: {"chained": null, "engine": "justhodl-eia-series", "version": "1.2.0", "built": ["/petroleum/pnp/wprode", "/natural-gas/stor/wkly", "/natural-gas/pri/fut", "/petroleum/cons/wpsup", "/petroleum/move/wimpc", "/petroleum/pnp/wprodb", "/petroleum/pnp/wprodr", "/petroleum/pri/spt", "/petroleum/pri/fut", "/petroleum/pri/wfr", "/petroleum/pnp/wiup", "/petroleum/pnp/wprodrb", "/petroleum/move/wkly", "/petroleum/stoc/wstk", "/petroleum/pri/gnd", "/petroleum/sum/sndw"], "pending": [], "routes_built": 211,
- `17:49:33`    weekly routes not built yet: []
- `17:50:16` ECONOMICS:USCOP eia:WCRFPUS2: 2288 obs, last [('2026-11-27', 14088.0), ('2026-12-04', 14215.0), ('2026-12-11', 14202.0)] | tv 13991000
- `17:50:16`    -> no match
- `17:50:17` ECONOMICS:USCOSC eia:WCESTUS1: 2306 obs, last [('2026-11-27', 422194.0), ('2026-12-04', 424555.0), ('2026-12-11', 422481.0)] | tv -2074000
- `17:50:17`    -> PICK {"kind": "route", "target": "eia:WCESTUS1", "name": "United States Crude Oil Stocks Change", "why": "EIA's own weekly series WCESTUS1 (week-on-week change); latest week 2026-12-11 equals TradingView's -2074000 (ops 10393)", "transform": "chg", "scale": 1000}
- `17:50:17` ECONOMICS:USGSCH eia:WGTSTUS1: 1924 obs, last [('2026-11-27', 218820.0), ('2026-12-04', 223235.0), ('2026-12-11', 226344.0)] | tv 3109000
- `17:50:17`    -> PICK {"kind": "route", "target": "eia:WGTSTUS1", "name": "United States Gasoline Stocks Change", "why": "EIA's own weekly series WGTSTUS1 (week-on-week change); latest week 2026-12-11 equals TradingView's 3109000 (ops 10393)", "transform": "chg", "scale": 1000}
- `17:50:17` ECONOMICS:USCCOS eia:W_EPC0_SAX_YCUOK_MBBL: 1164 obs, last [('2026-11-27', 25023.0), ('2026-12-04', 24491.0), ('2026-12-11', 24234.0)] | tv -257000
- `17:50:17`    -> PICK {"kind": "route", "target": "eia:W_EPC0_SAX_YCUOK_MBBL", "name": "United States Cushing Crude Oil Stocks", "why": "EIA's own weekly series W_EPC0_SAX_YCUOK_MBBL (week-on-week change); latest week 2026-12-11 equals TradingView's -257000 (ops 10393)", "transform": "chg", "scale": 1000}
- `17:50:18` ECONOMICS:USCOI eia:WCRIMUS2: 1928 obs, last [('2026-11-27', 5704.0), ('2026-12-04', 6444.0), ('2026-12-11', 5500.0)] | tv -1690000
- `17:50:18`    -> no match
- `17:50:19` ECONOMICS:USRCR eia:WCRRIUS2: 2307 obs, last [('2026-11-27', 17405.0), ('2026-12-04', 17442.0), ('2026-12-11', 17170.0)] | tv -272000
- `17:50:19`    -> PICK {"kind": "route", "target": "eia:WCRRIUS2", "name": "United States Refinery Crude Runs", "why": "EIA's own weekly series WCRRIUS2 (week-on-week change); latest week 2026-12-11 equals TradingView's -272000 (ops 10393)", "transform": "chg", "scale": 1000}
