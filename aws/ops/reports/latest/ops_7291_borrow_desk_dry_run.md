# ops 7291 - the borrow desk, dry run from the checkout, 2026-12-07 05:37 UTC

**Status:** failure  
**Duration:** 0.7s  
**Finished:** 2026-12-07T05:37:32+00:00  

## Error

```
SystemExit: 1
```

## Data

| bytes | failed |
|---|---|
| 48668 | 1 |

## Log
- `05:37:32` the run: {"ok": true, "engine": "justhodl-borrow-desk", "version": "1.0.0", "dry_run": true, "day": "2026-12-04", "tickers": 19212, "named": 11463, "boards": {"dearest": 300, "rising": 0, "falling": 0, "scarce": 150}, "shown": {"tickers": 446, "of": 19212}, "history_days": 1, "change_basis_sessions": null, "bytes": 43528, "written": false}
- `05:37:32` ✅ nothing was written
- `05:37:32` ✅ no identifier of a security and no address in the document (48,668 bytes)
- `05:37:32` ✗ 19,212 tickers; 11,463 carry a name from the list of listings
- `05:37:32` ✅ every ticker with a fee is in one band: [('under 1%', 9006), ('1 to 5%', 4544), ('5 to 10%', 1964), ('10 to 25%', 2177), ('25 to 50%', 617), ('50 to 100%', 366), ('over 100%', 404)]
- `05:37:32` ✅ the boards show 446 of 19212 tickers: an excerpt
- `05:37:32` day 2026-12-04, file read 2026-12-06 23:28:13 New York, sessions held 1, change basis None, history [{'day': '2026-12-04', 'tickers': 19212, 'fee_median': 1.22, 'over_10': 3564, 'over_50': 770, 'over_100': 404, 'capped': 769, 'under_10k_shares': 3546}]
- `05:37:32`    Dearest to borrow        300 rows; first three: [['CHSN', 'Chanson International Hold', 'stock', 4438.4777, 1000], ['GDHG', 'Golden Heaven Group Holdin', 'stock', 2244.2478, 91], ['PLTS', '', None, 1450.2666, 9000]]
- `05:37:32`    Fee rising                 0 rows; first three: []
- `05:37:32`    Fee falling                0 rows; first three: []
- `05:37:32`    Fewest shares on offer   150 rows; first three: [['HWGV', 'Hotchkis & Wiley Global Va', 'fund', 113.9407, 5], ['FSML', 'Franklin Small Cap Enhance', 'fund', 84.6659, 7], ['JHDV', 'John Hancock U.S. High Div', 'fund', 34.1172, 9]]
- `05:37:32` kinds on the boards: {'fund': 164, 'stock': 152, None: 95, 'ADR': 24, 'unit': 12, 'note': 2, 'preferred': 1}
