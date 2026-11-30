# 7117 - every US fund's net assets and description from FMP: first light, 2026-11-30T20:41+00:00

**Status:** success  
**Duration:** 497.4s  
**Finished:** 2026-11-30T20:50:17+00:00  

## Data

| described | failed_checks | funds | ran | seconds |
|---|---|---|---|---|
| 7450 | 0 | 6312 | 2026-11-30T20:42:03+00:00 | 479.0 |

## Log
## The function, its code, its schedule

- `20:42:00` justhodl-etf-assets: python3.12, 1024 MB, 900 s, state Active, last update Successful, code changed 2026-11-30T20:40:59
- `20:42:01` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'ea_build.py']
- `20:42:01` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `20:42:01` ✅ the function and justhodl-etf-assets-daily cron(52 11 * * ? *) (UTC, target justhodl-etf-assets) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `20:42:03` ✅ manifest uploaded: 1060 entries + justhodl-etf-assets-daily cron(52 11 * * ? *); backup backups/schedule-manifest/20261130T204202Z/ in the private bucket
## First light: one run

- `20:42:04` ONE run started by hand at 20:42:03 UTC (HTTP 202)
- `20:50:07` data/warm/etf-assets/manifest.json was written 20:50:05 UTC, 481 s after the start
## What it wrote

- `20:50:15` {"engine": "justhodl-etf-assets", "version": "1.0.0", "schema": "etf-assets.v1", "generated_at": "2026-11-30T20:50:03+00:00", "run_seconds": 479.0, "us_listed_funds": 7450, "asked": 7450, "answers": {"status 200": 7450}, "refused_too_many": 0, "bytes_read": 5756218, "readings": {"coarse": 881, "added": 6312, "none": 257}, "funds_in_ledger": 6312, "newest_days": {"2026-11-27": 5048, "2026-11-23": 3, "2026-11-20": 33, "2026-11-19": 1, "2026-11-18": 1, "2026-11-13": 3}, "net_assets_given_finely": 11447879242497, "net_assets_given_rounded": 4906819352369, "rounded_by_issuer": {"Vanguard": 4623552600000, "Fidelity": 175590970000, "ARK": 15659800000, "Janus Henderson": 14115650000, "Principal Funds": 13815000000, "GMO": 11494000000, "Allspring": 6386700000, "Calamos": 4787800000, "Bahl & Gaynor": 4771000000, "Fundstrat Capital": 4035000000, "SPDR": 3686030000, "Lazard": 3109500000}, "fmp_read_days": {"2026-11-30": 5729, "2026-11-29": 64, "2026-11-27": 1, "2026-11-24": 3, "2026-11-23": 33, "2026-11-22": 2, "2026-11-20": 2, "2026-11-19": 2}, "sessions_known": 420, "described": 7450}
- `20:50:15` ✅ FMP answered for 7450 of 7450 funds in 479.0 s; told 'too many requests' 0 times
- `20:50:15` ✅ the ledger's first day: 6312 funds, $11.45tn of net assets given finely; 7450 funds described; the sessions the readings are dated on: {'2026-11-27': 5048, '2026-11-23': 3, '2026-11-20': 33, '2026-11-19': 1}
- `20:50:16` ✅ no rounded figure made a row (0), and a description holds the named fields only (none other)
- `20:50:16`   SCHD  {'issuer': 'Schwab', 'asset_class': 'Equity', 'aum': 124071547788.0, 'nav': 35.65, 'read_by_fmp': '2026-11-30T15:20:20', 'fine': True} | rows [['2026-11-27', 35.65, 3480267820.14, 124071547788.0]]
- `20:50:16`   JEPI  {'issuer': 'J.P. Morgan', 'asset_class': 'US Equity', 'aum': 46040704970.0, 'nav': 56.7, 'read_by_fmp': '2026-11-30T11:30:40', 'fine': True} | rows [['2026-11-27', 56.7, 812005378.66, 46040704970.0]]
- `20:50:16`   RDVY  {'issuer': 'First Trust', 'asset_class': 'Equity Income', 'aum': 25146276439.0, 'nav': 77.55, 'read_by_fmp': '2026-11-30T10:16:30', 'fine': True} | rows [['2026-11-27', 77.55, 324258883.8, 25146276439.0]]
- `20:50:16`   VOO   {'issuer': 'Vanguard', 'asset_class': 'Large Cap Equity', 'aum': 1000000000000.0, 'nav': 669.31, 'read_by_fmp': '2026-11-30T10:38:30', 'fine': False} | rows None
- `20:50:16`   FBND  {'issuer': 'Fidelity', 'asset_class': 'Equity', 'aum': 28430000000.0, 'nav': 43.95, 'read_by_fmp': '2026-11-30T13:19:30', 'fine': False} | rows None
- `20:50:16` ✅ Vanguard's rounded month-end figure is described and not a row; Schwab's daily figure is a row
- `20:50:16` rounded at the issuer: $4.91tn ({'Vanguard': 4623.6, 'Fidelity': 175.6, 'ARK': 15.7, 'Janus Henderson': 14.1, 'Principal Funds': 13.8, 'GMO': 11.5})
## The run's own account

- `20:50:17` ✅ no error, timeout or memory failure in its log: []
- `20:50:17` ✅ justhodl-etf-assets is lit
