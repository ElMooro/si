# 7118 - justhodl-etf-assets: its own runs, and the copy against ETF Global, 2026-11-30T20:57+00:00 (read-only)

**Status:** success  
**Duration:** 4.9s  
**Finished:** 2026-11-30T20:58:01+00:00  

## Data

| copy_bn | deepest_days | failed | issuer_bn | own_runs | read_only |
|---|---|---|---|---|---|
| 0 | 1 | 0 | 4476 | 0 | True |

## Log
## 1. The function and its runs

- `20:57:56` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T20:40:59, 1024 MB, 900 s)
- `20:57:57` ✅ justhodl-etf-assets-daily: cron(52 11 * * ? *) ENABLED; a failed run is retried 0 times by Lambda
- `20:57:58` every run since first light (ended, seconds, memory): [('11-30 20:50:04', 479.5, '760 of 1024 MB')]
- `20:57:58` ✅ ONE run by hand at first light, disclosed: [('11-30 20:50:04', 479.5)]
- `20:57:58` its first own run is due 2026-12-01 11:52 UTC: nothing of its own to judge yet
- `20:57:58` ✅ no error, timeout or memory failure in its log: []
- `20:57:58` all its runs so far: 480 GB-seconds, about $0.0080 of Lambda time; a run a day at the last run's size is about $0.24 a month
## 2. The ledger

- `20:57:58` manifest: {"engine": "justhodl-etf-assets", "version": "1.0.0", "schema": "etf-assets.v1", "generated_at": "2026-11-30T20:50:03+00:00", "run_seconds": 479.0, "us_listed_funds": 7450, "asked": 7450, "answers": {"status 200": 7450}, "refused_too_many": 0, "bytes_read": 5756218, "readings": {"coarse": 881, "added": 6312, "none": 257}, "funds_in_ledger": 6312, "newest_days": {"2026-11-27": 5048, "2026-11-23": 3, "2026-11-20": 33, "2026-11-19": 1, "2026-11-18": 1, "2026-11-13": 3}, "net_assets_given_finely": 11447879242497, "net_assets_given_rounded": 4906819352369, "rounded_by_issuer": {"Vanguard": 4623552600000, "Fidelity": 175590970000, "ARK": 15659800000, "Janus Henderson": 14115650000, "Principal Funds": 13815000000, "GMO": 11494000000, "Allspring": 6386700000, "Calamos": 4787800000, "Bahl & Gaynor": 4771000000, "Fundstrat Capital": 4035000000, "SPDR": 3686030000, "Lazard": 3109500000}, "fmp_read_days": {"2026-11-30": 5729, "2026-11-29": 64, "2026-11-27": 1, "2026-11-24": 3, "2026-11-23": 33, "2026-11-22": 2, "2026-11-20": 2, "2026-11-19": 2}, "sessions_known": 420, "described": 7450}
- `20:57:58` ✅ the last run is 0.1 h old; FMP answered for 7450 of 7450 funds, told 'too many requests' 0 times
- `20:57:59` funds by days on file: {1: 6312}
- `20:57:59` the sessions the newest readings are dated on: {'2026-11-27': 5048, '2026-11-23': 3, '2026-11-20': 33, '2026-11-19': 1, '2026-11-18': 1, '2026-11-13': 3}
- `20:57:59` ✅ 6312 funds have a row, 7450 are described; the longest ledger is 1 days
- `20:57:59` funds described as rounded today that hold rows from an earlier, finer figure: 0 []
- `20:57:59` funds whose figure is far from FMP's own market value of the fund (a whole fund's assets, every share class): 1691, $907.1bn; the largest (figure, market value, $m) [('DFAC', 85311, 46482), ('DCOR', 43734, 3185), ('DFAS', 32994, 14742), ('DFAT', 31085, 13953), ('DFSV', 26980, 7666), ('AVLV', 23096, 13002), ('EWY', 19843, 10271), ('DUHP', 19527, 12367), ('SPMO', 19441, 12841), ('CIBR', 17831, 10556), ('ACWX', 17538, 10843), ('IQMM', 17152, 17)]
## 3. Flows made of the copy against ETF Global's for the same days

- `20:58:00` ETF Global's files: ['2026-10.json.gz', '2026-11.json.gz']; 5869 funds; its newest day 2026-11-27
- `20:58:00` no fund has four days yet: the comparison begins when the ledger is four sessions deep (it is 1)
## 4. The day ETF Global stops, rehearsed (its series withheld)

- `20:58:01`   nothing daily yet (the copy has fewer than eight days)            3062 funds   $4.12tn (25.9%)
- `20:58:01`   nothing daily (ETF Global's series as it was left)                2084 funds   $5.35tn (33.6%)
- `20:58:01`   issuer                                                             434 funds   $4.48tn (28.1%)
- `20:58:01`   issuer (days too few for a flow)                                   323 funds   $1.95tn (12.3%)
- `20:58:01`   nothing daily                                                       59 funds   $34.8bn (0.2%)
- `20:58:01` left without a daily series, by issuer: [('Vanguard', '$4.61tn'), ('Invesco', '$957.2bn'), ('Charles Schwab', '$616.6bn'), ('JPMorgan', '$354.6bn'), ('First Trust', '$285.3bn'), ('Dimensional Fund Advisors', '$267.7bn'), ('Fidelity', '$183.7bn'), ('SSgA', '$171.6bn'), ('Capital Group', '$163.2bn'), ('American Century Investments', '$161.3bn')]
