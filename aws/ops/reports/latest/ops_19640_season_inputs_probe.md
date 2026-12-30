- `17:30:31` stocks with market value over 0.3B: 3198
- `17:30:31` stocks with market value over 1.0B: 2428
**Status:** failure  
**Duration:** 24.4s  
**Finished:** 2026-12-30T17:30:54+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19640_season_inputs_probe.py", line 118, in <module>
    r.log("day files: %d, %s to %s" % (len(ls), ls[0]["Key"][-17:], ls[-1]["Key"][-17:]))
                                                ~~^^^
IndexError: list index out of range

```

## Data

| kinds | rows | strength_as_of |
|---|---|---|
| {'stock': 4333, 'etf': 3255} | 7588 | 2026-12-29 |

## Log
- `17:30:31` stocks with market value over 2.0B: 1976
- `17:30:31` stocks with market value over 10.0B: 917
- `17:30:31` funds trading over $1M a day: 2232, geared 5
- `17:30:31` funds trading over $5M a day: 1271, geared 5
- `17:30:31` funds trading over $20M a day: 690, geared 5
- `17:30:31` fund classes [["equity_etf", 669], ["bond", 245], ["country", 195], ["cash", 36], ["high_yield", 35], ["commodity", 21], ["metals", 21], ["crypto", 18], ["gold", 13], ["currency", 8], ["leveraged", 5], ["silver", 3], ["volatility", 2]]
- `17:30:31` members 500; sample keys {'t': 'str', 'name': 'str', 'kind': 'str', 'cls': 'str', 'sector': 'str', 'industry': 'str', 'mcap': 'float', 'adv': 'float', 'sp': 'int', 'pc': 'float', 'o': 'float', 'h': 'float', 'l': 'float', 'c': 'float', 'v': 'float', 'vw': 'float', 'av': 'float', 'x1': 'float', 'x5': 'float', 'x21': 'float', 'x63': 'float', 'x126': 'float', 'rs': 'float', 'rsp': 'float', 'dn': 'int', 'dh': 'int', 'ds': 'int', 'dx': 'float', 'rn': 'int', 'rb': 'int', 'rx': 'float', 'dnx': 'float', 'upx': 'float', 'dnp': 'int', 'dhp': 'int', 'atr': 'float', 'p52': 'float', 'ma': 'int', 'n': 'int', 'why': 'NoneType', 'jd': 'NoneType'}
- `17:30:32` SPY: 8538 days 1993-01-29 to 2026-12-30, rows a window [0, 3759, 4779], 1.1 s, 1403 KB
- `17:30:34` AAPL: 11605 days 1980-12-12 to 2026-12-30, rows a window [2288, 4538, 4779], 1.9 s, 1967 KB
- `17:30:35` KO: 14317 days 1970-03-20 to 2026-12-30, rows a window [5000, 4538, 4779], 1.4 s, 2333 KB
- `17:30:36` XLE: 7048 days 1998-12-22 to 2026-12-30, rows a window [0, 2269, 4779], 0.8 s, 1136 KB
- `17:30:37` GE: 14317 days 1970-03-20 to 2026-12-30, rows a window [5000, 4538, 4779], 1.3 s, 2292 KB
- `17:30:38` TLT: 6145 days 2002-07-30 to 2026-12-30, rows a window [0, 1366, 4779], 0.8 s, 997 KB
- `17:30:39` GLD: 5563 days 2004-11-18 to 2026-12-30, rows a window [0, 784, 4779], 0.9 s, 917 KB
- `17:30:40` UNG: 4958 days 2007-04-18 to 2026-12-30, rows a window [0, 179, 4779], 0.9 s, 808 KB
- `17:30:40` BRK.B: 0 days None to None, rows a window [0, 0, 0], 0.4 s, 0 KB
- `17:30:42` BRK-B: 7710 days 1996-05-09 to 2026-12-30, rows a window [0, 2931, 4779], 1.6 s, 1265 KB
- `17:30:43` NVDA: 7028 days 1999-01-22 to 2026-12-30, rows a window [0, 2249, 4779], 0.9 s, 1194 KB
- `17:30:43` ^SP500TR 1928-01-01: []
- `17:30:43` ^SP500TR 1950-01-01: []
- `17:30:44` ^SP500TR 1985-01-01: (3033, '1988-01-04', '1999-12-31')
- `17:30:44` ^SP500TR 2025-01-01: (500, '2025-01-02', '2026-12-30')
- `17:30:44` ^GSPC 1928-01-01: (5000, '1929-12-26', '1949-12-30')
- `17:30:44` ^GSPC 1950-01-01: (5000, '1950-01-03', '1969-12-31')
- `17:30:45` ^GSPC 1985-01-01: (3791, '1985-01-02', '1999-12-31')
- `17:30:45` ^GSPC 2025-01-01: (500, '2025-01-02', '2026-12-30')
- `17:30:49` 75 names, three windows each, 24 at once: 4.2 s, 96.1 MB, empty 0
- `17:30:49` empty: []
- `17:30:53` private months: ['as_of', 'fields', 'source', 't'] / ['as_of', 'fields', 'source', 't'] keys, stocks 21104 funds 10245
- `17:30:53` monthly moves equal within 0.3 points: 19694, apart 685; largest gaps (no names) [(1.016, '2010-11'), (0.491, '2002-10'), (0.24, '2003-01'), (0.234, '1998-09'), (0.202, '2002-07'), (0.147, '2001-01'), (0.134, '2003-04'), (0.112, '2022-08'), (0.082, '2011-01'), (0.079, '2020-12'), (0.072, '2020-12'), (0.071, '2003-07')]; by year [('2000', 101), ('2003', 56), ('1999', 55), ('2002', 41), ('2004', 41), ('2001', 35), ('2005', 26), ('1998', 26), ('2006', 24), ('2009', 23), ('2010', 22), ('2016', 20)]
- `17:30:53` private bank first months [('1997-12', 7896), ('1998-01', 7940), ('1998-02', 7990)], last [('2026-11', 6346), ('2026-12', 6314)]
- `17:30:54` asset picker's closes: 2045 names
