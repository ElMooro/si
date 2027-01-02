# 7105 - stakes and insiders, one feed: first light, 2026-11-30T17:53+00:00

**Status:** success  
**Duration:** 58.0s  
**Finished:** 2026-11-30T17:54:32+00:00  

## Data

| failed_checks | insider_trades | ran | stake_filings | stocks |
|---|---|---|---|---|
| 0 | 3647 | 2026-11-30T17:53:38+00:00 | 5527 | 3220 |

## Log
## The function, its code, its schedule

- `17:53:34` justhodl-ownership-feed: python3.12, 1536 MB, 300 s, state Active, last update Successful, code changed 2026-11-30T17:49:33
- `17:53:35` ✅ the function holds the repo's 2 modules, byte for byte: ['lambda_function.py', 'of_build.py']
- `17:53:36` a failed run was set to be retried twice (the default) by Lambda itself; now 0: a run that fails waits for the next day
- `17:53:36` ✅ the function and justhodl-ownership-feed-daily cron(37 21 * * ? *) (UTC, target justhodl-ownership-feed) match config.json; once a day, no self-retry
## The deployed schedule manifest gains this one schedule (nothing else in it is touched)

- `17:53:37` ✅ manifest uploaded: 1057 entries + justhodl-ownership-feed-daily cron(37 21 * * ? *); backup backups/schedule-manifest/20261130T175336Z/ in the private bucket
## What it reads

- `17:53:38` stakes bank: 14179 filings over 5 months, through 2026-11-27 (written 2026-11-30T17:28:18+00:00); insider document: 3745 trades, written 2026-11-29T21:10:22+00:00
## First light: one run

- `17:53:38` ONE run started by hand at 17:53:38 UTC (HTTP 202)
- `17:54:22` data/ownership-feed.json was written 17:54:21 UTC, 42 s after the start
## What it wrote

- `17:54:31` as of {"stakes": "2026-11-27", "insiders": "2026-11-27"}; counts {"stake_filings": 5527, "by_form": {"13G/A": 3249, "13D": 131, "13G": 1634, "13D/A": 513}, "by_what": {"raised": 565, "amended": 1104, "cut": 447, "new activist stake": 130, "new passive stake": 1520, "unchanged": 170, "below 5%": 1591}, "named": 4941, "on_funds": 428, "by_what_companies": {"raised": 456, "amended": 1042, "cut": 361, "new activist stake": 117, "new passive stake": 1449, "unchanged": 165, "below 5%": 1509}, "insider_buys": 707, "insider_sells": 2940, "insider_on_funds": 76, "insider_bought": 751327031, "insider_sold": 7199394730}; run 13.5 s
- `17:54:31` ✅ 5527 stake filings and 3647 insider trades in the headline and in the feed; 3220 stocks
- `17:54:31` new activist stakes: [('2026-11-27', 'Ezra Beyman', 'Reliance Global Grou', 17.9), ('2026-11-25', 'Greenland Energy Co', 'VMAR', 9.66), ('2026-11-25', 'Luo Feng', 'VESI', 6.6), ('2026-11-25', 'Warren Hosseinion', 'VESI', 6.7), ('2026-11-25', 'Elisa Luqman', 'VESI', 5.6), ('2026-11-25', 'Rafael Furst', 'Crypto Co', 6.0), ('2026-11-25', 'David Rees-Jones', 'RMIX', 5.3), ('2026-11-25', 'Platin S.a r.l.', 'OTLY', 22.3)]
- `17:54:31` clusters: [('MTDR', 6, 0.4), ('AN', 4, 1.7), ('CTSO', 4, 0.5), ('DTI', 4, 0.4), ('FF', 4, 0.3), ('ASPE', 3, 35.0), ('GLXY', 3, 16.1), ('BA', 3, 2.0)]
## The run's own account

- `17:54:31` REPORT RequestId: 4f846f6e-3c28-4abe-a2da-a93465cd551f	Duration: 41936.86 ms	Billed Duration: 42213 ms	Memory Size: 1536 MB	Max Memory Used: 799 MB	Init Duration: 275.65 ms	
XRAY TraceId: 1-6b0db822-[hex]	SegmentId: 6d6e3e8a7d9860af	Sampled: true
- `17:54:32` ✅ no error, timeout or memory failure in its log: []
- `17:54:32` ✅ justhodl-ownership-feed is lit
