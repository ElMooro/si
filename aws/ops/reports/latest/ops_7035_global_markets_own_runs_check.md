# 7035 - Global Markets: its own runs, 2026-11-30T00:16+00:00

**Status:** success  
**Duration:** 4.8s  
**Finished:** 2026-11-30T00:16:25+00:00  

## Data

| as_of | failed_checks | newest_run | own_runs |
|---|---|---|---|
| 2026-11-27 | 0 | 2026-11-29 23:47 | 1 |

## Log
## 0. The code the function holds

- `00:16:21` ✅ the function holds version 2.0.1 (code changed 2026-11-29T04:23:37): the spread to the Bund is its own arithmetic, the sovereign table's field is not read
## 1. Its schedule

- `00:16:21` ✅ global-markets-sched: cron(46 23 ? * * *) ENABLED tz UTC
## 2. Its runs

- `00:16:25` runs of the last four days: [('11-26 07:15:38', 4.6, '150 of 512 MB'), ('11-27 07:15:37', 3.4, '139 of 512 MB'), ('11-28 07:15:38', 4.7, '156 of 512 MB'), ('11-29 03:39:10', 40.0, '542 of 1024 MB'), ('11-29 23:47:15', 41.6, '545 of 1024 MB')]
- `00:16:25` ✅ since it went live: 1 runs, all on its schedule at 23:46 UTC, one a day (1 were due): {'2026-11-29': 1}
- `00:16:25` ✅ no error, timeout or memory failure in its log since it went live: []
- `00:16:25` ✅ its own runs fit: [(41.6, 545)]
## 3. What the newest run wrote

- `00:16:25` the desk: generated 2026-11-29T23:46:33+00:00, as of 2026-11-27, companies as filed 2026-11-29 (earlier days {'1M': '2026-10-29', '1W': '2026-11-22'}); coverage {'by_companies': 4, 'by_fund': 11, 'by_index': 36, 'countries': 65, 'with_bond': 44, 'with_cds': 60, 'with_ciss': 13, 'with_leaders': 48, 'with_sovciss': 17, 'with_stocks': 51, 'with_why': 51}
- `00:16:25` ✅ the desk is the newest run's (11-29 23:47) and is whole: 51 stock markets, 44 yields, 60 CDS, 51 readings of a move
- `00:16:25` ✅ the run read that day's banks: closes to 2026-11-27 (2 days before the run), companies as filed 2026-11-29
- `00:16:25` booming ['ARE'] | dumping ['ARG', 'CHL', 'COL', 'PER', 'ITA', 'FIN', 'AUT', 'POL', 'TUR', 'ISR', 'ZAF', 'JPN', 'HKG', 'TWN', 'KOR', 'IDN', 'MYS', 'SGP', 'THA', 'VNM', 'AUS'] | jumped ['CHL', 'COL', 'PER', 'CHN', 'THA'] | dumped ['VNM']
- `00:16:25` left out [('^MERV', 'its last close in the warehouse is 2026-10-16, 42 days behind the newe')] | notes ['United States: market value not believed (above $10 trillion as filed), left out of the basket: BRK-A, BRK-B'] | not read []
- `00:16:25` country documents: {'n': 51, 'root': 'data/global-markets/', 'written_this_run': 51}; state holds 51 hashes, updated 2026-11-29T23:46:33+00:00
- `00:16:25` ✅ one document per country, each written only when it changed (51 this run)
- `00:16:25` ✅ the first engine's document was written by the same run: 15 funds, regime GLOBAL_BROAD_BEAR (Only 1/15 regions positive 20d — broad risk-off)
- `00:16:25` ✅ against the Bund = its 10-year yield less Germany's (3.33%) for 43 countries: TUR +3164, RUS +1369, BRA +1095, COL +986, CHE -277, CHN -174, TWN -148
- `00:16:25`   South Korea last session +5.1%: Its largest companies moved +4.5% by value; 3 of them made 67% of that: Samsung Electronics Co., Ltd. (+4.5%), SK hynix Inc. (+5.4%), SK Square Co., Ltd. (+5.4%).
- `00:16:25`   Peru last session +4.6%: The world rose 1.7% over the same days; with this market's usual sensitivity to it (1.49) that accounts for +2.6 of its +4.6% in dollars, leaving +2.0 of its own.
- `00:16:25`   Colombia last session +4.3%: The world rose 1.7% over the same days; with this market's usual sensitivity to it (0.88) that accounts for +1.5 of its +4.3% in dollars, leaving +2.8 of its own.
- `00:16:25`   China last session +3.8%: Technology companies (15% of the basket) moved +14.9% and made 100% of the move.
- `00:16:25`   Chile last session +3.8%: The world rose 1.7% over the same days; with this market's usual sensitivity to it (1.06) that accounts for +1.8 of its +3.8% in dollars, leaving +1.9 of its own.
- `00:16:25` ✅ the engine runs on its own schedule and its documents are whole
