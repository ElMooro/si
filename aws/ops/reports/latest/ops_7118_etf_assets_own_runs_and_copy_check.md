# 7118 - justhodl-etf-assets: its own runs, and the copy against ETF Global, 2026-11-30T21:15+00:00 (read-only)

**Status:** success  
**Duration:** 5.1s  
**Finished:** 2026-11-30T21:15:08+00:00  

## Data

| copy_bn | deepest_days | failed | issuer_bn | own_runs | read_only |
|---|---|---|---|---|---|
| 0 | 1 | 0 | 4476 | 0 | True |

## Log
## 1. The function and its runs

- `21:15:04` ✅ the function holds the repo's 2 modules, byte for byte (code changed 2026-11-30T20:40:59, 1024 MB, 900 s)
- `21:15:04` ✅ justhodl-etf-assets-daily: cron(52 11 * * ? *) ENABLED; a failed run is retried 0 times by Lambda
- `21:15:06` every run since first light (ended, seconds, memory): [('11-30 20:50:04', 479.5, '760 of 1024 MB')]
- `21:15:06` ✅ ONE run by hand at first light, disclosed: [('11-30 20:50:04', 479.5)]
- `21:15:06` its first own run is due 2026-12-01 11:52 UTC: nothing of its own to judge yet
- `21:15:06` ✅ no error, timeout or memory failure in its log: []
- `21:15:06` all its runs so far: 480 GB-seconds, about $0.0080 of Lambda time; a run a day at the last run's size is about $0.24 a month
## 2. The ledger

- `21:15:06` manifest: {"engine": "justhodl-etf-assets", "version": "1.0.0", "schema": "etf-assets.v1", "generated_at": "2026-11-30T20:50:03+00:00", "run_seconds": 479.0, "us_listed_funds": 7450, "asked": 7450, "answers": {"status 200": 7450}, "refused_too_many": 0, "bytes_read": 5756218, "readings": {"coarse": 881, "added": 6312, "none": 257}, "funds_in_ledger": 6312, "newest_days": {"2026-11-27": 5048, "2026-11-23": 3, "2026-11-20": 33, "2026-11-19": 1, "2026-11-18": 1, "2026-11-13": 3}, "net_assets_given_finely": 11447879242497, "net_assets_given_rounded": 4906819352369, "rounded_by_issuer": {"Vanguard": 4623552600000, "Fidelity": 175590970000, "ARK": 15659800000, "Janus Henderson": 14115650000, "Principal Funds": 13815000000, "GMO": 11494000000, "Allspring": 6386700000, "Calamos": 4787800000, "Bahl & Gaynor": 4771000000, "Fundstrat Capital": 4035000000, "SPDR": 3686030000, "Lazard": 3109500000}, "fmp_read_days": {"2026-11-30": 5729, "2026-11-29": 64, "2026-11-27": 1, "2026-11-24": 3, "2026-11-23": 33, "2026-11-22": 2, "2026-11-20": 2, "2026-11-19": 2}, "sessions_known": 420, "described": 7450}
- `21:15:06` ✅ the last run is 0.4 h old; FMP answered for 7450 of 7450 funds, told 'too many requests' 0 times
- `21:15:06` funds by days on file: {1: 6312}
- `21:15:06` the sessions the newest readings are dated on: {'2026-11-27': 5048, '2026-11-23': 3, '2026-11-20': 33, '2026-11-19': 1, '2026-11-18': 1, '2026-11-13': 3}
- `21:15:06` ✅ 6312 funds have a row, 7450 are described; the longest ledger is 1 days
- `21:15:06` funds described as rounded today that hold rows from an earlier, finer figure: 0 []
- `21:15:07` verdicts the universe has kept (what ETF Global said of a fund's copied figure while it was there): 0 funds, 0 the fund's own, 0 not
## 3. Flows made of the copy against ETF Global's for the same days

- `21:15:08` ETF Global's files: ['2026-10.json.gz', '2026-11.json.gz']; 5869 funds; its newest day 2026-11-27
- `21:15:08` whose fund a copied figure is, told by: {'ETF Global, now': 5038, "an older figure or FMP's market value": 1274}
- `21:15:08` not the listed fund's own (a whole fund's, every share class) and not read: 238 funds, $339.2bn; the largest ($m) [('DFAC', 85311), ('DCOR', 43734), ('DFAS', 32994), ('DFAT', 31085), ('DFSV', 26980), ('DUHP', 19527), ('DLCU', 13695), ('DFAR', 8564), ('DFMC', 7397), ('FNGA', 6867), ('DFGV', 6120), ('DXUV', 6105), ('NUDG', 5816), ('JKH', 3988), ('IRBO', 3981), ('JKE', 3107)]
- `21:15:08` no fund has four days yet: the comparison begins when the ledger is four sessions deep (it is 1)
## 4. The day ETF Global stops, rehearsed (its series withheld)

- `21:15:08`   nothing daily yet (the copy has fewer than eight days)            4388 funds   $4.52tn (28.4%)
- `21:15:08`   nothing daily (ETF Global's series as it was left)                 758 funds   $4.95tn (31.1%)
- `21:15:08`   issuer                                                             434 funds   $4.48tn (28.1%)
- `21:15:08`   issuer (days too few for a flow)                                   323 funds   $1.95tn (12.3%)
- `21:15:08`   nothing daily                                                       59 funds   $34.8bn (0.2%)
- `21:15:08` left without a daily series, by issuer: [('Vanguard', '$4.61tn'), ('Invesco', '$957.2bn'), ('Charles Schwab', '$616.6bn'), ('JPMorgan', '$354.6bn'), ('First Trust', '$285.3bn'), ('Dimensional Fund Advisors', '$267.7bn'), ('Fidelity', '$183.7bn'), ('SSgA', '$171.6bn'), ('Capital Group', '$163.2bn'), ('American Century Investments', '$161.3bn')]
## 5. FMP's words for what a fund is, against ETF Global's profile of it (a measure)

- `21:15:08`   Equity                  4018 funds; FMP calls them: [('Equity', 2958), ('Alternatives', 189), ('US Equity', 176), ('Multi-Asset', 149), ('Leveraged/Inverse', 147), ('International Equity', 100), ('Sector Equity', 77), ('Large Cap Equity', 45), ('Global Equity', 26)]
- `21:15:08`   Fixed Income            1060 funds; FMP calls them: [('Fixed Income', 824), ('Equity', 55), ('Core Investment Grade Bond', 29), ('Municipal Bond', 26), ('Multi-Asset', 24), ('Global Bond', 16), ('High Yield & Loans', 15), ('fixed-income', 12), ('Target Maturity', 10)]
- `21:15:08`   Multi Asset              271 funds; FMP calls them: [('Equity', 110), ('Alternatives', 47), ('Multi-Asset', 46), ('Asset allocation', 42), ('Fixed Income', 16), ('Commodities', 3), ('Core Investment Grade Bond', 2), ('US Equity', 1), ('Sector Equity', 1)]
- `21:15:08`   Currency                 140 funds; FMP calls them: [('Alternatives', 105), ('Equity', 17), ('US Equity', 7), ('Multi-Asset', 5), ('Fixed Income', 3), ('Alternative', 2), ('Leveraged/Inverse', 1)]
- `21:15:08`   Commodities              104 funds; FMP calls them: [('Commodities', 63), ('Alternatives', 24), ('Equity', 7), ('Multi-Asset', 3), ('Real Assets / Commodities', 2), ('Fixed Income', 2), ('Leveraged/Inverse', 1), ('Gold', 1), ('Commodity', 1)]
- `21:15:08`   Real Estate               44 funds; FMP calls them: [('Equity', 25), ('Real Estate (Listed/REITs)', 12), ('Alternatives', 2), ('Sector Equity', 1), ('Multi-Asset', 1), ('Leveraged/Inverse', 1), ('International Equity', 1), ('Global Equity', 1)]
- `21:15:08` funds the universe has no class for: 116, $3.3bn; of them FMP names a class for 107: {'Equity': 82, None: 9, 'Alternatives': 9, 'Fixed Income': 6, 'US Equity': 5, 'Large Cap Equity': 1, 'Mid Cap Equity': 1, 'Leveraged/Inverse': 1}
- `21:15:08` issuer names, ETF Global's -> FMP's, the commonest: [('iShares -> IShares', 487), ('First Trust -> First Trust', 334), ('Invesco -> Invesco', 251), ('CorgiFunds -> Corgi Funds', 206), ('ProShares -> ProShares', 190), ('SSgA -> SPDR', 187), ('Innovator Capital Management -> Innovator', 179), ('Direxion -> Direxion', 138), ('Global X -> Global X', 122), ('Vanguard -> Vanguard', 116), ('Leverage Shares -> LeverageShares', 104), ('GraniteShares -> GraniteShares', 97), ('Van Eck -> VanEck', 94), ('WisdomTree -> WisdomTree', 94), ('Defiance ETFs -> Defiance', 94), ('Fidelity -> Fidelity', 84), ('JPMorgan -> J.P. Morgan', 81), ('Franklin Templeton Investments -> Franklin Templeton', 77), ('AXS Investments -> Tradr', 76), ('Pacer Financial -> Pacer', 74), ('PGIM Investments -> PGIM', 70), ('Elevate Shares -> YieldMax', 64), ('Allianz Investment Management -> AllianzIM', 59), ('Roundhill Investments -> Roundhill Investments', 57), ('Goldman Sachs -> Goldman', 49), ('Northern Trust -> FlexShares', 49), ('Amplify -> Amplify', 48), ('Calamos Advisors -> Calamos', 47), ('Tuttle Capital Management -> Rexshares', 45), ('Harbor Capital Advisors -> Harbor', 44)]
