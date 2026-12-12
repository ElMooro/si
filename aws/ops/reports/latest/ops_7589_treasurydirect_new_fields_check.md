# ops 7589 - TreasuryDirect renamed fields vs the desk's FiscalData bank (read only)

**Status:** success  
**Duration:** 0.5s  
**Finished:** 2026-12-12T15:47:05+00:00  

## Data

| bank_newest | bank_records | desk_version | newest | oldest | overlapping_auctions | td_rows | with_date | with_total |
|---|---|---|---|---|---|---|---|---|
|  |  | 1.6.1 |  |  |  |  |  |  |
|  |  |  | 2026-12-10 | 2026-10-05 |  | 73 | 73 | 73 |
| 2026-10-15 | 1370 |  |  |  |  |  |  |  |
|  |  |  |  |  | 10 |  |  |  |

## Log
## Overlap, field by field (TD new shape vs bank)

- `15:47:05` total_accepted           same 10 of 10
- `15:47:05` competitive_accepted     same 10 of 10
- `15:47:05` noncompetitive_accepted  same 2 of 10; e.g. 2026-10-15 8-Week 912797WF0 td=2944829500.0 bank=1244829500.0 | 2026-10-14 17-Week 912797WZ6 td=1459073200.0 bank=559073200.0 | 2026-10-13 13-Week 912797VT1 td=3723394200.0 bank=2223394200.0
- `15:47:05` pd                       same 10 of 10
- `15:47:05` direct                   same 10 of 10
- `15:47:05` indirect                 same 10 of 10
- `15:47:05` soma                     same 10 of 10
- `15:47:05` high_yield               same 10 of 10
- `15:47:05` high_discount_rate       same 10 of 10
- `15:47:05` btc                      same 10 of 10
- `15:47:05` pd_tendered              same 10 of 10
- `15:47:05` indirect_tendered        same 10 of 10
- `15:47:05` total_tendered           same 10 of 10
- `15:47:05` allocation_pct           same 10 of 10
- `15:47:05` median_yield             same 10 of 10
- `15:47:05` low_yield                same 10 of 10
- `15:47:05` median_discount_rate     same 10 of 10
- `15:47:05` tips                     same 10 of 10
- `15:47:05` floating_rate            same 10 of 10
- `15:47:05` instrument_kind          same 10 of 10
- `15:47:05` issue_date               same 10 of 10
## Newest TD auctions after normalising

- `15:47:05` 2026-12-10 4-Week Bill total=109863635400.0 pd=25372000000.0 ind=65440555800.0 dir=1762440000.0 soma=9863541400.0 hy=4.175 btc=2.92
- `15:47:05` 2026-12-10 8-Week Bill total=104371106400.0 pd=46927325000.0 ind=39944333500.0 dir=5376750000.0 soma=9370364300.0 hy=4.286 btc=2.53
- `15:47:05` 2026-12-10 29-Year 11-Month Bond total=22000010300.0 pd=1785960000.0 ind=15550549500.0 dir=4632500000.0 soma=0.0 hy=5.3 btc=2.57
- `15:47:05` 2026-12-09 17-Week Bill total=82398001800.0 pd=25729670000.0 ind=43849425000.0 dir=4428160000.0 soma=7397656000.0 hy=4.459 btc=2.83
- `15:47:05` 2026-12-08 9-Year 11-Month Note total=39000052500.0 pd=1552000000.0 ind=28470252400.0 dir=8762800000.0 soma=0.0 hy=4.977 btc=2.64
- `15:47:05` 2026-12-08 6-Week Bill total=96900698700.0 pd=29332450000.0 ind=54124217800.0 dir=3346675000.0 soma=6900525200.0 hy=4.208 btc=2.78
- `15:47:05` 2026-12-07 3-Year Note total=58000051400.0 pd=4533260000.0 ind=40292039000.0 dir=12563714400.0 soma=0.0 hy=4.819 btc=2.74
- `15:47:05` 2026-12-07 13-Week Bill total=102283912900.0 pd=28422720000.0 ind=57020014000.0 dir=6698010000.0 soma=7283887600.0 hy=4.361 btc=2.61
