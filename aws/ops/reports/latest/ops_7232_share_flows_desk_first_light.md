# ops 7232 - first light of the Share Flows desk engine (apply once)

**Status:** success  
**Duration:** 215.8s  
**Finished:** 2026-12-03T19:48:23+00:00  

## Data

| companies | hand_runs | problems | rows | schedules_declared | seconds |
|---|---|---|---|---|---|
| 3989 | 1 | 0 | 4055 | 2 | 212 |

## Log
## A. what is deployed

- `19:44:48` code of 2026-12-03T19:43:37; 3008 MB, 900 s; state Active
- `19:44:48` ✅ the deployed code is the repository's, byte for byte (sf_build 1.0.0)
- `19:44:49` ✅ its schedule: cron(20 8 * * ? *) ENABLED (UTC)
## B. the bucket's schedule manifest

- `19:44:49` ✅ the repository's manifest declares both: ['justhodl-fails-to-deliver-daily', 'justhodl-share-flows-desk-daily']
- `19:44:49` the bucket's copy declares 588 rules and 477 schedules; to add: ['justhodl-fails-to-deliver-daily', 'justhodl-share-flows-desk-daily']
- `19:44:50` ✅ the bucket's manifest now declares ['justhodl-fails-to-deliver-daily', 'justhodl-share-flows-desk-daily']; its rules and its other 477 schedules are as they were (previous copy under s3://justhodl-ops-private-857687956942/backups/schedule-manifest/20261203T194449Z/)
## C. one run

- `19:48:21` ran 212 s; status 200; function error None
- `19:48:21` returned: {"ok": true, "version": "1.0.0", "dry_run": false, "seconds": 210.7, "filers": {"filers": 5893, "read": 5893, "unreadable": 0, "no_twelve_months": 1758, "not_a_companys_shares": 77, "too_old": 21, "left": 0}, "rows": 4055, "companies": 3989, "reads": {"BUYBACK_HEAVY": 546, "SHRINKING": 388, "NEUTRAL": 1238, "DILUTING": 561, "HEAVY_DILUTION": 680, "EXTREME_DILUTION": 410}, "flags": {"SBC_WASH": 128, "BUYBACK_BLUFF": 102, "MGMT_SELLING_INTO_BUYBACK": 56, "INSIDER_CONVICTION": 22, "DEATH_SPIRAL": 108}, "price_day": "2026-12-02", "missing": [], "desk_bytes": 382300, "table_bytes": 1128234, "written": ["data/share-flows-desk/table.json", "data/share-flows-desk.json"]}
- `19:48:21` ✅ the run completed and wrote the table, then the desk
- `19:48:21` ✅ the run took 212 s of the function's 900
- `19:48:21` memory set 3008 MB
## D. what it published

- `19:48:22` 3,989 companies (old 66); a share count for 3,823; a market value for 3,864; insider trades for 852; price day 2026-12-02
- `19:48:22` reads: BUYBACK_HEAVY 546; SHRINKING 388; NEUTRAL 1238; DILUTING 561; HEAVY_DILUTION 680; EXTREME_DILUTION 410
- `19:48:22` flags: SBC_WASH 128; BUYBACK_BLUFF 102; MGMT_SELLING_INTO_BUYBACK 56; INSIDER_CONVICTION 22; DEATH_SPIRAL 108
- `19:48:22` twelve months: buybacks $1188.3bn; dividends $727.7bn; stock pay $390.7bn; stock sold $150.7bn; the middle company's count +1.00%
- `19:48:22` top_buybacks                 (60 rows): KROS $276.1M; IIIV $334.2M; SCHL $694.6M; RUM $1.7bn; CLSK $1.5bn; NRDS $505.9M; FBRT $445.0M; DAN $2.0bn; TBLA $569.8M
- `19:48:22` largest_buybacks_usd         (60 rows): AAPL $5100.1bn; NVDA $3663.6bn; CRM $158.3bn; BAC $334.7bn; JPM $863.3bn; MSFT $3538.9bn; V $808.1bn; MA $585.6bn; GS $244.3bn
- `19:48:22` shrinking_fastest            (60 rows): KROS $276.1M; OPTU $271.4M; SCHL $694.6M; EIG $777.4M; CNNE $678.6M; FLXS $282.6M; PAYC $11.1bn; FOUR $3.3bn; PBI $2.1bn
- `19:48:22` insider_conviction           (22 rows): TEAM $36.5bn; CRBG $15.6bn; LRN $3.3bn; AN $5.7bn; CACC $4.9bn; BXMT $1.7bn; FBRT $445.0M; CAT $268.2bn; OTF $4.1bn
- `19:48:22` mgmt_selling_into_buyback    (56 rows): PRMB $8.4bn; BLKB $2.4bn; AXP $214.9bn; STZ $24.3bn; CRBG $15.6bn; CPAY $29.6bn; CHYM $13.4bn; WEX $6.3bn; ACT $5.9bn
- `19:48:22` sbc_washers                  (60 rows): CSCO $399.9bn; NOW $93.5bn; FDX $75.9bn; BLK $180.3bn; APO $72.5bn; DASH $76.6bn; CDNS $84.3bn; SNAP $10.0bn; TWLO $30.0bn
- `19:48:22` top_diluters                 (60 rows): FLY $3.8bn; HTFL $4.0bn; AMC $2.7bn; PTRN $4.2bn; TEX $6.8bn; DNOW $2.5bn; OCFC $1.7bn; ASMB $498.2M; ANRO $1.3bn
- `19:48:22` extreme_diluters             (60 rows): DVN $51.0bn; PNFP $14.5bn; SYRE $10.1bn; BMNR $8.8bn; NAVN $7.7bn; ORKA $7.3bn; SM $7.2bn; FIGR $6.2bn; MANE $5.7bn
- `19:48:22` ✅ every board has rows
- `19:48:22` ✅ the table carries every row the desk says (4,055)
- `19:48:22`    AAPL  SHRINKING        count -1.92% | buyback $86.4bn (+1.69%) | pay $13.8bn | div $15.7bn | cap $5100.1bn (350.95 x 14,532,182,000 sh)
- `19:48:22`    MSFT  NEUTRAL          count -0.09% | buyback $21.0bn (+0.59%) | pay $12.6bn | div $27.0bn | cap $3538.9bn (476.54 x 7,426,194,552 sh)
- `19:48:22`    NVDA  NEUTRAL          count -0.72% | buyback $55.3bn (+1.51%) | pay $7.2bn | div $6.8bn | cap $3663.6bn (151.72 x 24,147,000,000 sh)
- `19:48:22`    JPM   BUYBACK_HEAVY    count -3.03% | buyback $24.5bn (+2.84%) | pay $4.1bn | div $17.5bn | cap $863.3bn (325.1 x 2,655,609,509 sh)
- `19:48:22`    GME   NEUTRAL          count +0.31% | buyback - (-) | pay $30.7M | div - | cap $13.0bn (25.69 x 504,500,990 sh)
- `19:48:22` ✅ Apple reads as its 10-K does and its market value is the close times its shares
- `19:48:22` ✅ no filer number or filing number is copied
## E. as a page reads them, from the site

- `19:48:23` ✅ https://justhodl.ai/data/share-flows-desk.json answers 200 (53,466 B on the wire, gzip)
- `19:48:23` ✅ https://justhodl.ai/data/share-flows-desk/table.json answers 200 (339,574 B on the wire, gzip)
- `19:48:23` ✅ first light: the Share Flows desk and its table are published
