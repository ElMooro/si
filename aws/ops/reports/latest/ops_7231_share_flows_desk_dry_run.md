# ops 7231 - the Share Flows desk engine on the real warehouse (dry run, nothing written)

**Status:** success  
**Duration:** 260.2s  
**Finished:** 2026-12-03T19:34:53+00:00  

## Data

| companies | problems | rows | seconds |
|---|---|---|---|
| 3989 | 0 | 4055 | 260 |

## Log
## A. the run

- `19:34:53` ran 260 s; 5,899 objects read; wrote nothing; version 1.0.0; price day 2026-12-02
- `19:34:53` filers: {'filers': 5893, 'read': 5893, 'unreadable': 0, 'no_twelve_months': 1758, 'not_a_companys_shares': 77, 'too_old': 21, 'left': 0}
- `19:34:53` documents: desk 382,300 B, table 1,128,234 B (4,055 rows); missing: nothing
- `19:34:53` ✅ the pass was whole (0 left, 0 unreadable of 5893)
- `19:34:53` ✅ one pass takes 260 s here; the function has 900 s
- `19:34:53` ✅ the documents are light enough for a page
- `19:34:53` ✅ 4,055 rows
## B. the population

- `19:34:53` companies 3,989 (old 66); with a share count 3,823; with a market value 3,864; with insider trades 852
- `19:34:53` reads: BUYBACK_HEAVY 546; SHRINKING 388; NEUTRAL 1238; DILUTING 561; HEAVY_DILUTION 680; EXTREME_DILUTION 410
- `19:34:53` flags: SBC_WASH 128; BUYBACK_BLUFF 102; MGMT_SELLING_INTO_BUYBACK 56; INSIDER_CONVICTION 22; DEATH_SPIRAL 108
- `19:34:53` twelve months, all companies: buybacks $1188.3bn; stock sold $150.7bn; stock pay $390.7bn; dividends $727.7bn; median share count change +1.00%
- `19:34:53`    reports a buyback                               1983 of 3989
- `19:34:53`    reports stock sold                              2599 of 3989
- `19:34:53`    reports stock pay                               3621 of 3989
- `19:34:53`    reports dividends                               1530 of 3989
- `19:34:53`    reports a share count                           3823 of 3989
- `19:34:53`    reports a three-year change                     3426 of 3989
- `19:34:53`    reports a quarter change                        3171 of 3989
- `19:34:53`    reports a line older than the company's twelve months  1220 of 3989
- `19:34:53` share count from two filings (marked, off the ranked boards): 8: SJM -1.5%; DKL +0.7%; PURR +235335345.7%; WBI +28.4%; METC -99.9%; CLPR +0.1%; DTCX +246.9%; BCDA +139.0%
- `19:34:53` twelve months ending: oldest 2026-05-31, median 2026-09-30, newest 2026-12-31
- `19:34:53` a negative cash line (a reversal as reported): 85: CAT bb $8.1bn iss -$108.0M sbc $267.0M; COP bb $6.4bn iss -$83.0M sbc $336.0M; PNFP bb - iss -$21.1M sbc $141.6M; TRMB bb $688.9M iss -$16.2M sbc $153.7M; R bb $541.0M iss -$10.0M sbc $39.0M; BXP bb - iss -$422K sbc $50.5M; BRX bb - iss -$392K sbc $14.4M; BPOP bb -$79.5M iss - sbc -; BOKF bb $316.6M iss -$6.3M sbc $22.0M; IDCC bb $85.5M iss -$1K sbc $60.3M
- `19:34:53` the largest buyback yields of all, any size: EMPD +201.6% of $74.3M; FRMM +182.0% of $34.8M; AFJK +172.7% of $37.8M; DAIC +160.0% of $3.1M; KROS +136.4% of $276.1M; DTSQ +129.1% of $42.9M; CDNL +126.6% of $124.4M; ABR +96.8% of $174.4M; FOA +92.9% of $88.0M; VRRM +86.3% of $214.3M; PFSA +53.1% of $13.4M; IIIV +46.0% of $334.2M
## C. names anyone can check against a 10-K

- `19:34:53`    AAPL   Apple Inc.             SHRINKING        count -1.92% (diluted -1.90%, qoq -, 3y -2.35%/yr, basic) | buyback $86.4bn (+1.69%) | sold - | pay $13.8bn (+0.27%) | div $15.7bn | net +1.69% | total +2.00% | cap $5100.1bn (14,532,182,000 sh) | insiders +- -$52.7M | to 2026-09-26 
- `19:34:53`    MSFT   MICROSOFT CORP         NEUTRAL          count -0.09% (diluted -0.27%, qoq -, 3y -0.08%/yr, basic) | buyback $21.0bn (+0.59%) | sold $1.9bn | pay $12.6bn (+0.35%) | div $27.0bn | net +0.54% | total +1.30% | cap $3538.9bn (7,426,194,552 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    GOOGL  Alphabet Inc.          NEUTRAL          count +1.41% (diluted +1.35%, qoq +0.86%, 3y -2.48%/yr, basic) | buyback $5.9bn (+0.17%) | sold - | pay $30.4bn (+0.85%) | div $10.2bn | net +0.17% | total +0.45% | cap $3585.3bn (12,294,000,000 sh) | insiders +- -- | to 2026-09-30 late:['dividends'] 
- `19:34:53`    META   Meta Platforms, Inc.   NEUTRAL          count +1.39% (diluted +0.04%, qoq +0.35%, 3y -2.10%/yr, basic) | buyback $0K (+0.00%) | sold - | pay $26.9bn (+1.63%) | div $5.4bn | net +0.00% | total +0.33% | cap $1652.1bn (2,556,241,253 sh) | insiders +- -$5.7M | to 2026-09-30 
- `19:34:53`    NVDA   NVIDIA CORP            NEUTRAL          count -0.72% (diluted -1.01%, qoq -0.40%, 3y -0.69%/yr, basic) | buyback $55.3bn (+1.51%) | sold $789.0M | pay $7.2bn (+0.20%) | div $6.8bn | net +1.49% | total +1.67% | cap $3663.6bn (24,147,000,000 sh) | insiders +- -- | to 2026-07-26 
- `19:34:53`    AMZN   AMAZON.COM, INC.       NEUTRAL          count +1.15% (diluted +0.78%, qoq +0.26%, 3y +1.50%/yr, basic) | buyback - (-) | sold - | pay $19.9bn (+0.70%) | div - | net - | total - | cap $2838.1bn (10,813,138,306 sh) | insiders +- -$17.7M | to 2026-09-30 
- `19:34:53`    TSLA   Tesla, Inc.            NEUTRAL          count +0.40% (diluted +0.42%, qoq +0.09%, 3y +1.00%/yr, basic) | buyback - (-) | sold $928.0M | pay $4.3bn (+0.26%) | div - | net -0.06% | total -0.06% | cap $1678.3bn (3,952,757,946 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    XOM    not in the table
- `19:34:53`    JPM    JPMORGAN CHASE & CO    BUYBACK_HEAVY    count -3.03% (diluted -3.06%, qoq -0.42%, 3y -2.17%/yr, basic) | buyback $24.5bn (+2.84%) | sold - | pay $4.1bn (+0.48%) | div $17.5bn | net +2.84% | total +4.86% | cap $863.3bn (2,655,609,509 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    BRK.B  BERKSHIRE HATHAWAY INC NEUTRAL          count +0.05% (diluted -, qoq +0.01%, 3y -0.13%/yr, basic) | buyback - (-) | sold - | pay - (-) | div - | net - | total - | cap $1223.6bn (2,124,519,233 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    WMT    Walmart Inc.           NEUTRAL          count -0.54% (diluted -0.74%, qoq -0.29%, 3y -0.77%/yr, basic) | buyback $8.9bn (+0.89%) | sold - | pay $3.6bn (+0.36%) | div $7.8bn | net +0.89% | total +1.66% | cap $1004.7bn (7,933,746,241 sh) | insiders +- -$1000K | to 2026-10-31 late:['stock_comp'] 
- `19:34:53`    ORCL   Oracle Corporation     DILUTING         count +4.95% (diluted +3.13%, qoq -, 3y +1.99%/yr, basic) | buyback $95.0M (+0.03%) | sold $21.4bn | pay $4.8bn (+1.44%) | div $5.9bn | net -6.36% | total -4.58% | cap $334.2bn (3,117,708,046 sh) | insiders +- -- | to 2026-08-31 late:['buybacks', 'tax_withheld'] 
- `19:34:53`    AVGO   Broadcom Inc.          NEUTRAL          count +1.10% (diluted +0.56%, qoq +0.40%, 3y +4.84%/yr, basic) | buyback $8.4bn (+0.52%) | sold $216.0M | pay $8.5bn (+0.52%) | div $12.1bn | net +0.51% | total +1.25% | cap $1624.8bn (4,773,629,865 sh) | insiders +- -- | to 2026-08-02 
- `19:34:53`    HD     HOME DEPOT, INC.       NEUTRAL          count +0.20% (diluted +0.20%, qoq +0.10%, 3y -0.95%/yr, basic) | buyback $0K (+0.00%) | sold $335.0M | pay $575.0M (+0.16%) | div $9.3bn | net -0.09% | total +2.51% | cap $355.6bn (997,852,247 sh) | insiders +- -$11.9M | to 2026-11-01 late:['buybacks'] 
- `19:34:53`    CVX    Chevron Corp           NEUTRAL          count +0.92% (diluted +0.87%, qoq -0.67%, 3y -1.44%/yr, basic) | buyback $11.1bn (+2.63%) | sold $1.5bn | pay - (-) | div $13.9bn | net +2.27% | total +5.57% | cap $420.8bn (1,951,253,686 sh) | insiders +- -$2.3M | to 2026-09-30 late:['tax_withheld'] 
- `19:34:53`    PLTR   Palantir Technologies  NEUTRAL          count +1.20% (diluted +0.11%, qoq +0.25%, 3y +4.71%/yr, basic) | buyback $75.0M (+0.02%) | sold $30.9M | pay $982.1M (+0.22%) | div - | net +0.01% | total +0.01% | cap $443.0bn (2,409,497,474 sh) | insiders +- -$530K | to 2026-09-30 late:['buybacks', 'tax_withheld'] 
- `19:34:53`    SNOW   SNOWFLAKE INC.         DILUTING         count +4.19% (diluted +4.19%, qoq +1.12%, 3y +1.93%/yr, basic) | buyback $682.9M (+0.65%) | sold $226.0M | pay $1.6bn (+1.56%) | div - | net +0.43% | total +0.43% | cap $105.4bn (352,800,000 sh) | insiders +- -$98.2M | to 2026-07-31 
- `19:34:53`    GME    GameStop Corp.         NEUTRAL          count +0.31% (diluted +8.44%, qoq +0.09%, 3y +13.74%/yr, basic) | buyback - (-) | sold $0K | pay $30.7M (+0.24%) | div - | net +0.00% | total +0.00% | cap $13.0bn (504,500,990 sh) | insiders +- -- | to 2026-08-01 late:['issuance'] 
- `19:34:53`    AMC    AMC ENTERTAINMENT HOLD HEAVY_DILUTION   count +74.19% (diluted +74.78%, qoq +23.77%, 3y +65.26%/yr, basic) | buyback - (-) | sold - | pay $30.5M (+1.15%) | div - | net - | total - | cap $2.7bn (892,604,638 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    MSTR   STRATEGY INC           HEAVY_DILUTION   count +40.71% (diluted +35.72%, qoq +13.51%, 3y +34.86%/yr, basic) | buyback - (-) | sold $18.1bn | pay $50.9M (+0.14%) | div - | net -50.65% | total -50.65% | cap $35.7bn (425,458,835 sh) | insiders +- -- | to 2026-09-30 late:['tax_withheld'] 
- `19:34:53`    COIN   Coinbase Global, Inc.  NEUTRAL          count +0.36% (diluted -1.36%, qoq +0.14%, 3y +5.37%/yr, basic) | buyback $2.0bn (+7.12%) | sold $18.8M | pay $949.9M (+3.32%) | div - | net +7.06% | total +7.06% | cap $28.6bn (264,763,418 sh) | insiders +- -$223K | to 2026-09-30 
- `19:34:53`    CVNA   CARVANA CO.            DILUTING         count +3.56% (diluted +1.17%, qoq +0.44%, 3y +10.93%/yr, basic) | buyback - (-) | sold $15.0M | pay $97.0M (+0.12%) | div - | net -0.02% | total -0.02% | cap $80.2bn (1,103,260,745 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    RIVN   Rivian Automotive, Inc HEAVY_DILUTION   count +18.52% (diluted +18.52%, qoq +9.13%, 3y +9.11%/yr, basic) | buyback - (-) | sold $2.7bn | pay $824.0M (+4.60%) | div - | net -14.97% | total -14.97% | cap $17.9bn (1,459,886,616 sh) | insiders +- -- | to 2026-09-30 
- `19:34:53`    FITB   Fifth Third Bancorp    HEAVY_DILUTION   count +36.84% (diluted +36.70%, qoq +0.03%, 3y -1.00%/yr, basic) | buyback $0K (+0.00%) | sold $1.0M | pay $254.0M (+0.55%) | div $1.4bn | net -0.00% | total +3.07% | cap $45.9bn (903,645,765 sh) | insiders +- -- | to 2026-09-30 late:['issuance'] 
## D. the boards' leaders

- `19:34:53` top_buybacks                 (60 rows): KROS +136.4% ($376.5M, count -51.0%); IIIV +46.0% ($153.8M, count -13.6%); SCHL +41.9% ($291.2M, count -25.0%); RUM +30.7% ($525.0M, count +63.0%); CLSK +30.4% ($460.0M, count -3.7%); NRDS +29.6% ($150.0M, count -15.7%); FBRT +29.4% ($130.7M, count -2.3%); DAN +29.1% ($580.0M, count -17.8%); TBLA +29.0% ($165.4M, count -8.7%); BFAM +28.9% ($680.3M, count -14.9%)
- `19:34:53` largest_buybacks_usd         (60 rows): AAPL $86.4bn (count -1.9%); NVDA $55.3bn (count -0.7%); CRM $35.1bn (count -14.2%); BAC $25.6bn (count -5.5%); JPM $24.5bn (count -3.0%); MSFT $21.0bn (count -0.1%); V $20.5bn (count -); MA $15.5bn (count -3.1%); GS $15.0bn (count -4.4%); WFC $14.5bn (count -5.2%)
- `19:34:53` shrinking_fastest            (60 rows): KROS -51.0% (buyback $376.5M, cap $276.1M); OPTU -39.9% (buyback -, cap $271.4M); SCHL -25.0% (buyback $291.2M, cap $694.6M); EIG -23.0% (buyback $220.5M, cap $777.4M); CNNE -22.7% (buyback $179.5M, cap $678.6M); FLXS -22.3% (buyback -, cap $282.6M); PAYC -21.1% (buyback $1.5bn, cap $11.1bn); FOUR -20.1% (buyback $816.0M, cap $3.3bn); PBI -19.0% (buyback $332.3M, cap $2.1bn); YEXT -18.5% (buyback $173.0M, cap $768.9M)
- `19:34:53` insider_conviction           (22 rows): TEAM bought $20.6M by 1 (count -4.2%); CRBG bought $19.6M by 1 (count -17.3%); LRN bought $8.1M by 1 (count -4.4%); AN bought $1.7M by 4 (count -12.2%); CACC bought $1.5M by 1 (count -7.4%); BXMT bought $1.1M by 2 (count -2.2%); FBRT bought $998K by 1 (count -2.3%); CAT bought $829K by 2 (count -2.0%); OTF bought $689K by 2 (count -2.3%); BG bought $672K by 2 (count -2.4%)
- `19:34:53` mgmt_selling_into_buyback    (56 rows): PRMB sold $616.1M, buyback +2.3%; BLKB sold $415.1M, buyback +9.0%; AXP sold $99.4M, buyback +3.1%; STZ sold $97.9M, buyback +3.2%; CRBG sold $110.0M, buyback +18.2%; CPAY sold $85.3M, buyback +7.8%; CHYM sold $53.2M, buyback +2.2%; WEX sold $46.0M, buyback +4.2%; ACT sold $45.2M, buyback +7.3%; CTRN sold $34.3M, buyback +2.0%
- `19:34:53` sbc_washers                  (60 rows): CSCO buyback $6.1bn, pay $3.7bn, sold $805.0M, count -0.2%; NOW buyback $2.8bn, pay $2.3bn, sold $233.0M, count -0.3%; FDX buyback $2.0bn, pay $204.0M, sold $1.1bn, count +0.0%; BLK buyback $1.8bn, pay $1.3bn, sold $141.0M, count -0.1%; APO buyback $1.1bn, pay $988.0M, sold -, count +2.2%; DASH buyback $1.0bn, pay $1.1bn, sold $5.0M, count +1.3%; CDNS buyback $1.0bn, pay $543.0M, sold $146.9M, count +1.0%; SNAP buyback $851.3M, pay $1.0bn, sold $374K, count -0.2%; TWLO buyback $646.8M, pay $586.1M, sold $41.4M, count +0.8%; AKAM buyback $615.7M, pay $526.1M, sold $71.9M, count +0.2%
- `19:34:53` top_diluters                 (60 rows): FLY +79.4% (sold $184.2M, cap $3.8bn); HTFL +77.7% (sold $13.6M, cap $4.0bn); AMC +74.2% (sold -, cap $2.7bn); PTRN +74.1% (sold $0K, cap $4.2bn); TEX +72.7% (sold -, cap $6.8bn); DNOW +72.3% (sold -, cap $2.5bn); OCFC +71.9% (sold $2.9M, cap $1.7bn); ASMB +71.7% (sold $609K, cap $498.2M); ANRO +71.7% (sold $2.2M, cap $1.3bn); RDW +71.6% (sold $747.2M, cap $1.8bn)
- `19:34:53` extreme_diluters             (60 rows): DVN x1.8 (sold -, cap $51.0bn, cash from operations $9.7bn) ; PNFP x2.0 (sold -$21.1M, cap $14.5bn, cash from operations $1.5bn) ; SYRE x11.9 (sold $30.6M, cap $10.1bn, cash from operations -$249.3M) ; BMNR x20.0 (sold $13.2bn, cap $8.8bn, cash from operations -$305.1M) ['DEATH_SPIRAL']; NAVN x5.5 (sold $95.4M, cap $7.7bn, cash from operations $47.3M) ; ORKA x13.2 (sold $10.9M, cap $7.3bn, cash from operations -$123.6M) ; SM x2.1 (sold $3.0M, cap $7.2bn, cash from operations $3.3bn) ; FIGR x2.2 (sold $35.2M, cap $6.2bn, cash from operations $85.5M) ; MANE x56.3 (sold $1.6M, cap $5.7bn, cash from operations -$82.2M) ; BLLN x4.5 (sold $14.1M, cap $5.1bn, cash from operations $47.9M) 
- `19:34:53` ✅ every board has rows
- `19:34:53` death spiral (108), the largest: BMNR x20.0 sold $13.2bn of cap $8.8bn, operations -$305.1M; ONDS x2.4 sold $1.4bn of cap $2.6bn, operations -$290.8M; VOR x8.9 sold $323.2M of cap $1.3bn, operations -$119.2M; FCEL x2.9 sold $587.7M of cap $879.5M, operations -$96.3M; SGMT x1.9 sold $178.4M of cap $771.5M, operations -$43.7M; IMMX x2.3 sold $353.9M of cap $653.7M, operations -$44.9M; NB x1.9 sold $297.0M of cap $408.7M, operations -$15.4M; ALT x2.3 sold $70.6M of cap $332.7M, operations -$102.4M; XFOR x2.9 sold $146.2M of cap $331.9M, operations -$76.1M; IKT x2.2 sold $160.5M of cap $239.9M, operations -$49.4M
- `19:34:53` buyback bluff (102), the largest: WDC buyback $3.0bn, count +6.1%; PNC buyback $2.4bn, count +1.3%; NRG buyback $1.3bn, count +8.8%; APO buyback $1.1bn, count +2.2%; DASH buyback $1.0bn, count +1.3%; OVV buyback $815.0M, count +6.6%; HOOD buyback $789.0M, count +1.0%; CNX buyback $535.0M, count +4.9%; ROIV buyback $503.7M, count +6.1%; TLN buyback $502.0M, count +4.2%
- `19:34:53` basic and diluted counts both given for 3656; more than 5 points apart on 236: WHLR basic +1615200.0% diluted +60473.8%; SRTM basic +20329.8% diluted +2606.9%; IVF basic +21091.6% diluted +25987.2%; SSM basic +37.4% diluted +2911.2%; AHT basic +11.0% diluted +1214.1%; SABS basic +774.6% diluted +19.7%; SOAR basic +1242.5% diluted +646.8%; BRLT basic +13.1% diluted +598.7%
- `19:34:53` the count's basis: {'basic': 3802, None: 166, 'diluted': 21}
- `19:34:53` no market value for 125: 104 have no close, 0 no share count
## E. what must hold

- `19:34:53` ✅ no filer number or filing number is copied
- `19:34:53` ✅ the three eligibility marks are false
- `19:34:53` ✅ every read is its threshold on the share count
- `19:34:53` share count change over a year: median +1.00%, 10th percentile -4.31%, 90th +89.47%
- `19:34:53` ✅ Apple reads as its 10-K does: buyback $86.4bn, share count -1.92%
- `19:34:53` ✅ dry run clean: the desk can be built from the kept filings in 260 s; nothing was written
