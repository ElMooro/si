# ops 7231 - the Share Flows desk engine on the real warehouse (dry run, nothing written)

**Status:** success  
**Duration:** 250.8s  
**Finished:** 2026-12-03T19:10:17+00:00  

## Data

| companies | problems | rows | seconds |
|---|---|---|---|
| 4098 | 0 | 4174 | 251 |

## Log
## A. the run

- `19:10:17` ran 251 s; 5,899 objects read; wrote nothing; version 1.0.0; price day 2026-12-02
- `19:10:17` filers: {'filers': 5893, 'read': 5893, 'unreadable': 0, 'no_twelve_months': 1758, 'too_old': 24, 'left': 0}
- `19:10:17` documents: desk 382,100 B, table 1,157,620 B (4,174 rows); missing: nothing
- `19:10:17` ✅ the pass was whole (0 left, 0 unreadable of 5893)
- `19:10:17` ✅ one pass takes 251 s here; the function has 900 s
- `19:10:17` ✅ the documents are light enough for a page
- `19:10:17` ✅ 4,174 rows
## B. the population

- `19:10:17` companies 4,098 (old 76); with a share count 3,868; with a market value 3,954; with insider trades 853
- `19:10:17` reads: BUYBACK_HEAVY 603; SHRINKING 395; NEUTRAL 1148; DILUTING 597; HEAVY_DILUTION 708; EXTREME_DILUTION 417
- `19:10:17` flags: SBC_WASH 167; BUYBACK_BLUFF 197; MGMT_SELLING_INTO_BUYBACK 74; INSIDER_CONVICTION 28; DEATH_SPIRAL 145
- `19:10:17` twelve months, all companies: buybacks $1227.8bn; stock sold $193.1bn; stock pay $390.7bn; dividends $727.9bn; median share count change +1.09%
- `19:10:17`    reports a buyback                               2030 of 4098
- `19:10:17`    reports stock sold                              2655 of 4098
- `19:10:17`    reports stock pay                               3645 of 4098
- `19:10:17`    reports dividends                               1552 of 4098
- `19:10:17`    reports a share count                           3868 of 4098
- `19:10:17`    reports a three-year change                     3422 of 4098
- `19:10:17`    reports a quarter change                        3147 of 4098
- `19:10:17`    reports a line older than the company's twelve months  1249 of 4098
- `19:10:17` share count from two filings (marked, off the ranked boards): 9: SJM -1.1%; VRDN +23.1%; DKL +0.7%; PURR +236349448.9%; WBI +28.4%; METC -99.9%; RICK -13.0%; DTCX +246.9%; HCTI -80.4%
- `19:10:17` twelve months ending: oldest 2026-05-31, median 2026-09-30, newest 2026-12-31
- `19:10:17` a negative cash line (a reversal as reported): 86: CAT bb $8.1bn iss -$108.0M sbc $267.0M; COP bb $6.4bn iss -$83.0M sbc $336.0M; PNFP bb - iss -$21.1M sbc $141.6M; TRMB bb $688.9M iss -$16.2M sbc $153.7M; R bb $541.0M iss -$10.0M sbc $39.0M; BXP bb - iss -$422K sbc $50.5M; BRX bb - iss -$392K sbc $14.4M; BPOP bb -$79.5M iss - sbc -; BOKF bb $316.6M iss -$6.3M sbc $22.0M; IDCC bb $85.5M iss -$1K sbc $60.3M
- `19:10:17` the largest buyback yields of all, any size: ULE +1050.5% of $1.8bn; BOIL +675.2% of $2.8bn; YCL +668.8% of $2.9bn; UVXY +655.1% of $2.9bn; VIXY +639.3% of $3.0bn; SCO +612.4% of $3.1bn; FETH +456.4% of $789.7M; VIXM +425.7% of $4.5bn; KOLD +401.0% of $4.8bn; GLL +369.3% of $5.2bn; AGQ +341.6% of $5.6bn; UGL +337.1% of $5.7bn
## C. names anyone can check against a 10-K

- `19:10:17`    AAPL   Apple Inc.             SHRINKING        count -1.90% (qoq -, 3y -2.36%/yr, diluted) | buyback $86.4bn (+1.69%) | sold - | pay $13.8bn (+0.27%) | div $15.7bn | net +1.69% | total +2.00% | cap $5100.1bn P/E 39.0813 | insiders +- -$52.7M | to 2026-09-26 ['MGMT_SELLING_INTO_BUYBACK']
- `19:10:17`    MSFT   MICROSOFT CORP         NEUTRAL          count -0.27% (qoq -, 3y -0.09%/yr, diluted) | buyback $21.0bn (+0.59%) | sold $1.9bn | pay $12.6bn (+0.35%) | div $27.0bn | net +0.54% | total +1.30% | cap $3538.9bn P/E 24.8846 | insiders +- -- | to 2026-09-30 
- `19:10:17`    GOOGL  Alphabet Inc.          NEUTRAL          count +1.35% (qoq +0.48%, 3y -2.41%/yr, diluted) | buyback $5.9bn (+0.17%) | sold - | pay $30.4bn (+0.85%) | div $10.2bn | net +0.17% | total +0.45% | cap $3585.3bn P/E 15.2287 | insiders +- -- | to 2026-09-30 late:['dividends'] 
- `19:10:17`    META   Meta Platforms, Inc.   NEUTRAL          count +0.04% (qoq +0.27%, 3y -1.60%/yr, diluted) | buyback $0K (+0.00%) | sold - | pay $26.9bn (+1.63%) | div $5.4bn | net +0.00% | total +0.33% | cap $1652.1bn P/E 22.0505 | insiders +- -$5.7M | to 2026-09-30 
- `19:10:17`    NVDA   NVIDIA CORP            SHRINKING        count -1.01% (qoq -0.43%, 3y -0.74%/yr, diluted) | buyback $55.3bn (+1.51%) | sold $789.0M | pay $7.2bn (+0.20%) | div $6.8bn | net +1.49% | total +1.67% | cap $3663.6bn P/E 19.1808 | insiders +- -- | to 2026-07-26 
- `19:10:17`    AMZN   AMAZON.COM, INC.       NEUTRAL          count +0.78% (qoq +0.24%, 3y +2.04%/yr, diluted) | buyback - (-) | sold - | pay $19.9bn (+0.70%) | div - | net - | total - | cap $2838.1bn P/E 21.2183 | insiders +- -$17.7M | to 2026-09-30 
- `19:10:17`    TSLA   Tesla, Inc.            NEUTRAL          count +0.42% (qoq +0.03%, 3y +0.51%/yr, diluted) | buyback - (-) | sold $928.0M | pay $4.3bn (+0.26%) | div - | net -0.06% | total -0.06% | cap $1678.3bn P/E 466.582 | insiders +- -- | to 2026-09-30 
- `19:10:17`    XOM    not in the table
- `19:10:17`    JPM    JPMORGAN CHASE & CO    BUYBACK_HEAVY    count -3.06% (qoq -0.42%, 3y -2.16%/yr, diluted) | buyback $24.5bn (+2.84%) | sold - | pay $4.1bn (+0.48%) | div $17.5bn | net +2.84% | total +4.86% | cap $863.3bn P/E 13.6367 | insiders +- -- | to 2026-09-30 
- `19:10:17`    BRK.B  BERKSHIRE HATHAWAY INC NEUTRAL          count +0.05% (qoq +0.01%, 3y -0.13%/yr, basic) | buyback - (-) | sold - | pay - (-) | div - | net - | total - | cap $1223.6bn P/E 15.8741 | insiders +- -- | to 2026-09-30 
- `19:10:17`    WMT    Walmart Inc.           NEUTRAL          count -0.74% (qoq -0.33%, 3y -0.74%/yr, diluted) | buyback $8.9bn (+0.89%) | sold - | pay $3.6bn (+0.36%) | div $7.8bn | net +0.89% | total +1.66% | cap $1004.7bn P/E 48.3359 | insiders +- -$1000K | to 2026-10-31 late:['stock_comp'] 
- `19:10:17`    ORCL   Oracle Corporation     DILUTING         count +3.13% (qoq -, 3y +1.75%/yr, diluted) | buyback $95.0M (+0.03%) | sold $21.4bn | pay $4.8bn (+1.44%) | div $5.9bn | net -6.36% | total -4.58% | cap $334.2bn P/E 16.8009 | insiders +- -- | to 2026-08-31 late:['buybacks', 'tax_withheld'] 
- `19:10:17`    AVGO   Broadcom Inc.          NEUTRAL          count +0.56% (qoq +0.23%, 3y +4.67%/yr, diluted) | buyback $8.4bn (+0.52%) | sold $216.0M | pay $8.5bn (+0.52%) | div $12.1bn | net +0.51% | total +1.25% | cap $1624.8bn P/E 43.4133 | insiders +- -- | to 2026-08-02 
- `19:10:17`    HD     HOME DEPOT, INC.       NEUTRAL          count +0.20% (qoq +0.10%, 3y -0.98%/yr, diluted) | buyback $0K (+0.00%) | sold $335.0M | pay $575.0M (+0.16%) | div $9.3bn | net -0.09% | total +2.51% | cap $355.6bn P/E 24.7451 | insiders +- -$11.9M | to 2026-11-01 late:['buybacks'] 
- `19:10:17`    CVX    Chevron Corp           NEUTRAL          count +0.87% (qoq -0.62%, 3y -1.47%/yr, diluted) | buyback $11.1bn (+2.63%) | sold $1.5bn | pay - (-) | div $13.9bn | net +2.27% | total +5.57% | cap $420.8bn P/E 15.8348 | insiders +- -$2.3M | to 2026-09-30 late:['tax_withheld'] ['MGMT_SELLING_INTO_BUYBACK']
- `19:10:17`    PLTR   Palantir Technologies  NEUTRAL          count +0.11% (qoq +0.20%, 3y +7.52%/yr, diluted) | buyback $75.0M (+0.02%) | sold $30.9M | pay $982.1M (+0.22%) | div - | net +0.01% | total +0.01% | cap $443.0bn P/E 129.465 | insiders +- -$530K | to 2026-09-30 late:['buybacks', 'tax_withheld'] 
- `19:10:17`    SNOW   SNOWFLAKE INC.         DILUTING         count +4.19% (qoq +1.12%, 3y +1.93%/yr, diluted) | buyback $682.9M (+0.65%) | sold $226.0M | pay $1.6bn (+1.56%) | div - | net +0.43% | total +0.43% | cap $105.4bn P/E -94.2429 | insiders +- -$98.2M | to 2026-07-31 
- `19:10:17`    GME    GameStop Corp.         DILUTING         count +8.44% (qoq +0.05%, 3y +21.76%/yr, diluted) | buyback - (-) | sold $0K | pay $30.7M (+0.24%) | div - | net +0.00% | total +0.00% | cap $13.0bn P/E 16.9013 | insiders +- -- | to 2026-08-01 late:['issuance'] 
- `19:10:17`    AMC    AMC ENTERTAINMENT HOLD HEAVY_DILUTION   count +74.78% (qoq +24.18%, 3y +65.26%/yr, diluted) | buyback - (-) | sold - | pay $30.5M (+1.15%) | div - | net - | total - | cap $2.7bn P/E -11.037 | insiders +- -- | to 2026-09-30 
- `19:10:17`    MSTR   STRATEGY INC           HEAVY_DILUTION   count +35.72% (qoq +21.42%, 3y +34.86%/yr, diluted) | buyback - (-) | sold $18.1bn | pay $50.9M (+0.14%) | div - | net -50.65% | total -50.65% | cap $35.7bn P/E -1.70636 | insiders +- -- | to 2026-09-30 late:['tax_withheld'] 
- `19:10:17`    COIN   Coinbase Global, Inc.  SHRINKING        count -1.36% (qoq +9.33%, 3y +8.91%/yr, diluted) | buyback $2.0bn (+7.12%) | sold $18.8M | pay $949.9M (+3.32%) | div - | net +7.06% | total +7.06% | cap $28.6bn P/E -42.7273 | insiders +- -$223K | to 2026-09-30 
- `19:10:17`    CVNA   CARVANA CO.            NEUTRAL          count +1.17% (qoq -0.01%, 3y +30.54%/yr, diluted) | buyback - (-) | sold $15.0M | pay $97.0M (+0.12%) | div - | net -0.02% | total -0.02% | cap $80.2bn P/E 46.9824 | insiders +- -- | to 2026-09-30 
- `19:10:17`    RIVN   Rivian Automotive, Inc HEAVY_DILUTION   count +18.52% (qoq +9.13%, 3y +9.11%/yr, diluted) | buyback - (-) | sold $2.7bn | pay $824.0M (+4.60%) | div - | net -14.97% | total -14.97% | cap $17.9bn P/E -5.43363 | insiders +- -- | to 2026-09-30 
- `19:10:17`    FITB   Fifth Third Bancorp    HEAVY_DILUTION   count +36.70% (qoq +0.12%, 3y -1.09%/yr, diluted) | buyback $0K (+0.00%) | sold $1.0M | pay $254.0M (+0.55%) | div $1.4bn | net -0.00% | total +3.07% | cap $45.9bn P/E 17.047 | insiders +- -- | to 2026-09-30 late:['issuance'] 
## D. the boards' leaders

- `19:10:17` top_buybacks                 (60 rows): ULE +1050.5% ($19.1bn, count -); BOIL +675.2% ($19.1bn, count -); YCL +668.8% ($19.1bn, count -); UVXY +655.1% ($19.1bn, count -); VIXY +639.3% ($19.1bn, count -); SCO +612.4% ($19.1bn, count -); FETH +456.4% ($3.6bn, count -); VIXM +425.7% ($19.1bn, count -); KOLD +401.0% ($19.1bn, count -); GLL +369.3% ($19.1bn, count -)
- `19:10:17` largest_buybacks_usd         (60 rows): AAPL $86.4bn (count -1.9%); NVDA $55.3bn (count -1.0%); CRM $35.1bn (count -14.7%); BAC $25.6bn (count -5.3%); AMJB $24.5bn (count -3.1%); JPM $24.5bn (count -3.1%); VYLD $24.5bn (count -3.1%); MSFT $21.0bn (count -0.3%); V $20.5bn (count -); AGQ $19.1bn (count -)
- `19:10:17` shrinking_fastest            (60 rows): TKO -62.7% (buyback $1.2bn, cap $14.8bn); LB -61.9% (buyback -, cap $2.4bn); KROS -49.9% (buyback $376.5M, cap $276.1M); RSI -48.9% (buyback $13.5M, cap $1.3bn); RRR -43.4% (buyback $113.2M, cap $2.6bn); FXY -42.2% (buyback -, cap $433.0M); PSEC -40.2% (buyback -, cap $690.7M); OPTU -39.9% (buyback -, cap $271.4M); AMCX -25.6% (buyback $37.6M, cap $386.1M); SCHL -25.0% (buyback $291.2M, cap $694.6M)
- `19:10:17` insider_conviction           (28 rows): TEAM bought $20.6M by 1 (count -2.3%); CRBG bought $19.6M by 1 (count -17.3%); DOLE bought $12.9M by 1 (count -1.1%); LRN bought $8.1M by 1 (count -8.9%); PLBY bought $7.8M by 1 (count -5.7%); PSEC bought $7.8M by 1 (count -40.2%); AN bought $1.7M by 4 (count -12.6%); CACC bought $1.5M by 1 (count -9.2%); BXMT bought $1.1M by 2 (count -2.2%); FBRT bought $998K by 1 (count -10.9%)
- `19:10:17` mgmt_selling_into_buyback    (60 rows): PRMB sold $616.1M, buyback +2.3%; BLKB sold $415.1M, buyback +9.0%; AXP sold $99.4M, buyback +3.1%; STZ sold $97.9M, buyback +3.2%; CRBG sold $110.0M, buyback +18.2%; CPAY sold $85.3M, buyback +7.8%; CHYM sold $53.2M, buyback +2.2%; AAPL sold $52.7M, buyback +1.7%; CSCO sold $47.6M, buyback +1.5%; WEX sold $46.0M, buyback +4.2%
- `19:10:17` sbc_washers                  (60 rows): CSCO buyback $6.1bn, pay $3.7bn, sold $805.0M, count -0.4%; NOW buyback $2.8bn, pay $2.3bn, sold $233.0M, count -0.4%; FDX buyback $2.0bn, pay $204.0M, sold $1.1bn, count +0.8%; BLK buyback $1.8bn, pay $1.3bn, sold $141.0M, count -0.4%; DASH buyback $1.0bn, pay $1.1bn, sold $5.0M, count -0.3%; CDNS buyback $1.0bn, pay $543.0M, sold $146.9M, count +0.5%; SNAP buyback $851.3M, pay $1.0bn, sold $374K, count +0.2%; TWLO buyback $646.8M, pay $586.1M, sold $41.4M, count +1.6%; AKAM buyback $615.7M, pay $526.1M, sold $71.9M, count +4.4%; OKTA buyback $505.0M, pay $476.0M, sold $13.0M, count +1.6%
- `19:10:17` top_diluters                 (60 rows): FLY +79.4% (sold $184.2M, cap $3.8bn); PTRN +79.3% (sold $0K, cap $4.2bn); HTFL +77.7% (sold $13.6M, cap $4.0bn); AMC +74.8% (sold -, cap $2.7bn); TEX +72.2% (sold -, cap $6.8bn); OCFC +72.0% (sold $2.9M, cap $1.7bn); DNOW +71.9% (sold -, cap $2.5bn); ASMB +71.7% (sold $609K, cap $498.2M); ANRO +71.7% (sold $2.2M, cap $1.3bn); RDW +71.6% (sold $747.2M, cap $1.8bn)
- `19:10:17` extreme_diluters             (60 rows): BDCI +416849800% (sold $260.6M, cap $354.9M); PURR +236349449% (sold $1.9bn, cap $2.2bn); HIND +1733131% (sold -$4.3M, cap $7.2M); CTNT +210074% (sold -, cap $2.1M); VIVK +155359% (sold $9.7M, cap -); FVCB +99592% (sold $1.2M, cap $279.5M); CDT +96633% (sold $8.1M, cap -); HGTY +82227% (sold -, cap $2.1bn); ALLR +80342% (sold $0K, cap $7.9M); HSDT +64567% (sold $453.9M, cap $101.2M)
- `19:10:17` ✅ every board has rows
## E. what must hold

- `19:10:17` ✅ no filer number or filing number is copied
- `19:10:17` ✅ the three eligibility marks are false
- `19:10:17` ✅ every read is its threshold on the share count
- `19:10:17` share count change over a year: median +1.09%, 10th percentile -4.81%, 90th +92.02%
- `19:10:17` ✅ Apple reads as its 10-K does: buyback $86.4bn, share count -1.90%
- `19:10:17` ✅ dry run clean: the desk can be built from the kept filings in 251 s; nothing was written
