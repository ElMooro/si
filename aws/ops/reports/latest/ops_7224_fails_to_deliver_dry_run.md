# ops 7224 - the fails-to-deliver engine on the real kept records (dry run, nothing written)

**Status:** success  
**Duration:** 11.4s  
**Finished:** 2026-12-03T17:10:12+00:00  

## Data

| as_of | problems | rows | seconds | symbols | usd_millions |
|---|---|---|---|---|---|
| 2026-11-13 | 0 | 14058 | 7.6 | 18512 | 7171.3 |

## Log
## A. the run

- `17:10:08` ran 7.6 s (records read in 5.1 s); 279 objects read; wrote nothing
- `17:10:08` read: 256 record files, 18,542 records, 720,793 observations, 18,512 symbols; latest settlement date 2026-11-13 of 125 dates
- `17:10:08` documents: desk 164,696 B, table 1,966,177 B (14,058 rows), history 256 files 11,599,569 B in all
- `17:10:08` warehouse: class known for 12,573 symbols, share count for 5,873, volume for 12,161 (sessions 2026-10-19 .. 2026-11-13, 20); missing: nothing
- `17:10:08` ✅ the run completes well inside the function's 300 s (8 s here)
- `17:10:08` ✅ the desk and the table are light enough for a page (164,696 B, 1,966,177 B)
- `17:10:09` a history file: smallest 30,379 B, median 45,038 B, largest 63,364 B
- `17:10:09` ✅ the largest history file is a light read (63,364 B)
## B. the latest date

- `17:10:09` 2026-11-13: 7,583 securities, 488,618,480 shares, $7,171.3M at the SEC's previous-day price (37 with no price); the date before $17,384.5M (-58.75%); twenty-date average $5,687.3M (26.09%); rank in the window 13 of 125
- `17:10:09` by class: Fund $4,836.7M in 3,258 securities; Stock $1,985.3M in 2,765 securities; Not on the exchange list $193.5M in 1,166 securities; ADR $149.1M in 191 securities; Preferred $4.4M in 30 securities; Unit $1.4M in 33 securities; Structured product $0.8M in 49 securities; Warrant or right $0.1M in 91 securities
- `17:10:09` new on the list 1467, cleared 3484, standing 13+ days with 10,000+ shares 155, threshold-like 8; share count known for 3081, volume for 6356
- `17:10:09` dollars by date, last ten: 10-30 $3,919.4M; 11-02 $3,873.7M; 11-03 $3,295.2M; 11-04 $2,842.5M; 11-05 $5,220.9M; 11-06 $12,140.7M; 11-09 $7,572.1M; 11-10 $6,256.3M; 11-12 $17,384.5M; 11-13 $7,171.3M
## C. the boards' leaders

- `17:10:09` largest in dollars                 (60 rows): SOXL $537.8M; IDEQ $281.6M; FELC $238.8M; CRWV $181.5M; EMB $160.4M; HYG $149.3M; XTEN $146.9M; TQQQ $111.4M; EWT $109.5M
- `17:10:09` largest stocks                     (60 rows): CRWV $181.5M; IREN $80.5M; MU $71.0M; CBRS $59.9M; NVDA $50.8M; AAPL $47.7M; ABNB $43.5M; LOW $41.0M; PEP $40.2M
- `17:10:09` largest funds                      (60 rows): SOXL $537.8M; IDEQ $281.6M; FELC $238.8M; EMB $160.4M; HYG $149.3M; XTEN $146.9M; TQQQ $111.4M; EWT $109.5M; SOXX $95.1M
- `17:10:09` largest against shares outstanding (60 rows): LICN 2010.86% of shares out; VIVK 408.88% of shares out; YFOR 337.60% of shares out; PARA 284.02% of shares out; NTCL 100.00% of shares out; CHSN 76.89% of shares out; YMT 73.86% of shares out; OGEN 55.20% of shares out; GP 45.73% of shares out
- `17:10:09` largest against a day's volume     (60 rows): GIND 13.2 days of volume; SLVY 12.8 days of volume; XQTM 10.4 days of volume; NSIG 8.9 days of volume; MAYU 8.3 days of volume; JLCO 7.8 days of volume; NUMI 7.6 days of volume; IDEQ 7.1 days of volume; MUNX 7.0 days of volume
- `17:10:09` largest rises                      (60 rows): SOXL +$473.6M; IDEQ +$281.5M; FELC +$237.8M; EMB +$158.7M; HYG +$149.2M; XTEN +$146.9M; TQQQ +$103.0M; SOXX +$84.7M; CWI +$77.0M
- `17:10:09` new on the list                    (60 rows): PYLD $34.1M; NTES $23.3M; FWONK $14.5M; AMP $13.9M; JMBS $6.9M; NWE $5.9M; WPM $5.8M; TSLG $4.6M; FTS $4.4M
- `17:10:09` threshold-like                     (8 rows): WORX 1.80% of shares out; YMT 73.86% of shares out; OPTT 4.02% of shares out; PARA 284.02% of shares out; SMTK 36.84% of shares out; CHSN 76.89% of shares out; OMH 9.27% of shares out; STAK 1.57% of shares out
- `17:10:09` longest standing with size         (60 rows): IDEQ 45 days; IREN 2 days; NVDA 16 days; MSTR 15 days; AMDL 16 days; NBIL 16 days; XOM 14 days; MUU 47 days; BMNU 21 days
- `17:10:09` cleared                            (60 rows): MIR was 9,341,000 sh; LFST was 2,213,409 sh; SPYR was 1,500,000 sh; FLIN was 1,492,501 sh; EWN was 1,380,504 sh; BTBT was 1,132,617 sh; EQPT was 1,035,364 sh; SRTM was 1,011,231 sh; ARRY was 987,874 sh
- `17:10:09`     CRWV  CoreWeave, Inc. Class A Common Sto  Stock  3,207,360 sh at 56.6 = $181.5M; before 1,804,771; 3 days in a row, 72 of 125 dates; peak 3,207,360 on 2026-11-13; 0.577% of shares out; 0.044 days of volume
- `17:10:09`     IREN  IREN Limited Ordinary Shares  Stock  4,131,717 sh at 19.48 = $80.5M; before 6,548,112; 28 days in a row, 102 of 125 dates; peak 6,548,112 on 2026-11-12; 0.974% of shares out; 0.061 days of volume
- `17:10:09`     MU  Micron Technology, Inc.  Stock  88,910 sh at 798.44 = $71.0M; before 13,361; 2 days in a row, 82 of 125 dates; peak 814,603 on 2026-06-17; 0.008% of shares out; 0.003 days of volume
- `17:10:09`     CBRS  Cerebras Systems Inc. Class A Comm  Stock  612,278 sh at 97.75 = $59.9M; before 612,421; 5 days in a row, 84 of 125 dates; peak 833,844 on 2026-05-18; 0.252% of shares out; 0.049 days of volume
- `17:10:09`     NVDA  Nvidia Corp  Stock  305,593 sh at 166.19 = $50.8M; before 105,370; 16 days in a row, 108 of 125 dates; peak 548,756 on 2026-07-27; 0.001% of shares out; 0.001 days of volume
## D. the arithmetic against a second count made here from the record files

- `17:10:12` ✅ securities on 2026-11-13: the desk 7,583, the second count 7,583
- `17:10:12` ✅ shares: the desk 488,618,480, the second count 488,618,480
- `17:10:12` ✅ dollars: the desk $7,171.3M, the second count $7,171.3M (a symbol with one unpriced record on the date carries no dollar figure on the desk)
- `17:10:12` ✅ every table row's balance equals the second count (14058 rows; differing: none)
- `17:10:12` ✅ the table lists every symbol on the list (7583) and 6475 just off it
- `17:10:12` ✅ a symbol on the list stands at least one day; one off it stands none
- `17:10:12` ✅ dollars = shares x the SEC's price on every single-record row
- `17:10:12` ✅ no reported CUSIP is copied into the desk or the table (400 looked for)
- `17:10:12` ✅ calls_eligible is false
- `17:10:12` ✅ sizing_eligible is false
- `17:10:12` ✅ forecast_qualified is false
- `17:10:12`   engine: {"ok": true, "version": "1.0.0", "dry_run": true, "as_of": "2026-11-13", "dates": 125, "files_read": 256, "records": 18542, "observations": 720793, "symbols": 18512, "rows": 14058, "read_s": 5.1, "securities": 7583, "usd": 7171339848.31, "desk_bytes": 164696, "table_bytes": 1966177, "history_files": 256, "history_bytes": 11599569, "missing": [], "history_written": null, "seconds": 7.6}
- `17:10:12` ✅ dry run clean: the desk can be built from the kept records in 8 s; nothing was written
