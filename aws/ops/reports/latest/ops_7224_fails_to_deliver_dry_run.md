# ops 7224 - the fails-to-deliver engine on the real kept records (dry run, nothing written)

**Status:** success  
**Duration:** 13.2s  
**Finished:** 2026-12-03T18:13:33+00:00  

## Data

| as_of | problems | rows | seconds | symbols | usd_millions |
|---|---|---|---|---|---|
| 2026-11-13 | 0 | 14058 | 9.4 | 18512 | 7171.3 |

## Log
## A. the run

- `18:13:29` ran 9.4 s (records read in 5.8 s); 295 objects read; wrote nothing
- `18:13:29` read: 256 record files, 18,542 records, 720,793 observations, 18,512 symbols; latest settlement date 2026-11-13 of 125 dates
- `18:13:29` documents: desk 170,590 B, table 1,965,237 B (14,058 rows), history 256 files 11,593,335 B in all
- `18:13:29` warehouse: class known for 12,573 symbols, share count for 9,129, volume for 12,161 (sessions 2026-10-19 .. 2026-11-13, 20); missing: nothing
- `18:13:29` ✅ the run completes well inside the function's 300 s (9 s here)
- `18:13:29` ✅ the desk and the table are light enough for a page (170,590 B, 1,965,237 B)
- `18:13:30` a history file: smallest 30,368 B, median 45,026 B, largest 63,343 B
- `18:13:30` ✅ the largest history file is a light read (63,343 B)
- `18:13:30` share counts: brought by the shelf to 2026-12-03; split months read ['2026-05', '2026-06', '2026-07', '2026-08', '2026-09', '2026-10', '2026-11', '2026-12']; taken back before a later split for 428 symbols; the larger of two readings used for 59
## B. the latest date

- `18:13:30` 2026-11-13: 7,583 securities, 488,618,480 shares, $7,171.3M at the SEC's previous-day price (37 with no price); the date before $17,384.5M (-58.75%); twenty-date average $5,687.3M (26.09%); rank in the window 13 of 125
- `18:13:30` by class: Fund $4,836.7M in 3,258 securities; Stock $1,985.3M in 2,765 securities; Not on the exchange list $193.5M in 1,166 securities; ADR $149.1M in 191 securities; Preferred $4.4M in 30 securities; Other $2.3M in 173 securities
- `18:13:30` new on the list 1467, cleared 3484, standing 13+ days with 10,000+ shares 155, threshold-like 13; share count known for 4832, volume for 6356
- `18:13:30` share counts set aside (a balance above half the count on its date): 2
- `18:13:30` dollars by date, last ten: 10-30 $3,919.4M; 11-02 $3,873.7M; 11-03 $3,295.2M; 11-04 $2,842.5M; 11-05 $5,220.9M; 11-06 $12,140.7M; 11-09 $7,572.1M; 11-10 $6,256.3M; 11-12 $17,384.5M; 11-13 $7,171.3M
- `18:13:30` prices set aside as misprints: 2: IBDR 2026-06-30 reported at 24235.0; IBDS 2026-06-30 reported at 24220.0
- `18:13:30` off the scale in shares: 2026-06-29 at 2,735,347,919; the largest: XOM 320,137,071; GOOG 248,973,807; GOOGL 199,553,357; PG 177,681,901; HBAN 131,873,562; AMD 112,267,093
- `18:13:30` off the scale in usd: 2026-06-29 at $435,231.6M; the largest: GOOG $83,329.0M; GOOGL $67,327.3M; AMD $58,556.3M; XOM $43,711.5M; PG $26,478.2M; QCOM $20,589.8M
## C. the boards' leaders

- `18:13:30` largest in dollars                 (60 rows): SOXL $537.8M; IDEQ $281.6M; FELC $238.8M; CRWV $181.5M; EMB $160.4M; HYG $149.3M; XTEN $146.9M; TQQQ $111.4M; EWT $109.5M
- `18:13:30` largest stocks                     (60 rows): CRWV $181.5M; IREN $80.5M; MU $71.0M; CBRS $59.9M; NVDA $50.8M; AAPL $47.7M; ABNB $43.5M; LOW $41.0M; PEP $40.2M
- `18:13:30` largest funds                      (60 rows): SOXL $537.8M; IDEQ $281.6M; FELC $238.8M; EMB $160.4M; HYG $149.3M; XTEN $146.9M; TQQQ $111.4M; EWT $109.5M; SOXX $95.1M
- `18:13:30` largest against shares outstanding (60 rows): GP 45.73% of shares out; POAS 39.99% of shares out; VIVK 27.26% of shares out; LICN 20.11% of shares out; UVXY 14.88% of shares out; UVIX 14.12% of shares out; AAPD 11.07% of shares out; NTCL 10.00% of shares out; NVD 9.69% of shares out
- `18:13:30` largest against a day's volume     (60 rows): GIND 13.2 days of volume; SLVY 12.8 days of volume; XQTM 10.4 days of volume; NSIG 8.9 days of volume; MAYU 8.3 days of volume; JLCO 7.8 days of volume; NUMI 7.6 days of volume; IDEQ 7.1 days of volume; MUNX 7.0 days of volume
- `18:13:30` largest rises                      (60 rows): SOXL +$473.6M; IDEQ +$281.5M; FELC +$237.8M; EMB +$158.7M; HYG +$149.2M; XTEN +$146.9M; TQQQ +$103.0M; SOXX +$84.7M; CWI +$77.0M
- `18:13:30` new on the list                    (60 rows): PYLD $34.1M; NTES $23.3M; FWONK $14.5M; AMP $13.9M; JMBS $6.9M; NWE $5.9M; WPM $5.8M; TSLG $4.6M; FTS $4.4M
- `18:13:30` threshold-like                     (13 rows): WORX 1.80% of shares out; YMT 7.39% of shares out; OPTT 4.02% of shares out; UVIX 14.12% of shares out; NVD 9.69% of shares out; CHSN 0.77% of shares out; OMH 9.27% of shares out; PARA 2.84% of shares out; BBC 2.16% of shares out
- `18:13:30` longest standing with size         (60 rows): IDEQ 45 days; IREN 28 days; NVDA 16 days; MSTR 15 days; AMDL 16 days; NBIL 16 days; XOM 14 days; MUU 47 days; BMNU 21 days
- `18:13:30` cleared                            (60 rows): MIR was 9,341,000 sh; LFST was 2,213,409 sh; SPYR was 1,500,000 sh; FLIN was 1,492,501 sh; EWN was 1,380,504 sh; BTBT was 1,132,617 sh; EQPT was 1,035,364 sh; SRTM was 1,011,231 sh; ARRY was 987,874 sh
- `18:13:30`     CRWV  CoreWeave, Inc. Class A Common Sto  Stock  3,207,360 sh at 56.6 = $181.5M; before 1,804,771; 3 days in a row, 72 of 125 dates; peak 3,207,360 on 2026-11-13; 0.577% of shares out; 0.044 days of volume
- `18:13:30`     IREN  IREN Limited Ordinary Shares  Stock  4,131,717 sh at 19.48 = $80.5M; before 6,548,112; 28 days in a row, 102 of 125 dates; peak 6,548,112 on 2026-11-12; 0.974% of shares out; 0.061 days of volume
- `18:13:30`     MU  Micron Technology, Inc.  Stock  88,910 sh at 798.44 = $71.0M; before 13,361; 2 days in a row, 82 of 125 dates; peak 814,603 on 2026-06-17; 0.008% of shares out; 0.003 days of volume
- `18:13:30`     CBRS  Cerebras Systems Inc. Class A Comm  Stock  612,278 sh at 97.75 = $59.9M; before 612,421; 5 days in a row, 84 of 125 dates; peak 833,844 on 2026-05-18; 0.252% of shares out; 0.049 days of volume
- `18:13:30`     NVDA  Nvidia Corp  Stock  305,593 sh at 166.19 = $50.8M; before 105,370; 16 days in a row, 108 of 125 dates; peak 548,756 on 2026-07-27; 0.001% of shares out; 0.001 days of volume
## D. the arithmetic against a second count made here from the record files

- `18:13:33` ✅ securities on 2026-11-13: the desk 7,583, the second count 7,583
- `18:13:33` ✅ shares: the desk 488,618,480, the second count 488,618,480
- `18:13:33` ✅ dollars: the desk $7,171.3M, the second count $7,171.3M (a symbol with one unpriced record on the date carries no dollar figure on the desk)
- `18:13:33` ✅ every table row's balance equals the second count (14058 rows; differing: none)
- `18:13:33` ✅ the table lists every symbol on the list (7583) and 6475 just off it
- `18:13:33` ✅ a symbol on the list stands at least one day; one off it stands none
- `18:13:33` ✅ dollars = shares x the SEC's price on every single-record row
- `18:13:33` ✅ no reported CUSIP is copied into the desk or the table (400 looked for)
- `18:13:33` ✅ calls_eligible is false
- `18:13:33` ✅ sizing_eligible is false
- `18:13:33` ✅ forecast_qualified is false
- `18:13:33`   engine: {"ok": true, "version": "1.1.0", "dry_run": true, "as_of": "2026-11-13", "dates": 125, "files_read": 256, "records": 18542, "observations": 720793, "symbols": 18512, "rows": 14058, "read_s": 5.8, "securities": 7583, "usd": 7171339848.31, "desk_bytes": 170590, "table_bytes": 1965237, "history_files": 256, "history_bytes": 11593335, "missing": [], "history_written": null, "seconds": 9.3}
- `18:13:33` ✅ dry run clean: the desk can be built from the kept records in 9 s; nothing was written
