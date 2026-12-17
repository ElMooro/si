## 1. deploys and schedules

**Status:** success  
**Duration:** 84.1s  
**Finished:** 2026-12-17T08:42:52+00:00  

## Log
- `08:41:28` ✅ justhodl-stat-arb role matches config.json
- `08:41:28` justhodl-stat-arb zip 1316214 bytes
- `08:41:28`   Lambda exists — updating
- `08:41:34` ✅   ✓ updated justhodl-stat-arb
- `08:41:39` ✅ justhodl-stat-arb Active, 2048 MB, 900 s, modified 2026-12-17T08:41:34.000+0000
- `08:41:40` justhodl-stat-arb scheduler {"phase": "scheduler_configuration", "status": "VERIFIED", "function": "justhodl-stat-arb"}
- `08:41:40` ✅ schedule justhodl-stat-arb-daily cron(20 22 * * ? *) ENABLED
- `08:41:40` ✅ justhodl-event-desk role matches config.json
- `08:41:40` justhodl-event-desk zip 1324603 bytes
- `08:41:40`   Lambda exists — updating
- `08:41:44` ✅   ✓ updated justhodl-event-desk
- `08:41:49` ✅ justhodl-event-desk Active, 2048 MB, 900 s, modified 2026-12-17T08:41:44.000+0000
- `08:41:49` justhodl-event-desk scheduler {"phase": "scheduler_configuration", "status": "VERIFIED", "function": "justhodl-event-desk"}
- `08:41:49` ✅ schedule justhodl-event-desk-daily cron(50 22 * * ? *) ENABLED
- `08:41:50` ✅ bucket schedule manifest already lists both
## 2. runs

- `08:42:51` justhodl-stat-arb log: REPORT RequestId: a2a76dbd-4c22-4466-aa8b-8c17ffa8ec70	Duration: 33815.51 ms	Billed Duration: 33973 ms	Memory Size: 2048 MB	Max Memory Used: 946 MB	Init Duration: 156.93 ms	
XRAY TraceId: 1-6b23a04e-19c923b5715c37786f50f1e1	SegmentId: efb9f552dfa91055	Sampled: true
- `08:42:51` ✅ justhodl-stat-arb wrote data/stat-arb.json
- `08:42:52` justhodl-event-desk log: REPORT RequestId: cb2a82a3-66a5-4c0e-bd4f-ba64d885d1da	Duration: 10154.77 ms	Billed Duration: 10330 ms	Memory Size: 2048 MB	Max Memory Used: 346 MB	Init Duration: 175.10 ms	
XRAY TraceId: 1-6b23a04e-6d5a28005223c6000d3a009d	SegmentId: ae5e16e6189ae8d3	Sampled: true
- `08:42:52` ✅ justhodl-event-desk wrote data/event-desk.json
## stat-arb

- `08:42:52` reading: 3 setups (|z| 2 or more on a cointegrated spread) and 4 on watch among 991 spreads. S&P 500 against its equal-weight twin: z -2.04 (not cointegrated). Since 1996, 24526 of 84954 two-sigma signals reverted to half a sigma (29%).
- `08:42:52` counts {'setup': 3, 'watch': 4, 'in range': 43, 'not cointegrated': 941, 'no fit': 0} kinds {'index': 1, 'pair': 726, 'fund': 132, 'basket': 132} universe {'sectors': 11, 'symbols': 145, 'per_sector': 12} as_of 2026-12-16 notes []
- `08:42:52` record_all {"n": 84954, "reverted": 24526, "rate": 28.9, "avg_days": 26.2, "avg_pnl": 0.02, "first": "1996-01-02", "last": "2026-12-15"}
- `08:42:52` index row: {"a": "SPY", "b": "RSP", "z": -2.04, "half_life": 32.9, "adf_t": -2.01, "state": "not cointegrated", "since": "2003-05-01", "sessions": 5946, "record": {"n": 97, "reverted": 32, "rate": 33.0, "avg_days": 22.3, "avg_pnl": -0.02, "first": "2004-07-15", "last": "2026-10-07"}}
- `08:42:52` board index SPY~RSP z -2.04 hl 32.9 adf -2.01 not cointegrated rate 33.0
- `08:42:52` board basket JPM~basket:Financial Services z -2.55 hl 9.9 adf -3.67 setup rate 38.7
- `08:42:52` board pair CSCO~AMD z 2.12 hl 16.1 adf -3.43 setup rate 28.8
- `08:42:52` board fund TKO~XLC z 3.34 hl 14.0 adf -3.62 setup rate 36.0
- `08:42:52` board pair GEV~PWR z -1.51 hl 17.2 adf -3.48 watch rate 100.0
- `08:42:52` board pair KMI~SLB z 1.65 hl 14.9 adf -3.44 watch rate 29.1
- `08:42:52` board pair KMI~OXY z 1.62 hl 13.8 adf -3.46 watch rate 22.2
- `08:42:52` board pair KMI~FANG z 1.73 hl 11.2 adf -3.78 watch rate 25.0
- `08:42:52` years 31 first {'year': '1996', 'signals': 1596, 'reverted': 421, 'stopped': 811, 'timed_out': 364, 'rate': 26.4, 'avg_pnl': -0.52, 'avg_days': 26.3, 'signals_yoy_pct': 1.0, 'rate_yoy_pts': -3.7} last {'year': '2026', 'signals': 3219, 'reverted': 1047, 'stopped': 1613, 'timed_out': 559, 'rate': 32.5, 'avg_pnl': 0.69, 'avg_days': 25.9, 'signals_yoy_pct': 4.4, 'rate_yoy_pts': -2.1}
- `08:42:52` heat sectors 11, first Technology cells 12
- `08:42:52` ✅ stat-arb: 991 spreads, years from 1996
- `08:42:52` state {"engine": "justhodl-stat-arb", "version": "1.0.1", "updated": "2026-12-17T08:41:51+00:00", "prices": {"topped": 144, "re-read": 1}, "elapsed_s": 33.4, "bytes": 295021, "details": 41}
## event desk

- `08:42:52` reading: 49 pending deals priced; median spread 0.69%, median implied odds 94.1% (estimate). Largest S&P 500 deal: NSC by UNP at 18.0% spread. S&P 500 additions 2021-2026: +2.1% against SPY in the week before the effective date, -1.8% in the 20 sessions after.
- `08:42:52` summary {"deals": 55, "priced": 49, "cash": 35, "stock": 17, "mixed": 3, "sp500": 7, "median_spread_pct": 0.69, "median_annualized_pct": 2.3, "median_odds_pct": 94.1, "not_read": 137, "index_candidates": 43, "spinoffs": 12, "pending_spinoffs": 16, "stakes_new": 73}
- `08:42:52` notes []
- `08:42:52` deal NSC* <- UNP (Union Pacific) cash and stock cash 88.82 ratio 1.0 px 308.96 acqpx 275.75 offer 364.57 spread 18.0 ann 219.0 odds 0.0 close 2026-04-07/estimate unaff 2025-07-28 286.42/filing via DEFM14A 2025-10-01 flags ['below the downside estimate', 'wide spread: the market doubts the deal']
- `08:42:52` deal LITE* <- MRVL (Marvell) stock cash None ratio 4.5 px 630.44 acqpx 159.15 offer 716.175 spread 13.6 ann 27.0 odds 65.9 close 2027-06-19/estimate unaff 2026-11-20 460.54/estimate via S-4 2026-12-01 flags []
- `08:42:52` deal D* <- NEE (NextEra Energy) stock cash None ratio 0.8138 px 63.38 acqpx 80.09 offer 65.1772 spread 2.84 ann 34.5 odds 74.5 close 2026-12-04/estimate unaff 2026-05-15 61.73/filing via DEFM14A 2026-07-28 flags []
- `08:42:52` deal PTC* <- None () cash cash 205.0 ratio None px 196.49 acqpx None offer 205.0 spread 4.33 ann 10.1 odds 88.6 close 2027-05-22/estimate unaff 2026-10-02 144.03/filing via DEFM14A 2026-11-13 flags []
- `08:42:52` deal RRC* <- EQT (EQT) stock cash None ratio 0.987 px 44.55 acqpx 45.45 offer 44.8591 spread 0.69 ann 1.3 odds 90.2 close 2027-07-02/estimate unaff 2026-10-23 45.52/filing via S-4 2026-12-14 flags []
- `08:42:52` deal RXO* <- CHRW (C.H. Robinson) election cash 17.25 ratio 0.0856 px 28.98 acqpx 138.22 offer 29.0816 spread 0.35 ann 0.7 odds 98.7 close 2027-06-30/expected to close in the first half of 2027, subject to receipt of the required RXO stockholders and regulatory approvals and the satisfa unaff 2026-10-02 23.38/filing via DEFM14A 2026-12-10 flags []
- `08:42:52` deal SYNA* <- ON (ON SEMICONDUCTOR CORP) cash cash 123.0 ratio None px 117 acqpx 64.65 offer 123.0 spread 5.13 ann 62.4 odds None close 2027-01-11/estimate unaff 2026-06-04 141.09/estimate via DEFM14A 2026-10-19 flags ['offer close to the unaffected price: odds not read']
- `08:42:52` deal INSM <- None () cash cash 175.0 ratio None px 169.9 acqpx None offer 175.0 spread 3.0 ann 5.6 odds 83.7 close 2027-07-02/estimate unaff 2026-11-23 149.09/estimate via PREM14A 2026-12-14 flags []
- `08:42:52` deal PAG <- None () cash cash 212.0 ratio None px 212 acqpx None offer 212.0 spread 0.0 ann 0.0 odds 100.0 close 2027-06-12/estimate unaff 2026-11-12 213.25/estimate via SC 13E3 2026-11-24 flags []
- `08:42:52` deal CRBG <- None (New Equitable) stock cash None ratio 1.55516 px 30.8 acqpx None offer None spread None ann None odds None close 2026-10-12/estimate unaff 2026-03-10 24.62/estimate via DEFM14A 2026-06-23 flags ['acquirer price missing']
- `08:42:52` deal PEN <- None () cash cash 374.0 ratio None px 325.71 acqpx None offer 374.0 spread 14.83 ann 180.4 odds 16.7 close 2026-12-31/expected to be completed in 2026 unaff 2026-01-14 313.43/filing via DEFM14A 2026-04-01 flags []
- `08:42:52` deal EQH <- None (New Equitable) stock cash None ratio 1.55516 px 47.42 acqpx None offer None spread None ann None odds None close 2026-10-12/estimate unaff 2026-03-11 38.24/estimate via DEFM14A 2026-06-23 flags ['acquirer price missing']
- `08:42:52` deal SLAB <- None () cash cash 231.0 ratio None px 225.51 acqpx None offer 231.0 spread 2.43 ann 29.6 odds 94.1 close 2026-08-23/estimate unaff 2026-02-03 136.62/estimate via DEFM14A 2026-03-27 flags []
- `08:42:52` deal ADT <- None () cash cash 10.0 ratio None px 9.94 acqpx None offer 10.0 spread 0.6 ann 1.3 odds 98.2 close 2027-06-08/estimate unaff 2026-10-28 7.41/filing via DEFM14A 2026-12-02 flags []
- `08:42:52` deal LNTH <- None () cash cash 102.5 ratio None px 102.21 acqpx None offer 102.5 spread 0.28 ann 1.2 odds 97.0 close 2027-03-14/estimate unaff 2026-07-31 99.64/filing via DEFM14A 2026-09-08 flags []
- `08:42:52` deal CZR <- None () cash cash 31.0 ratio None px 29.36 acqpx None offer 31.0 spread 5.59 ann 27.9 odds 55.5 close 2027-02-28/estimate unaff 2026-08-03 29.73/estimate via DEFM14A 2026-08-26 flags []
- `08:42:52` deal MKTX <- None () cash cash 167.0 ratio None px 166.93 acqpx None offer 167.0 spread 0.04 ann 0.2 odds 99.9 close 2027-03-23/estimate unaff 2026-07-29 125.73/filing via DEFM14A 2026-09-18 flags []
- `08:42:52` deal VRNS <- None () cash cash 49.75 ratio None px 49.71 acqpx None offer 49.75 spread 0.08 ann 0.2 odds 99.4 close 2027-05-25/estimate unaff 2026-10-15 47.34/estimate via DEFM14A 2026-11-16 flags []
- `08:42:52` deal BRZE <- None () cash cash 47.5 ratio None px 46.56 acqpx None offer 47.5 spread 2.02 ann 4.3 odds 95.4 close 2027-06-08/estimate unaff 2026-10-19 30.04/filing via DEFM14A 2026-11-30 flags []
- `08:42:52` deal OPCH <- None () cash cash 32.05 ratio None px 31.45 acqpx None offer 32.05 spread 1.91 ann 4.6 odds 94.6 close 2027-05-16/estimate unaff 2026-10-05 23.37/filing via DEFM14A 2026-11-09 flags []
- `08:42:52` deal CCC <- None () cash cash 7.75 ratio None px 7.71 acqpx None offer 7.75 spread 0.52 ann 1.1 odds 95.2 close 2027-06-08/estimate unaff 2026-10-14 7.64/filing via DEFM14A 2026-11-30 flags []
- `08:42:52` deal ARX <- None () cash cash 20.25 ratio None px 20.01 acqpx None offer 20.25 spread 1.2 ann 2.9 odds 89.3 close 2027-05-18/estimate unaff 2026-10-16 19.75/estimate via DEFM14A 2026-12-01 flags []
- `08:42:52` deal OGN <- None () cash cash 14.0 ratio None px 13.94 acqpx None offer 14.0 spread 0.43 ann 5.2 odds 96.2 close 2026-12-18/estimate unaff 2026-05-14 13.36/estimate via DEFM14A 2026-06-17 flags []
- `08:42:52` deal SGRY <- None () cash cash 25.0 ratio None px 25.96 acqpx None offer 25.0 spread -3.7 ann -7.3 odds 100.0 close 2027-06-21/estimate unaff 2026-11-12 26.58/estimate via SC 13E3 2026-12-03 flags ['trading above terms: the market looks for a higher bid', 'price above the offer']
- `08:42:52` deal IHS <- None () cash cash 8.5 ratio None px 8.5 acqpx None offer 8.5 spread 0.0 ann 0.0 odds 100.0 close 2026-12-05/estimate unaff 2026-04-28 8.25/estimate via SC 13E3 2026-05-19 flags []
- `08:42:52` deal BWIN <- None () cash cash 32.5 ratio None px 32.23 acqpx None offer 32.5 spread 0.84 ann 2.2 odds 95.1 close 2027-05-03/estimate unaff 2026-09-11 29.65/filing via DEFM14A 2026-11-16 flags []
- `08:42:52` deal PAYO <- None () cash cash 7.4 ratio None px 7.22 acqpx None offer 7.4 spread 2.49 ann 14.9 odds 70.3 close 2027-02-16/estimate unaff 2026-07-29 7.12/estimate via DEFM14A 2026-08-11 flags []
- `08:42:52` deal VECO <- ACLS (Axcelis) stock cash None ratio 0.3575 px 38.4 acqpx 101.22 offer 36.1861 spread -5.77 ann -70.1 odds 100.0 close 2026-12-31/expected to close in the second half of 2026 unaff 2025-09-30 30.43/filing via DEFM14A 2025-12-31 flags ['trading above terms: the market looks for a higher bid', 'price above the offer']
- `08:42:52` deal LCII <- PATK (Patrick) stock cash None ratio 1.244 px 94.29 acqpx 77.22 offer 96.0617 spread 1.88 ann 3.5 odds 11.5 close 2027-06-30/expected to close in the first half of 2027 unaff 2026-06-29 100.12/filing via DEFM14A 2026-10-19 flags []
- `08:42:52` deal TRMK <- HWC (Hancock Whitney) stock cash None ratio 0.7463 px 37.49 acqpx 50.56 offer 37.7329 spread 0.65 ann 2.3 odds None close 2027-03-31/expected to be completed? A: Hancock Whitney and Trustmark expect to complete the merger late in the first quarter of 2027 unaff 2026-11-11 45.56/filing via DEFM14A 2026-12-14 flags ['offer close to the unaffected price: odds not read']
- `08:42:52` deal GFR <- None () cash cash 11.0 ratio None px 7.5 acqpx None offer 11.0 spread 46.67 ann 96.2 odds 38.6 close 2027-06-12/estimate unaff 2026-11-06 5.6/estimate via SC 13E3 2026-11-24 flags ['wide spread: the market doubts the deal']
- `08:42:52` deal SAFT <- None () cash cash 105.0 ratio None px 103.99 acqpx None offer 105.0 spread 0.97 ann 3.7 odds 90.7 close 2027-03-22/estimate unaff 2026-08-31 103.74/estimate via DEFM14A 2026-09-14 flags []
- `08:42:52` deal TCBK <- FHB (First Hawaiian) stock cash None ratio 2.095 px 44.1 acqpx 20.99 offer 43.974 spread -0.29 ann -2.4 odds None close 2027-01-29/estimate unaff 2026-07-10 53.64/filing via DEFM14A 2026-09-16 flags ['offer close to the unaffected price: odds not read']
- `08:42:52` deal HUN <- OLN (Olin) stock cash None ratio 0.5476 px 7.22 acqpx 13.22 offer 7.2393 spread 0.27 ann 0.5 odds None close 2027-06-30/expected to close in the first half of 2027 unaff 2026-06-15 15.89/filing via DEFM14A 2026-07-13 flags ['offer close to the unaffected price: odds not read']
- `08:42:52` deal GNK <- None () cash cash 23.5 ratio None px 22.52 acqpx None offer 23.5 spread 4.35 ann 52.9 odds None close 2026-06-08/estimate unaff 2026-04-20 24.18/estimate via SC 14D9 2026-05-15 flags ['offer close to the unaffected price: odds not read']
- `08:42:52` deal CSR <- IRT (IRT) stock cash None ratio 3.8 px 57.95 acqpx 15.29 offer 58.102 spread 0.26 ann 0.9 odds 98.5 close 2027-03-28/estimate unaff 2026-09-08 52.71/filing via DEFM14A 2026-10-07 flags []
- `08:42:52` deal BMBL <- None () cash cash 6.05 ratio None px 6.01 acqpx None offer 6.05 spread 0.67 ann 1.4 odds 92.5 close 2027-06-08/estimate unaff 2026-11-03 5.98/estimate via SC 13E3 2026-11-20 flags []
- `08:42:52` deal VREX <- None () cash cash 18.9 ratio None px 18.35 acqpx None offer 18.9 spread 3.0 ann 10.9 odds 73.8 close 2027-03-27/estimate unaff 2026-09-02 18.47/estimate via DEFM14A 2026-09-21 flags []
- `08:42:52` deal PRTH <- None () cash cash 8.05 ratio None px 7.95 acqpx None offer 8.05 spread 1.26 ann 3.0 odds 96.3 close 2027-05-18/estimate unaff 2026-09-18 5.83/filing via DEFM14A 2026-12-10 flags []
- `08:42:52` deal MG <- None () cash cash 20.35 ratio None px 20.29 acqpx None offer 20.35 spread 0.3 ann 0.8 odds 97.3 close 2027-05-03/estimate unaff 2026-09-17 19.84/filing via DEFM14A 2026-10-27 flags []
- `08:42:52` not priced LLY ELI LILLY & Co ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced MRK Merck & Co., Inc. ['SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced GILD GILEAD SCIENCES, INC. ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced MDT Medtronic Plc ['S-4'] share exchange into a much smaller company (MMED): looks like a split-off, not a takeover
- `08:42:52` not priced DVN DEVON ENERGY CORP/DE ['425', 'DEFM14A', 'S-4', 'S-4/A'] the filer is the buyer in this deal
- `08:42:52` not priced BIIB BIOGEN INC. ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced CCL Carnival Corp Ltd. ['425', 'DEFM14A', 'S-4', 'S-4/A'] terms not read from the filing yet
- `08:42:52` not priced CPRT COPART INC ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced VTRS Viatris Inc ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced NVS NOVARTIS AG ['SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced SNY Sanofi ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced GSK GSK plc ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced ARGX ARGENX SE ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced SKYD Skydance Corp ['SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced GMAB GENMAB A/S ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced FWONA Liberty Media Corp ['425', 'DEFM14A'] terms not read from the filing yet
- `08:42:52` not priced BNTX BioNTech SE ['425', 'F-4/A', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced NBIX NEUROCRINE BIOSCIENCES INC ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced WTRG Essential Utilities, Inc. ['425', 'DEFM14A'] the filer is the buyer in this deal
- `08:42:52` not priced CDE Coeur Mining, Inc. ['DEFM14A', 'PREM14A'] the filer is the buyer in this deal
- `08:42:52` not priced GSAT Globalstar, Inc. ['DEFM14C'] terms read ($1000 cash) are far from today's price, so they are left out until a filing reads cleanly
- `08:42:52` not priced AXTA Axalta Coating Systems Ltd. ['425', 'DEFM14A'] terms not read from the filing yet
- `08:42:52` not priced ELPC ENERGY CO OF PARANA ['SC 13E3/A'] terms not read from the filing yet
- `08:42:52` not priced DDS DILLARD'S, INC. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `08:42:52` not priced AMRX Amneal Pharmaceuticals, Inc. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `08:42:52` not priced VCTR Victory Capital Holdings, Inc. ['425', 'DEFM14A', 'PREM14A'] terms not read from the filing yet
- `08:42:52` not priced SUPN Supernus Pharmaceuticals, Inc. ['S-4'] terms read (1.5401 shares) are far from today's price, so they are left out until a filing reads cleanly
- `08:42:52` not priced IRDM Iridium Communications Inc. ['425', 'DEFM14A'] terms read ($27 cash) are far from today's price, so they are left out until a filing reads cleanly
- `08:42:52` not priced RIG Transocean Ltd. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `08:42:52` not priced GPGI GPGI, Inc. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `08:42:52` not priced NATL NCR Atleos Corp ['425', 'DEFM14A'] the filer is the buyer in this deal
- `08:42:52` not priced CORZ Core Scientific, Inc./tx ['425', 'DEFM14A'] terms read (0.1235 shares) are far from today's price, so they are left out until a filing reads cleanly
- `08:42:52` not priced UNF UNIFIRST CORP ['425', 'DEFM14A'] terms read ($155 cash + 0.772 shares) are far from today's price, so they are left out until a filing reads cleanly
- `08:42:52` not priced FSK FS KKR Capital Corp ['SC 14D9', 'SC 14D9/A', 'SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `08:42:52` not priced TWOD TWO HARBORS INVESTMENT CORP. ['425', 'DEFM14A', 'PREM14A'] terms read ($10.8 cash) are far from today's price, so they are left out until a filing reads cleanly
- `08:42:52` not priced RNW ReNew Energy Global plc ['SC 13E3', 'SC 13E3/A'] terms not read from the filing yet
- `08:42:52` not priced NG NovaGold Corp ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `08:42:52` not priced AUPH Aurinia Pharmaceuticals Inc. ['SC TO-T', 'SC TO-T/A'] the filer is the buyer in this deal
- `08:42:52` not priced DAN DANA Inc ['425', 'DEFM14A'] terms not read from the filing yet
- `08:42:52` not priced WAFD WAFD INC ['DEFM14A', 'PREM14A'] the filer is the buyer in this deal
- `08:42:52` board {"tight_carry": ["YTRA", "SLAB", "SMTI", "PTC", "OGN", "OPCH", "BRZE"], "doubted": ["NSC", "LCII", "PEN", "GFR", "UTMD", "CZR"], "above_terms": ["SGRY", "VECO", "ULBI", "LFCR", "SYBX"]}
- `08:42:52` index candidates 43: [('SCCO', 113.49, True), ('BAM', 78.55, True), ('LNG', 62.11, True), ('HEI', 49.81, True), ('UI', 43.59, True), ('WCN', 42.58, True), ('AU', 37.91, True), ('MDLN', 36.17, True), ('ALAB', 32.82, True), ('SUNB', 31.4, True), ('RPRX', 29.71, True), ('ATI', 27.54, True)]
- `08:42:52` index years 31, effect years [('2015', 23, 1.54, 0.31), ('2016', 29, -0.4, -1.52), ('2017', 25, 0.01, 1.24), ('2018', 24, -0.6, -0.46), ('2019', 18, 0.4, 2.02), ('2020', 16, 2.49, 1.22), ('2021', 19, -0.09, -2.39), ('2022', 15, 1.35, 2.0), ('2023', 14, 3.57, -4.11), ('2024', 14, 0.96, -6.54), ('2025', 19, 4.34, -2.11), ('2026', 16, 2.58, 1.94)], coverage {'done': 520, 'missing': 228, 'pending': 0}, typical {'years': '2021-2026', 'n': 97, 'run_in_pct': 2.12, 'after_pct': -1.79}
- `08:42:52` recent changes [('2026-12-04', 'RKT', 'TECH'), ('2026-12-02', 'SN', 'AES'), ('2026-11-05', 'OKTA', 'KVUE'), ('2026-10-06', '', 'CTVA'), ('2026-10-06', 'TWLO', 'WBD'), ('2026-10-01', 'VYLR', ''), ('2026-09-21', 'BE', 'TAP'), ('2026-09-21', 'P', 'TTD'), ('2026-09-21', 'ILMN', 'BLDR'), ('2026-08-18', 'RDDT', 'AVB')]
- `08:42:52` years [('2019', 6485, 599, -16.3, 4.7, 31.22, 20), ('2020', 6228, 582, -4.0, 2.71, 18.34, 16), ('2021', 12915, 529, 107.4, -3.25, 28.73, 19), ('2022', 7241, 561, -43.9, -1.6, -18.18, 16), ('2023', 6875, 627, -5.1, 0.19, 26.18, 15), ('2024', 5056, 726, -26.5, 4.93, 24.88, 17), ('2025', 7173, 740, 41.9, 8.59, 17.72, 19), ('2026', 6840, 710, -4.6, 2.37, 2.88, 21)]
- `08:42:52` spinoffs fresh 6 seasoned 6 pending 16; stakes 73 sp500 stakes 2
- `08:42:52` ✅ event desk priced 49 deals
- `08:42:52` state {"engine": "justhodl-event-desk", "version": "1.0.2", "updated": "2026-12-17T08:41:51+00:00", "elapsed_s": 10.1, "bytes": 280416, "edgar_rows": 11792, "deal_companies": 185, "cache": 344, "notes": []}
