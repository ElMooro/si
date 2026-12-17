## 1. deploys and schedules

**Status:** success  
**Duration:** 602.4s  
**Finished:** 2026-12-17T07:54:17+00:00  

## Log
- `07:44:15` ✅ justhodl-stat-arb role matches config.json
- `07:44:15` justhodl-stat-arb zip 1316215 bytes
- `07:44:15`   Lambda exists — updating
- `07:44:18` ✅   ✓ updated justhodl-stat-arb
- `07:44:24` ✅ justhodl-stat-arb Active, 2048 MB, 900 s, modified 2026-12-17T07:44:18.000+0000
- `07:44:24` justhodl-stat-arb scheduler {"phase": "scheduler_configuration", "status": "VERIFIED", "function": "justhodl-stat-arb"}
- `07:44:24` ✅ schedule justhodl-stat-arb-daily cron(20 22 * * ? *) ENABLED
- `07:44:24` ✅ justhodl-event-desk role matches config.json
- `07:44:24` justhodl-event-desk zip 1323175 bytes
- `07:44:24`   Lambda exists — updating
- `07:44:29` ✅   ✓ updated justhodl-event-desk
- `07:44:35` ✅ justhodl-event-desk Active, 2048 MB, 900 s, modified 2026-12-17T07:44:29.000+0000
- `07:44:35` justhodl-event-desk scheduler {"phase": "scheduler_configuration", "status": "VERIFIED", "function": "justhodl-event-desk"}
- `07:44:35` ✅ schedule justhodl-event-desk-daily cron(50 22 * * ? *) ENABLED
- `07:44:35` ✅ bucket schedule manifest: added justhodl-stat-arb-daily, justhodl-event-desk-daily (backup backups/event-desk-20261217T074415Z/ in the private bucket)
## 2. runs

- `07:54:17` justhodl-stat-arb log: REPORT RequestId: da9162dc-44da-4f64-abf5-4b539cdff4fb	Duration: 46037.90 ms	Billed Duration: 46186 ms	Memory Size: 2048 MB	Max Memory Used: 936 MB	Init Duration: 147.87 ms	
XRAY TraceId: 1-6b2392e3-0d6396a351b1cf9d30d550cf	SegmentId: 4ee272891b12be1b	Sampled: true
- `07:54:17` ✅ justhodl-stat-arb wrote data/stat-arb.json
- `07:54:17` justhodl-event-desk log: REPORT RequestId: 6941ff2e-903f-433c-beb0-620be9ff54aa	Duration: 552137.76 ms	Billed Duration: 552314 ms	Memory Size: 2048 MB	Max Memory Used: 346 MB	Init Duration: 175.36 ms	
XRAY TraceId: 1-6b2392e3-2a4a32a659ea06304f13d2cd	SegmentId: ac745c121350e684	Sampled: true
- `07:54:17` ✅ justhodl-event-desk wrote data/event-desk.json
## stat-arb

- `07:54:17` reading: 3 setups (|z| 2 or more on a cointegrated spread) and 4 on watch among 991 spreads. S&P 500 against its equal-weight twin: z -2.04 (not cointegrated). Since 1996, 24526 of 84954 two-sigma signals reverted to half a sigma (29%).
- `07:54:17` counts {'setup': 3, 'watch': 4, 'in range': 43, 'not cointegrated': 941, 'no fit': 0} kinds {'index': 1, 'pair': 726, 'fund': 132, 'basket': 132} universe {'sectors': 11, 'symbols': 145, 'per_sector': 12} as_of 2026-12-16 notes []
- `07:54:17` record_all {"n": 84954, "reverted": 24526, "rate": 28.9, "avg_days": 26.2, "avg_pnl": 0.02, "first": "2004-07-15", "last": "2026-10-14"}
- `07:54:17` index row: {"a": "SPY", "b": "RSP", "z": -2.04, "half_life": 32.9, "adf_t": -2.01, "state": "not cointegrated", "since": "2003-05-01", "sessions": 5946, "record": {"n": 97, "reverted": 32, "rate": 33.0, "avg_days": 22.3, "avg_pnl": -0.02, "first": "2004-07-15", "last": "2026-10-07"}}
- `07:54:17` board index SPY~RSP z -2.04 hl 32.9 adf -2.01 not cointegrated rate 33.0
- `07:54:17` board basket JPM~basket:Financial Services z -2.55 hl 9.9 adf -3.67 setup rate 38.7
- `07:54:17` board pair CSCO~AMD z 2.12 hl 16.1 adf -3.43 setup rate 28.8
- `07:54:17` board fund TKO~XLC z 3.34 hl 14.0 adf -3.62 setup rate 36.0
- `07:54:17` board pair GEV~PWR z -1.51 hl 17.2 adf -3.48 watch rate 100.0
- `07:54:17` board pair KMI~SLB z 1.65 hl 14.9 adf -3.44 watch rate 29.1
- `07:54:17` board pair KMI~OXY z 1.62 hl 13.8 adf -3.46 watch rate 22.2
- `07:54:17` board pair KMI~FANG z 1.73 hl 11.2 adf -3.78 watch rate 25.0
- `07:54:17` years 31 first {'year': '1996', 'signals': 1596, 'reverted': 421, 'stopped': 811, 'timed_out': 364, 'rate': 26.4, 'avg_pnl': -0.52, 'avg_days': 26.3, 'signals_yoy_pct': 1.0, 'rate_yoy_pts': -3.7} last {'year': '2026', 'signals': 3219, 'reverted': 1047, 'stopped': 1613, 'timed_out': 559, 'rate': 32.5, 'avg_pnl': 0.69, 'avg_days': 25.9, 'signals_yoy_pct': 4.4, 'rate_yoy_pts': -2.1}
- `07:54:17` heat sectors 11, first Technology cells 12
- `07:54:17` ✅ stat-arb: 991 spreads, years from 1996
- `07:54:17` state {"engine": "justhodl-stat-arb", "version": "1.0.0", "updated": "2026-12-17T07:44:36+00:00", "prices": {"full": 145}, "elapsed_s": 45.6, "bytes": 295022, "details": 41}
## event desk

- `07:54:17` reading: 67 pending deals priced; median spread 0.63%, median implied odds 91.6% (estimate). Largest S&P 500 deal: MRK at -60.53% spread. S&P 500 additions 2021-2026: +2.1% against SPY in the week before the effective date, -1.8% in the 20 sessions after.
- `07:54:17` summary {"deals": 73, "priced": 67, "cash": 53, "stock": 17, "mixed": 3, "sp500": 9, "median_spread_pct": 0.63, "median_annualized_pct": 2.2, "median_odds_pct": 91.6, "not_read": 120, "index_candidates": 43, "spinoffs": 12, "pending_spinoffs": 16, "stakes_new": 73}
- `07:54:17` notes []
- `07:54:17` deal MRK* <- None () cash cash 53.0 ratio None px 134.27 acqpx None offer 53.0 spread -60.53 ann -100.0 odds None close 2026-01-09/estimate unaff 2025-11-24 100.4/estimate via SC TO-T/A 2026-05-05 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal NSC* <- None () cash cash 88.82 ratio None px 308.96 acqpx None offer 88.82 spread -71.25 ann -100.0 odds None close 2026-04-07/estimate unaff 2025-07-28 286.42/filing via DEFM14A 2025-10-01 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal D* <- NEE (NextEra Energy) stock cash None ratio 0.8138 px 63.38 acqpx 80.09 offer 65.1772 spread 2.84 ann 329.7 odds 74.5 close 2026-12-04/estimate unaff 2026-05-15 61.73/filing via DEFM14A 2026-07-28 flags []
- `07:54:17` deal BIIB* <- None () cash cash 4.0 ratio None px 298.86 acqpx None offer 4.0 spread -98.66 ann None odds None close 2026-05-05/estimate unaff 2026-03-26 191.06/estimate via SC TO-T/A 2026-05-14 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal CPRT* <- None () cash cash 10.5 ratio None px 32.84 acqpx None offer 10.5 spread -68.03 ann -100.0 odds None close 2026-10-15/estimate unaff 2026-08-18 31.51/estimate via SC TO-T/A 2026-10-16 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal GSAT* <- AMZN (AMAZON COM INC) cash cash 1000.0 ratio None px 86.73 acqpx 250.29 offer 1000.0 spread 1053.0 ann 953.4 odds 1.4 close 2027-12-31/expected to be completed? A: Amazon and Globalstar currently expect the mergers to be completed in 2027, subject to the satisfaction or waiver o unaff 2026-04-13 72.89/filing via DEFM14C 2026-08-18 flags ['wide spread: the market doubts the deal']
- `07:54:17` deal RXO* <- CHRW (C.H. Robinson) election cash 17.25 ratio 0.0856 px 28.98 acqpx 138.22 offer 29.0816 spread 0.35 ann 0.7 odds 98.7 close 2027-06-30/expected to close in the first half of 2027, subject to receipt of the required RXO stockholders and regulatory approvals and the satisfa unaff 2026-10-02 23.38/filing via DEFM14A 2026-12-10 flags []
- `07:54:17` deal SYNA* <- ON (ON SEMICONDUCTOR CORP) cash cash 123.0 ratio None px 117 acqpx 64.65 offer 123.0 spread 5.13 ann 107.5 odds None close 2027-01-11/estimate unaff 2026-06-04 141.09/estimate via DEFM14A 2026-10-19 flags ['offer close to the unaffected price: odds not read']
- `07:54:17` deal UNF* <- CTAS (Cintas) cash and stock cash 155.0 ratio 0.772 px 186.97 acqpx 217.59 offer 322.9795 spread 72.74 ann 239260423932170.2 odds 0.0 close 2026-09-27/estimate unaff 2026-03-10 257.91/filing via DEFM14A 2026-05-11 flags ['below the downside estimate', 'wide spread: the market doubts the deal']
- `07:54:17` deal SNY <- None () cash cash 15.5 ratio None px 51.84 acqpx None offer 15.5 spread -70.1 ann -100.0 odds None close 2026-02-02/estimate unaff 2025-12-05 49.53/estimate via SC TO-T/A 2026-02-10 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal GSK <- None () cash cash 124.0 ratio None px 47.81 acqpx None offer 124.0 spread 159.36 ann 3.820163474673251e+23 odds 0.0 close 2026-02-24/estimate unaff 2026-01-14 50.79/estimate via SC TO-T/A 2026-07-15 flags ['below the downside estimate', 'wide spread: the market doubts the deal']
- `07:54:17` deal ARGX <- None () cash cash 77.0 ratio None px 1132.99 acqpx None offer 77.0 spread -93.2 ann None odds None close 2026-08-31/estimate unaff 2026-07-22 851.72/estimate via SC TO-T/A 2026-08-27 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal INSM <- None () cash cash 175.0 ratio None px 169.9 acqpx None offer 175.0 spread 3.0 ann 5.6 odds 83.7 close 2027-07-02/estimate unaff 2026-11-23 149.09/estimate via PREM14A 2026-12-14 flags []
- `07:54:17` deal PAG <- None () cash cash 212.0 ratio None px 212 acqpx None offer 212.0 spread 0.0 ann 0.0 odds 100.0 close 2027-06-12/estimate unaff 2026-11-12 213.25/estimate via SC 13E3 2026-11-24 flags []
- `07:54:17` deal CRBG <- None (New Equitable) stock cash None ratio 1.55516 px 30.8 acqpx None offer None spread None ann None odds None close 2026-10-12/estimate unaff 2026-03-10 24.62/estimate via DEFM14A 2026-06-23 flags ['acquirer price missing']
- `07:54:17` deal PEN <- None () cash cash 374.0 ratio None px 325.71 acqpx None offer 374.0 spread 14.83 ann 3575.7 odds 16.7 close 2026-12-31/expected to be completed in 2026 unaff 2026-01-14 313.43/filing via DEFM14A 2026-04-01 flags []
- `07:54:17` deal EQH <- None (New Equitable) stock cash None ratio 1.55516 px 47.42 acqpx None offer None spread None ann None odds None close 2026-10-12/estimate unaff 2026-03-11 38.24/estimate via DEFM14A 2026-06-23 flags ['acquirer price missing']
- `07:54:17` deal SLAB <- None () cash cash 231.0 ratio None px 225.51 acqpx None offer 231.0 spread 2.43 ann 250.5 odds 94.1 close 2026-08-23/estimate unaff 2026-02-03 136.62/estimate via DEFM14A 2026-03-27 flags []
- `07:54:17` deal ADT <- None () cash cash 10.0 ratio None px 9.94 acqpx None offer 10.0 spread 0.6 ann 1.3 odds 98.2 close 2027-06-08/estimate unaff 2026-10-28 7.41/filing via DEFM14A 2026-12-02 flags []
- `07:54:17` deal LNTH <- None () cash cash 102.5 ratio None px 102.21 acqpx None offer 102.5 spread 0.28 ann 1.2 odds 97.0 close 2027-03-14/estimate unaff 2026-07-31 99.64/filing via DEFM14A 2026-09-08 flags []
- `07:54:17` deal CZR <- None () cash cash 31.0 ratio None px 29.36 acqpx None offer 31.0 spread 5.59 ann 31.2 odds 55.5 close 2027-02-28/estimate unaff 2026-08-03 29.73/estimate via DEFM14A 2026-08-26 flags []
- `07:54:17` deal MKTX <- None () cash cash 167.0 ratio None px 166.93 acqpx None offer 167.0 spread 0.04 ann 0.2 odds 99.9 close 2027-03-23/estimate unaff 2026-07-29 125.73/filing via DEFM14A 2026-09-18 flags []
- `07:54:17` deal VRNS <- None () cash cash 49.75 ratio None px 49.71 acqpx None offer 49.75 spread 0.08 ann 0.2 odds 99.4 close 2027-05-25/estimate unaff 2026-10-15 47.34/estimate via DEFM14A 2026-11-16 flags []
- `07:54:17` deal BRZE <- None () cash cash 47.5 ratio None px 46.56 acqpx None offer 47.5 spread 2.02 ann 4.3 odds 95.4 close 2027-06-08/estimate unaff 2026-10-19 30.04/filing via DEFM14A 2026-11-30 flags []
- `07:54:17` deal IRDM <- RKLB (Rocket Lab USA, Inc.) cash cash 27.0 ratio None px 48.46 acqpx 53.79 offer 27.0 spread -44.28 ann -99.9 odds None close 2027-01-15/estimate unaff 2026-06-26 43.52/estimate via DEFM14A 2026-08-26 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal OPCH <- None () cash cash 32.05 ratio None px 31.45 acqpx None offer 32.05 spread 1.91 ann 4.7 odds 94.6 close 2027-05-16/estimate unaff 2026-10-05 23.37/filing via DEFM14A 2026-11-09 flags []
- `07:54:17` deal CCC <- None () cash cash 7.75 ratio None px 7.71 acqpx None offer 7.75 spread 0.52 ann 1.1 odds 95.2 close 2027-06-08/estimate unaff 2026-10-14 7.64/filing via DEFM14A 2026-11-30 flags []
- `07:54:17` deal OGN <- None () cash cash 14.0 ratio None px 13.94 acqpx None offer 14.0 spread 0.43 ann 25.1 odds 96.2 close 2026-12-18/estimate unaff 2026-05-14 13.36/estimate via DEFM14A 2026-06-17 flags []
- `07:54:17` deal CORZ <- CRWV (CoreWeave) stock cash None ratio 0.1235 px 10.71 acqpx 47.16 offer 5.8243 spread -45.62 ann -100.0 odds None close 2026-04-14/estimate unaff 2025-07-03 18.0/filing via DEFM14A 2025-09-26 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal SGRY <- None () cash cash 25.0 ratio None px 25.96 acqpx None offer 25.0 spread -3.7 ann -7.1 odds 100.0 close 2027-06-21/estimate unaff 2026-11-12 26.58/estimate via SC 13E3 2026-12-03 flags ['trading above terms: the market looks for a higher bid', 'price above the offer']
- `07:54:17` deal IHS <- None () cash cash 8.5 ratio None px 8.5 acqpx None offer 8.5 spread 0.0 ann 0.0 odds 100.0 close 2026-12-05/estimate unaff 2026-04-28 8.25/estimate via SC 13E3 2026-05-19 flags []
- `07:54:17` deal TWOD <- None () cash cash 10.8 ratio None px 25.41 acqpx None offer 10.8 spread -57.5 ann -100.0 odds None close 2026-07-05/estimate unaff 2025-12-02 25.28/estimate via DEFM14A 2026-04-20 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal BWIN <- None () cash cash 32.5 ratio None px 32.23 acqpx None offer 32.5 spread 0.84 ann 2.2 odds 95.1 close 2027-05-03/estimate unaff 2026-09-11 29.65/filing via DEFM14A 2026-11-16 flags []
- `07:54:17` deal PAYO <- None () cash cash 7.4 ratio None px 7.22 acqpx None offer 7.4 spread 2.49 ann 15.9 odds 70.3 close 2027-02-16/estimate unaff 2026-07-29 7.12/estimate via DEFM14A 2026-08-11 flags []
- `07:54:17` deal VECO <- ACLS (Axcelis) stock cash None ratio 0.3575 px 38.4 acqpx 101.22 offer 36.1861 spread -5.77 ann -78.7 odds 100.0 close 2026-12-31/expected to close in the second half of 2026 unaff 2025-09-30 30.43/filing via DEFM14A 2025-12-31 flags ['trading above terms: the market looks for a higher bid', 'price above the offer']
- `07:54:17` deal LCII <- PATK (Patrick) stock cash None ratio 1.244 px 94.29 acqpx 77.22 offer 96.0617 spread 1.88 ann 3.5 odds 11.5 close 2027-06-30/expected to close in the first half of 2027 unaff 2026-06-29 100.12/filing via DEFM14A 2026-10-19 flags []
- `07:54:17` deal AUPH <- None () cash cash 6.955 ratio None px 14.95 acqpx None offer 6.955 spread -53.48 ann -100.0 odds None close 2026-05-18/estimate unaff 2026-03-30 13.98/estimate via SC TO-T/A 2026-05-11 flags ['offer close to the unaffected price: odds not read', 'price above the offer']
- `07:54:17` deal GFR <- None () cash cash 11.0 ratio None px 7.5 acqpx None offer 11.0 spread 46.67 ann 120.3 odds 38.6 close 2027-06-12/estimate unaff 2026-11-06 5.6/estimate via SC 13E3 2026-11-24 flags ['wide spread: the market doubts the deal']
- `07:54:17` deal BHF <- None () cash cash 70.0 ratio None px 28 acqpx None offer 70.0 spread 150.0 ann 2370634016156.8 odds 0.0 close 2026-12-31/expected to close in 2026 unaff 2025-11-05 51.8/filing via DEFM14A 2026-01-07 flags ['below the downside estimate', 'wide spread: the market doubts the deal']
- `07:54:17` deal SAFT <- None () cash cash 105.0 ratio None px 103.99 acqpx None offer 105.0 spread 0.97 ann 3.8 odds 90.7 close 2027-03-22/estimate unaff 2026-08-31 103.74/estimate via DEFM14A 2026-09-14 flags []
- `07:54:17` not priced LLY ELI LILLY & Co ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced GILD GILEAD SCIENCES, INC. ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced MDT Medtronic Plc ['S-4'] terms not read from the filing yet
- `07:54:17` not priced LITE Lumentum Holdings Inc. ['S-4'] terms not read from the filing yet
- `07:54:17` not priced DVN DEVON ENERGY CORP/DE ['425', 'DEFM14A', 'S-4', 'S-4/A'] the filer is the buyer in this deal
- `07:54:17` not priced CCL Carnival Corp Ltd. ['425', 'DEFM14A', 'S-4', 'S-4/A'] terms not read from the filing yet
- `07:54:17` not priced VTRS Viatris Inc ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced PTC PTC INC. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced NVS NOVARTIS AG ['SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced SKYD Skydance Corp ['SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced GMAB GENMAB A/S ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced FWONA Liberty Media Corp ['425', 'DEFM14A'] terms not read from the filing yet
- `07:54:17` not priced BNTX BioNTech SE ['425', 'F-4/A', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced NBIX NEUROCRINE BIOSCIENCES INC ['SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced MOD Modine Manufacturing Company ['S-4'] terms not read from the filing yet
- `07:54:17` not priced WTRG Essential Utilities, Inc. ['425', 'DEFM14A'] the filer is the buyer in this deal
- `07:54:17` not priced CDE Coeur Mining, Inc. ['DEFM14A', 'PREM14A'] the filer is the buyer in this deal
- `07:54:17` not priced RRC Range Resources Corporation ['S-4'] terms not read from the filing yet
- `07:54:17` not priced AXTA Axalta Coating Systems Ltd. ['425', 'DEFM14A'] terms not read from the filing yet
- `07:54:17` not priced ELPC ENERGY CO OF PARANA ['SC 13E3/A'] terms not read from the filing yet
- `07:54:17` not priced DDS DILLARD'S, INC. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced AMRX Amneal Pharmaceuticals, Inc. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced VCTR Victory Capital Holdings, Inc. ['425', 'DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced SUPN Supernus Pharmaceuticals, Inc. ['S-4'] terms not read from the filing yet
- `07:54:17` not priced RIG Transocean Ltd. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced GPGI GPGI, Inc. ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced ARX Accelerant Holdings ['DEFM14A', 'PREM14A', 'SC 13E3', 'SC 13E3/A'] terms not read from the filing yet
- `07:54:17` not priced NATL NCR Atleos Corp ['425', 'DEFM14A'] the filer is the buyer in this deal
- `07:54:17` not priced FSK FS KKR Capital Corp ['SC 14D9', 'SC 14D9/A', 'SC TO-C', 'SC TO-T', 'SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced RNW ReNew Energy Global plc ['SC 13E3', 'SC 13E3/A'] terms not read from the filing yet
- `07:54:17` not priced NG NovaGold Corp ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced TRMK TRUSTMARK CORP ['425', 'DEFM14A'] terms not read from the filing yet
- `07:54:17` not priced DAN DANA Inc ['425', 'DEFM14A'] terms not read from the filing yet
- `07:54:17` not priced WAFD WAFD INC ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced MNKD MANNKIND CORP ['SC TO-T/A'] terms not read from the filing yet
- `07:54:17` not priced CRTO Criteo S.A. ['425', 'DEFM14A', 'S-4'] terms not read from the filing yet
- `07:54:17` not priced BKV BKV Corp ['DEFM14C', 'PREM14C'] terms not read from the filing yet
- `07:54:17` not priced SLN Silence Therapeutics plc ['DEFM14A', 'PREM14A'] terms not read from the filing yet
- `07:54:17` not priced TASK TaskUs, Inc. ['SC 13E3/A'] terms not read from the filing yet
- `07:54:17` not priced RGR STURM RUGER & CO INC ['SC 14D9', 'SC TO-C', 'SC TO-T', 'SC TO-T/A', 'SC14D9C'] terms not read from the filing yet
- `07:54:17` board {"tight_carry": ["YTRA", "SLAB", "SMTI", "OGN", "OPCH", "BRZE"], "doubted": ["UNF", "GSK", "BHF", "LE", "IMXI", "GPRO", "TTSH", "DXLG", "PSHG", "DRK", "SONM", "GSAT"], "above_terms": ["MRK", "NSC", "BIIB", "CPRT", "SNY", "ARGX", "IRDM", "CORZ", "SGRY", "TWOD", "VECO", "AUPH"]}
- `07:54:17` index candidates 43: [('SCCO', 113.49, True), ('BAM', 78.55, True), ('LNG', 62.11, True), ('HEI', 49.81, True), ('UI', 43.59, True), ('WCN', 42.58, True), ('AU', 37.91, True), ('MDLN', 36.17, True), ('ALAB', 32.82, True), ('SUNB', 31.4, True), ('RPRX', 29.71, True), ('ATI', 27.54, True)]
- `07:54:17` index years 31, effect years [('2015', 23, 1.54, 0.31), ('2016', 29, -0.4, -1.52), ('2017', 25, 0.01, 1.24), ('2018', 24, -0.6, -0.46), ('2019', 18, 0.4, 2.02), ('2020', 16, 2.49, 1.22), ('2021', 19, -0.09, -2.39), ('2022', 15, 1.35, 2.0), ('2023', 14, 3.57, -4.11), ('2024', 14, 0.96, -6.54), ('2025', 19, 4.34, -2.11), ('2026', 16, 2.58, 1.94)], coverage {'done': 275, 'missing': 25, 'pending': 448}, typical {'years': '2021-2026', 'n': 97, 'run_in_pct': 2.12, 'after_pct': -1.79}
- `07:54:17` recent changes [('2026-12-04', 'RKT', 'TECH'), ('2026-12-02', 'SN', 'AES'), ('2026-11-05', 'OKTA', 'KVUE'), ('2026-10-06', '', 'CTVA'), ('2026-10-06', 'TWLO', 'WBD'), ('2026-10-01', 'VYLR', ''), ('2026-09-21', 'BE', 'TAP'), ('2026-09-21', 'P', 'TTD'), ('2026-09-21', 'ILMN', 'BLDR'), ('2026-08-18', 'RDDT', 'AVB')]
- `07:54:17` years [('2019', 6485, 599, -16.3, 4.7, 31.22, 20), ('2020', 6228, 582, -4.0, 2.71, 18.34, 16), ('2021', 12915, 529, 107.4, -3.25, 28.73, 19), ('2022', 7241, 561, -43.9, -1.6, -18.18, 16), ('2023', 6875, 627, -5.1, 0.19, 26.18, 15), ('2024', 5056, 726, -26.5, 4.93, 24.88, 17), ('2025', 7173, 740, 41.9, 8.59, 17.72, 19), ('2026', 6840, 710, -4.6, 2.37, 2.88, 21)]
- `07:54:17` spinoffs fresh 6 seasoned 6 pending 16; stakes 73 sp500 stakes 2
- `07:54:17` ✅ event desk priced 67 deals
- `07:54:17` state {"engine": "justhodl-event-desk", "version": "1.0.0", "updated": "2026-12-17T07:44:36+00:00", "elapsed_s": 552.1, "bytes": 393300, "edgar_rows": 11792, "deal_companies": 185, "cache": 279, "notes": []}
