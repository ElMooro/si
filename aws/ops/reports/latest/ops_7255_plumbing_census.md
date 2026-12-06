# ops 7255 - what the system holds for plumbing stress (read only)

**Status:** success  
**Duration:** 134.0s  
**Finished:** 2026-12-06T17:54:36+00:00  

## Data

| engines | fred_late | fred_missing | fred_served | fresh | old |
|---|---|---|---|---|---|
| 85 | 16 | 2 | 86 | 72 | 13 |

## Log
## 1. each plumbing engine's documents

- `17:52:22` the freshness monitor's report names 1630 documents
- `17:52:26` written in the last three days (72): auction-crisis-detector 0.9d, auction-desk 1.9d, auction-grader 2.1d, auction-tail 2.1d, bank-stress 2.1d, bis-gleif 0.4d, bis-xru 0.8d, boe-full 0.6d, boj-detail 0.3d, boj-full 0.5d, canary-grid 0.1d, canary-macro 0.6d, canary-warroom 0.9d, cb-injection 0.2d, cef-discount 0.8d, china-liquidity 2.1d, ciss-ai 0.4d, ciss-stress 0.4d, coverage-gap-report 0.5d, credit-stress 1.9d, crisis-canaries 0.2d, crisis-composite 0.1d, crisis-plumbing 0.1d, crypto-liquidity 0.8d, crypto-stablecoin-peg 0.7d, ecb-deep 0.6d, ecb-derived 0.1d, ecb-detail 0.3d, ecb-history 2.5d, eurodollar-plumbing 0.2d, eurodollar-stress 0.8d, fails-to-deliver 0.0d, fed-collateral 0.2d, fiat-peg-monitor 0.4d, fiscaldata-full 0.6d, frbddp-full 0.6d, funding-plumbing 0.2d, gap-metrics 0.6d, global-liquidity 2.2d, global-stress 0.9d, hkma-monitor 0.4d, liquidity-agent 0.2d, liquidity-credit-engine 1.0d, liquidity-flow 0.0d, liquidity-inflection 0.2d, liquidity-pulse 0.1d, liquidity-reversal 0.6d, margin-lending 2.1d, move-index 0.2d, nyfed-full-history 0.5d, nyfed-markets-full 0.6d, nyfed-pd 1.8d, nyfed-repo-deep 0.5d, ofr-stfm 0.6d, plumbing-aggregator 0.1d, plumbing-composite 0.3d, plumbing-panel 0.4d, repo 0.5d, repo-lending 2.1d, repo-market 0.8d, repo-monitor 0.5d, settlement-fails 0.8d, snb-detail 0.3d, sovereign-stress 0.2d, stablecoin-flow 0.2d, stress-index 0.1d, systemic-stress 0.2d, term-premium 2.2d, treasury-fiscal-full 0.5d, treasury-noise 1.2d, treasury-rehypo 1.8d, usd-funding 1.8d
- `17:52:26` older or absent (13):
- `17:52:26`     nyfed-dealer-survey: newest 5 days old (data/dealer-survey.json, 776 bytes, monitor SOURCE_STALE)
- `17:52:26`     bis-crossborder: newest 6 days old (data/bis-crossborder.json, 2,822 bytes, monitor FRESH)
- `17:52:26`     ici-flows: newest 15 days old (data/ici-flows.json, 32,177 bytes, monitor SOURCE_STALE)
- `17:52:26`     ecb-auto-updater: no document found (1 named)
- `17:52:26`     enhanced-repo-agent: no document found (0 named)
- `17:52:26`     fdic-bankfind: no document found (0 named)
- `17:52:26`     fedliquidityapi: no document found (0 named)
- `17:52:26`     global-liquidity-agent-v2: no document found (0 named)
- `17:52:26`     nyfed-cmdi: no document found (0 named)
- `17:52:26`     nyfed-hhdc: no document found (0 named)
- `17:52:26`     ofrapi: no document found (1 named)
- `17:52:26`     treasury-api: no document found (1 named)
- `17:52:26`     treasury-auto-updater: no document found (0 named)
## 2. the provider banks

- `17:52:26` data/warm/nyfed-markets/ 1906 objects, newest 2026-12-06
- `17:52:26`     folders: guidesheets 6 (08-16); hist 10 (12-06); marketshare 3 (08-16); pd 1543 (08-16); pd-spliced 82 (08-16); rates 3 (12-06); soma-cusip 241 (08-16)
- `17:52:26`     files: ambs-history.json.gz 12-06 63,373; fxs-history.json.gz 12-06 25,893; hist-state.json 12-06 2,248; latest-summary.json 12-06 1,549; markets-api-spec.yml.gz 08-16 14,195; pd-latest-SBN2024.csv.gz 12-06 8,036; pd-latest-SBP2013.csv.gz 08-06 1,080; pd-latest.csv.gz 12-06 8,036; pd-splice-map.json 08-16 11,426; pd-state.json 12-06 61,387; repo-deep-summary.json 12-06 1,074; repo_ops_latest.json.gz 12-06 246; rp-repo-history.json.gz 12-06 45,061; rp-reverserepo-history.json.gz 12-06 153,797; seclending-history.json.gz 12-06 191,919; soma-summary-history.json.gz 12-06 42,076; soma_summary.json.gz 12-06 42,599; tsy-history.json.gz 12-06 44,235
- `17:52:26` data/warm/nyfed-research/ 517 objects, newest 2026-12-06
- `17:52:26`     folders: datahub 1 (12-06); dealer-fails 2 (12-04); dfa 51 (12-06); haircuts 2 (12-06); haircuts-series 82 (11-26); hhdc 371 (12-06); sce 4 (12-06)
- `17:52:26`     files: _last-check.json 12-06 321; _manifest.json 08-16 119,256; dealer-fails-history.json 12-04 73,231; gc-survey-rate.json 11-22 174,945
- `17:52:26` data/warm/ofr/ 446 objects, newest 2026-12-06
- `17:52:26`     folders: series 442 (12-05)
- `17:52:26`     files: dataset-mmf.json.gz 12-06 56,497; dataset-nypd.json.gz 12-06 468,044; dataset-repo.json.gz 12-06 2,250,015; state.json 12-06 59,716
- `17:52:27` data/warm/ofr-hfm/ 498 objects, newest 2026-12-06
- `17:52:27`     folders: series 497 (12-06)
- `17:52:27`     files: state.json 12-06 35,461
- `17:52:27` data/warm/frbddp-full/ 19 objects, newest 2026-12-06
- `17:52:27`     folders: _state 1 (12-06)
- `17:52:27`     files: CHGDEL.zip 12-02 282,290; CP.zip 12-05 6,304,749; E2.zip 11-22 884,034; FOR.zip 11-22 26,346; G17.zip 11-25 8,616,945; G19.zip 11-22 606,505; G20.zip 11-22 529,419; H10.zip 12-02 2,089,916; H15.zip 12-05 4,291,867; H3.zip 11-22 566,570; H41.zip 12-04 9,123,321; H6.zip 11-25 1,446,995; H8.zip 12-05 8,467,508; PRATES.zip 12-05 55,704; SCOOS.zip 11-22 299,267; SLOOS.zip 11-22 245,686; Z1.zip 11-22 37,646,659; manifest.json 12-06 405
- `17:52:27` data/warm/fiscaldata-full/ 35 objects, newest 2026-12-06
- `17:52:27`     folders: _state 1 (12-06); src 33 (12-05)
- `17:52:27`     files: manifest.json 12-06 432
- `17:52:27` data/warm/boe-full/ 48 objects, newest 2026-12-06
- `17:52:27`     folders: _state 1 (12-06); curves 11 (12-05); iadb 35 (12-06)
- `17:52:27`     files: manifest.json 12-06 384
- `17:52:27` data/warm/boj-full/ 6000 objects+, newest 2026-12-06
- `17:52:27`     folders: _state 23 (12-06); api 5977 (09-02)
- `17:52:27` data/warm/nyfed/ 6 objects, newest 2026-12-06
- `17:52:27`     files: bgcr.json.gz 12-06 3,286; effr.json.gz 12-06 2,634; latest-summary.json 12-06 719; obfr.json.gz 12-06 2,811; sofr.json.gz 12-06 3,545; tgcr.json.gz 12-06 3,315
- `17:52:27` data/warm/treasury/ 7 objects, newest 2026-12-06
- `17:52:27`     files: avg_interest_rates.json.gz 12-06 63,256; debt_outstanding.json.gz 12-06 12,062; debt_to_penny.json.gz 12-06 421,864; interest_expense.json.gz 12-06 125,824; latest-summary.json 12-06 169,373; rates_of_exchange.json.gz 12-06 157,250; tga_operating_cash.json.gz 12-06 173,804
- `17:52:27` data/warm/fdic/ 0 objects, newest -
- `17:52:27` data/warm/nyfed-cmdi/ 14 objects, newest 2026-12-06
- `17:52:27`     folders: series 11 (12-06); src 1 (12-06)
- `17:52:27`     files: _last-check.json 12-06 43; state.json 12-06 550
- `17:52:28` data/warm/finra-full/ 10 objects, newest 2026-12-06
- `17:52:28`     folders: _state 1 (12-06); src 8 (08-25)
- `17:52:28`     files: manifest.json 12-06 433
- `17:52:28` data/warm/ici/ 0 objects, newest -
- `17:52:28` data/warm/nyfed-markets/latest-summary.json: as_of=2026-12-06T02:29:39+00:00; bounded{4}:soma_summary{3}; repo_ops_latest{3}; seclending_latest{2}; ambs_latest{2}; pd{6}:catalog=1539; catalog_source=/pd/list/timeseries.json; pulled_this_run=0; done_total=1539; progress_pct=100.0; depth{6}; hist{11}:rates_sofr{3}; rates_bgcr{3}; rates_tgcr{3}; rates_effr{3}; rates_obfr{3}; repo_ops{3}; ambs_ops{3}; seclending_ops{2} ...+3
- `17:52:28` data/warm/nyfed-markets/repo-deep-summary.json: as_of=2026-12-06T05:22:43+00:00; rp_reverserepo{5}:ok=True; n_ops=3267; latest_date=2026-12-04; latest_accepted=504000000; row_keys[12]; rp_repo{5}:ok=True; n_ops=2359; latest_date=2026-12-04; latest_accepted=1000000; row_keys[12]; ofr_dataset{3}:ok=True; n_series=164; mb=9.6; fxs{4}:ok=True; n_rows=1626; added=0; latest=2026-12-02; ambs{4}:ok=True; n_rows=2882; added=0; latest=2026-12-02; tsy{4}:ok=True; n_rows=1914; added=0; latest=2026-12-03; seclending{4}:ok=True; n_rows=9430; added=0; latest=2026-12-04; soma_summary{4}:ok=True; n_rows=1222; added=0; latest=2026-12-02
- `17:52:28` data/warm/ofr-hfm/state.json: done[497]; catalog[497]; catalog_new_last_run[50]; as_of=2026-12-06T02:29:38+00:00; progress_pct=100.0; status=COMPLETE-maintaining; refresh_cursor=413; done_refresh=True; catalog_note=HTTPError: HTTP Error 504: G; series{2}:FICC-SPONSORED_REPO_VOL[3]; FICC-SPONSORED_REVREPO_VOL[3]; refresh{8}:at=2026-12-06T02:29:38+00:00; dry_run=False; datasets{1}; written=0; unchanged=2; newest{1}; shrank[0]; failed[0]
- `17:52:28`     mnemonic families: [('FPF', 329), ('TFF', 153), ('SCOOS', 13), ('FICC', 2)]
- `17:52:28` data/warm/ofr/state.json: done[442]; catalog[442]; catalog_source=https://data.financialresear; as_of=2026-12-06T02:29:38+00:00; progress_pct=100.0; status=COMPLETE-maintaining; catalog_checked_at=2026-12-06T02:29:38+00:00; series{442}:FNYR-BGCR-A[3]; FNYR-BGCR_1Pctl-A[3]; FNYR-BGCR_25Pctl-A[3]; FNYR-BGCR_75Pctl-A[3]; FNYR-BGCR_99Pctl-A[3]; FNYR-BGCR_UV-A[3]; FNYR-EFFR-A[3]; FNYR-EFFR_1Pctl-A[3] ...+434; refresh{8}:at=2026-12-06T02:29:38+00:00; dry_run=False; datasets{5}; written=0; unchanged=442; newest{6}; shrank[0]; failed[0]
- `17:52:28`     mnemonic families: [('REPO', 164), ('NYPD', 144), ('MMF', 37), ('FNYR', 10)]
- `17:52:28` data/warm/frbddp-full/manifest.json: as_of=2026-12-06T02:29:54+00:00; engine=justhodl-frbddp-full; version=1.0.0; packages=17; mb=81.5; failures=8; invalid_named[8]; note=complete Fed Data Download r
- `17:52:28` data/warm/fiscaldata-full/manifest.json: as_of=2026-12-06T02:29:19+00:00; engine=justhodl-fiscaldata-full; version=1.0.0; endpoints_valid=33; endpoints_banked=33; rows=1421769; bytes=46183791; invalid_named=8; queue_left=0; failures=0; phase=COMPLETE; note=complete FiscalData warehous
- `17:52:28`     'auctions' appears 1 times
- `17:52:28` data/warm/boe-full/manifest.json: as_of=2026-12-06T02:30:38+00:00; engine=justhodl-boe-full; version=1.0.0; curve_zips=11; curve_mb=132.1; iadb_codes_ok=35; iadb_rows=214526; failures=1; note=full BoE warehouse: yield-cu
- `17:52:28` data/warm/boj-full/manifest.json: as_of=2026-12-06T06:34:53+00:00; engine=justhodl-boj-full; version=1.1.1; zips=16; universe=16; mb=19.5; api_dbs=22; api_invalid=8; api_series=120394; api_series_done=120394; api_parts=16567; api_rows=537428; failures=22; note=BOJ full warehouse: portal f
- `17:52:28` data/warm/plumbing-panel-summary.json: as_of=2026-12-06T08:30:31+00:00; pd_one_call{7}:ok=True; break=SBN2024; rows=1539; fails_to_deliver_rows=12; fails_to_receive_rows=12; kb=56; raw_snapshot_key=*** ofr_mmf{3}:ok=True; n_series=42; mb=0.2; ofr_nypd{3}:ok=True; n_series=194; mb=3.7; nfci_xlsx{2}:data_unavailable=True; reason=ValueError: HTTPError: HTTP
## 3. Federal Reserve / FRED plumbing series the warehouse serves

- `17:54:36` served, newest within 45 days (86): SOFR 2018-04..2026-12-03 n=2165; SOFR1 2018-04..2026-12-03 n=2163; SOFR25 2018-04..2026-12-03 n=2163; SOFR75 2018-04..2026-12-03 n=2163; SOFR99 2018-04..2026-12-02 n=2162; SOFRVOL 2018-04..2026-12-03 n=2165; SOFR30DAYAVG 2018-05..2026-12-02 n=2143; SOFR90DAYAVG 2018-07..2026-12-02 n=2101; EFFR 2000-07..2026-12-03 n=6633; EFFR1 2016-03..2026-12-03 n=2703; EFFR25 2016-03..2026-12-03 n=2703; EFFR75 2016-03..2026-12-03 n=2703; EFFR99 2016-03..2026-12-03 n=2703; EFFRVOL 2016-03..2026-12-03 n=2703; OBFR 2016-03..2026-12-03 n=2703; OBFR1 2016-03..2026-12-03 n=2703; OBFR99 2016-03..2026-12-03 n=2703; OBFRVOL 2016-03..2026-12-03 n=2703; IORB 2021-07..2026-12-07 n=1958; RRPONTSYD 2003-02..2026-12-02 n=3379; RRPONTSYAWARD 2013-09..2026-12-02 n=3214; RPONTSYD 2000-01..2026-12-02 n=3350; RPONTTLD 2000-01..2026-12-03 n=3352; WLCFLPCL 2002-12..2026-12-02 n=1251; WLCFLSCL 2002-12..2026-12-02 n=1251; WLCFOCEL 2002-12..2026-12-02 n=1251; SWPT 2002-12..2026-12-02 n=1251; WLRRAFOIAL 2002-12..2026-12-02 n=1251; WLRRAL 2002-12..2026-12-02 n=1251; WSEFINTL1 2002-12..2026-12-02 n=1251; WFCDA 2002-12..2026-12-02 n=1251; WRESBAL 1984-01..2026-12-02 n=2240; WTREGEN 2002-12..2026-12-02 n=1251; WDTGAL 2002-12..2026-12-02 n=1251; WALCL 2002-12..2026-12-02 n=1251; WLODLL 2002-12..2026-12-02 n=1251; WDFOL 2002-12..2026-12-02 n=1251; DCPF3M 1997-01..2026-12-03 n=6775; DCPN3M 1997-01..2026-11-24 n=5312; DCPF1M 1997-01..2026-11-18 n=6076; DCPN30 1997-01..2026-12-03 n=7038; RIFSPPNA2P2D30NB 1997-01..2026-12-03 n=7459; RIFSPPNAAD30NB 1997-01..2026-12-03 n=7038; RIFSPPFAAD30NB 1997-01..2026-11-18 n=6076; COMPOUT 2001-01..2026-12-02 n=1353; FINCPN 2001-01..2026-12-02 n=1353; ABCOMP 2001-01..2026-12-02 n=1353; AMERIBOR 2026-07..2026-12-03 n=87; STLFSI4 1993-12..2026-11-27 n=1718; NFCI 1971-01..2026-11-27 n=2917; ANFCI 1971-01..2026-11-27 n=2917; NFCILEVERAGE 1971-01..2026-11-27 n=2917; NFCICREDIT 1971-01..2026-11-27 n=2917; NFCIRISK 1971-01..2026-11-27 n=2917; NFCINONFINLEVERAGE 1971-01..2026-11-27 n=2917; KCFSI 1990-02..2026-11-01 n=442; DTB4WK 2001-07..2026-12-03 n=6337; DTB3 1954-01..2026-12-03 n=18221; DGS1MO 2001-07..2026-12-03 n=6337; DGS3MO 1981-09..2026-12-03 n=11313; DPCREDIT 2003-01..2026-12-03 n=6236; H8B3094NCBA 1973-01..2026-11-25 n=2813; H8B3094NFRA 1973-01..2026-11-25 n=2813; CASACBW027SBOG 1973-01..2026-11-25 n=2813; CASSCBW027SBOG 1985-04..2026-11-25 n=2174; CASLCBW027SBOG 1985-04..2026-11-25 n=2174; CASFRIW027SBOG 1973-01..2026-11-25 n=2813; DPSACBW027SBOG 1973-01..2026-11-25 n=2813; DPSSCBW027SBOG 1973-01..2026-11-25 n=2813; DPSLCBW027SBOG 1985-04..2026-11-25 n=2174; LTDACBW027SBOG 1973-01..2026-11-25 n=2813; H8B3092NCBA 2010-01..2026-11-25 n=882; H8B3095NCBA 1973-01..2026-11-25 n=2813; WRMFNS 1980-02..2026-11-02 n=2440; THREEFYTP10 1990-01..2026-11-27 n=9212; MORTGAGE30US 1971-04..2026-12-03 n=2906; WSHOMCB 2002-12..2026-12-02 n=1251; SWP1690 2002-12..2026-12-02 n=1251; TREAST 2002-12..2026-12-02 n=1251; BAMLH0A0HYM2 1996-12..2026-12-03 n=7814; BAMLC0A0CM 1996-12..2026-12-03 n=7813; T10Y2Y 1976-06..2026-12-02 n=12622; DFF 1954-07..2026-12-03 n=26454; DFEDTARU 2008-12..2026-12-02 n=6561; DFEDTARL 2008-12..2026-12-02 n=6561; TB3MS 1934-01..2026-11-01 n=1115
- `17:54:36` served, newest older than 45 days (16): H41RESPPALDKNWW 2002-12..2026-05-06 n=1221; TOTRESNS 1959-01..2026-10-01 n=814; TEDRATE 1986-01..2022-01-21 n=8853; H8B3094NSMCA 1986-01..2025-01-01 n=40; H8B3094NLGCA 1986-01..2025-01-01 n=40; MMMFFAQ027S 1945-10..2026-04-01 n=305; WRMFSL 1980-02..2021-02-01 n=2140; RMFSL 1973-01..2026-10-01 n=646; BOGZ1FL664090005Q 1945-10..2026-04-01 n=305; BOGZ1FL663067003Q 1945-10..2026-04-01 n=305; BOGZ1FL403069330Q 1945-10..2026-04-01 n=305; DRTSCILM 1990-04..2026-10-01 n=147; SUBLPDCISTQNQ 1990-04..2026-10-01 n=147; WIMFSL 1980-02..2021-02-01 n=2140; QUSPAM770A 1947-10..2026-01-01 n=314; NCBCMDPMVCE 1945-10..2026-04-01 n=305
- `17:54:36` not served (2): NONFINCP WGMMNS
