# ops 7547 - catch-up runs: funding desk feed and treasury stress

**Status:** success  
**Duration:** 102.8s  
**Finished:** 2026-12-12T03:55:17+00:00  

## Data

| finished |
|---|
| 2026-12-12T03:55:17.834512+00:00 |

## Log
## justhodl-ofr-stfm

- `03:53:36` waiting for the deploy
- `03:54:06` waiting for the deploy
- `03:55:04` invoked in 27 s, function error None: {"statusCode": 200, "body": "{\"ok\": true, \"catalog\": 442, \"catalog_source\": \"https://data.financialresearch.gov/v1/metadata/mnemonics\", \"refresh\": {\"written\": 0, \"unchanged\": 442, \"newest\": {\"2026-12-10\": 73, \"2026-12-09\": 36, \"2026-12-02\": 80, \"2026-11-27\": 1, \"2026-11-25\": 2, \"2026-11-11\": 2}}, \"refresh_problems\": {\"shrank\": 0, \"failed\": 0, \"datasets\": {}}, \"hf_refresh\": {\"written\": 0, \"unchanged\": 497, \"newest\": {\"2026-11-17\": 144, \"2026-11-16\": 2, \"2026-09-30\": 13, \"2026-06-30\": 327, \"2026-03-31\": 1, \"2025-12-31\": 1}}, \"pulled_this_run\": 0, \"failed\": 0, \"done_total\": 442, \"progress_pct\": 100.0, \"hf\": {\"catalog\": 497, \"pulled\": 10, \"failed\": 0, \"done_total\": 497, \"progress_pct\": 100.0, \"status\": \"COMPLETE-maintaining\"}, \"page\": {\"series\": 204, \"newest\": \"2026-12-10\", \"fsi_as_of\": \"2026-12-09\", 
- `03:55:04` ✅ justhodl-ofr-stfm ran
## justhodl-treasury-noise

- `03:55:16` invoked in 12 s, function error None: {"statusCode": 200, "body": "{\"ok\": true, \"treasury_stress\": 50.4, \"regime\": \"WATCH\", \"spreads\": {\"bill_sofr\": 10.0, \"sofr_effr\": 1.0, \"cp_bill\": 11.0}, \"ns_diagnostic_bps\": 8.778}"}
- `03:55:16` ✅ justhodl-treasury-noise ran
## what the funding desk reads now

- `03:55:17` data/ofr-stfm.json written 2026-12-12T03:55:05+00:00, version 2.0.0, generated 2026-12-12T03:54:38+00:00
- `03:55:17`   DVP {"rate_pct": 4.17, "rate_mnemonic": "REPO-DVP_AR_TOT-P", "rate_as_of": "2026-12-10", "vol_mn": 3264994229749.84, "vol_z_1y": 1.93, "vol_mnemonic": "REPO-DVP_TV_TOT-P", "vol_as_of": "2026-12-10"}
- `03:55:17`   TRI {"rate_pct": 3.95, "rate_mnemonic": "REPO-TRI_AR_TOT-P", "rate_as_of": "2026-12-09", "vol_mn": 2464968097584.91, "vol_z_1y": 2.33, "vol_mnemonic": "REPO-TRI_TV_TOT-P", "vol_as_of": "2026-12-09"}
- `03:55:17`   GCF {"rate_pct": 4.21, "rate_mnemonic": "REPO-GCF_AR_TOT-P", "rate_as_of": "2026-12-10", "vol_mn": 291808000000.0, "vol_z_1y": 2.67, "vol_mnemonic": "REPO-GCF_TV_TOT-P", "vol_as_of": "2026-12-10"}
- `03:55:17`   money funds total {"pick": "MMF-MMF_TOT-M", "n_members": 1, "members": ["MMF-MMF_TOT-M"], "latest": 8473378242355.38, "as_of": "2026-10-31", "d1": 76555955336.64, "d20": 1085158653960.08, "z_1y": 1.01}
- `03:55:17`   fails {"ftd_tot": {"mnemonic": "NYPD-PD_AFtD_TOT-A", "latest": 163651000000.0, "as_of": "2026-12-02", "d1": 12480000000.0, "d20": -12496000000.0, "z_1y": -0.2, "start": "2015-01-07"}, "ftr_tot": {"mnemonic": "NYPD-PD_AFtR_TOT-A", "latest": 191305000000.0, "as_of": "2026-12-02", "d1": 31304000000.0, "d20": -4857000000.0, "z_1y": 0.3, "start": "2015-01-07"}}
- `03:55:17`   stress index {"latest": -1.728, "as_of": "2026-12-09", "d1": -0.17, "start": "2000-01-03", "n_obs": 6820, "pctile_full": 42.7, "z_1y": 0.65, "components": {"credit": -0.777, "equity_valuation": -0.356, "funding": -0.238, "safe_assets": -0.306, "volatility": -0.052}, "read": "OFR composite of 33 stress variables since 2000; 0 = normal, positive = stressed."}
- `03:55:17`   observations {'series_read': 204, 'newest': '2026-12-10'}, health {'ok_blocks': 2, 'errors': {}}
- `03:55:17` ✅ the funding feed carries December observations (newest 2026-12-10)
- `03:55:17` ✅ the stress index block is present (as of 2026-12-09)
- `03:55:17` chart shard written 2026-12-12T03:55:05+00:00, 205 series
## what the treasury stress page reads now

- `03:55:17` written 2026-12-12T03:55:17+00:00: ok True, latest None, stress 50.4, regime WATCH, failed attempt null
- `03:55:17` ✅ treasury stress has a reading
## the stock order index (leaders 1.1.0)

- `03:55:17` written 2026-12-12T03:50:39+00:00, as of 2026-12-11, 685 leaders, 4991 market values, first ['AAPL', 'MSFT', 'GOOGL', 'GOOG', 'NVDA', 'AMZN', 'SPCX', 'META', 'TSM', 'AVGO']
- `03:55:17` benchmark {"ticker": "SPY", "name": "S&P 500", "px": 705.29, "as_of": "2026-12-11", "h": {"d": 0.25, "w": -3.13, "m": -7.18, "q": -7.31, "h": -4.92, "y": 2.58}}
- `03:55:17` ✅ the stock order index exists
