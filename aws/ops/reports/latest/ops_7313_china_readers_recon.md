# ops 7313 - the readers of the China liquidity document, before the repair (read only), 2026-12-07 10:23 UTC

**Status:** success  
**Duration:** 3.1s  
**Finished:** 2026-12-07T10:23:29+00:00  

## Data

| failures | status |
|---|---|
| 0 | GREEN |

## Log
## 1. the bank's reading through the shared reader

- `10:23:27` ✅ china_money_read 1.0.0: ok True, month 2026-10, 2 months behind, stale False, checked 0 day(s) ago
- `10:23:27` headline: China, 2026-10: broad money +7.14% on the year, narrow money +4.37%, financing outstanding +7.2% (slowing), credit impulse -1.33 points.
- `10:23:27` money: {"m2": {"yoy_pct": 7.14, "yoy_pct_3m_ago": 7.75, "yoy_pct_12m_ago": 8.21, "level_trn": 359.06, "trend": "slowing"}, "m1": {"yoy_pct": 4.37, "yoy_pct_3m_ago": 3.97, "yoy_pct_12m_ago": 6.17, "level_trn": 116.9, "trend": "slowing"}, "m0": {"yoy_pct": 10.7, "yoy_pct_3m_ago": 11.56, "yoy_pct_12m_ago": 10.64, "level_trn": 15.0, "trend": "slowing"}}
- `10:23:27` M1 less M2 -2.76 pts; money growth now less a year ago: {"m1_pp": -1.8, "m2_pp": -1.07, "average_pp": -1.44, "is_credit_impulse": false}
- `10:23:27` financing: {"stock_trn": 469.16, "stock_yoy_pct": 7.2, "stock_yoy_pct_3m_ago": 7.4, "stock_yoy_pct_12m_ago": 8.5, "trend": "slowing", "flow_month_trn": 1.14, "flow_12m_trn": 33.31, "flow_12m_yoy_pct": -7.7, "flow_year_to_date_trn": 28.61, "flow_year_to_date_change_trn": -2.29, "government_bonds_share_of_12m_flow_pct": 40.2, "other_than_government_bonds_yoy_pct": 5.2}
- `10:23:27` credit impulse: {"pp": -1.33, "pp_3m_ago": -1.59, "pp_12m_ago": 0.54, "stock_growth_change_12m_pp": -1.3, "definition": "new financing over twelve months as a percent of the stock a year earlier, less the same a year before; no GDP figure is used"}
- `10:23:27` the block is 1597 bytes as an engine would carry it
## 2. the China liquidity document as it stands

- `10:23:27` written 2026-12-04 14:31 UTC, 4,022,368 bytes; version 2.0.0, contract china-liquidity-research.v1; regime WAIT, portfolio_action WAIT, calls_eligible False
- `10:23:27` top-level names: ["calls_eligible", "compiler_sha256", "contract", "credit_impulse", "currency", "dr_copper", "elapsed_s", "elapsed_status", "execution_eligible", "forecast_qualified", "fred_failed", "generated_at", "interbank_rate", "legacy_calculation", "measurement_review", "method", "money", "portfolio_action", "publication_context", "quality", "regime", "regime_read", "research_limits", "schema_version", "series_resolved", "series_resolved_basis", "sizing_eligible", "tsf", "version"]
- `10:23:27` money: {"m1_yoy_pct": null, "m2_yoy_pct": null, "m1_observation_date": null, "m2_observation_date": null, "status": "Separate M1 and M2 definitions; M3 is never substituted. Stale series are historical context only."}
- `10:23:27` credit_impulse: {"value_pp": null, "is_proxy": false, "signal": null, "measurement_status": "not_established"}
- `10:23:27` tsf names: ["annual_composition", "calls_eligible", "execution_eligible", "forecast_qualified", "monthly", "note", "pboc_cn", "pboc_monthly", "research_status", "sizing_eligible", "source_annual"]
- `10:23:27` tsf.pboc_cn: {"body_head": "2026年前三季度地区社会融资规模增量统计表var_speedMark=newDate();/*导航css*/body{margin:0;padding:0;}a{text-decoration:none;color:#333333;font-size:12px;}.header{width:950px;height:auto;clear:both;margin:0auto;font-size:1", "body_probe": "<!DOCTYPE html PUBLIC \"-//W3C//DTD XHTML 1.0 Transitional//EN\" \"http://www.w3.org/TR/xhtml1/DTD/xhtml1-transitional.dtd\"><html>\n <head>\n  <meta http-equiv=\"Content-Type\" content=\"text/html; charset=utf-8\" /><title>2026年前三季度地区社会融资规模增量统计表 </title>\r\n<meta  name=\"createDate\" content=\"2026-11-04 16:31:17\" />\r\n<meta name=renderer content=webkit>\r\n<lin
- `10:23:27` tsf.pboc_monthly: {"cache_n_reports": 1, "calls_eligible": false, "error": null, "execution_eligible": false, "forecast_qualified": false, "note": "PBoC EN monthly AFRE Flow report (units: 100 million yuan). EN publication lags the CN release; freshest-available honestly labeled.", "research_status": "retained_legacy_extraction_unqualified", "series": null, "sizing_eligible": false, "source": "http://www.pbc.gov.cn/en/3688247/3688978/3709140/index.html"}
- `10:23:27` interbank_rate: {"latest_pct": 1.51, "change_3m_pp": 0.0, "observation_date": "2026-09-01"}
- `10:23:27` currency: {"usd_cny": 6.6643, "cny_change_3m_pct": -0.8436244606457373, "observation_date": "2026-11-23"}
- `10:23:27` dr_copper: {"copper_yoy_pct": 35.08458150210303, "copper_gold_ratio": null, "observation_date": "2026-10-01"}
- `10:23:27` quality: {"current_series": 4, "publication_is_not_observation_freshness": true, "status": "partial_measurements", "total_declared_series": 11}
- `10:23:27` its older calculation (kept inside the document): regime NEUTRAL; money {"m1_yoy_pct": 1.5, "m2_yoy_pct": 8.21}; credit_impulse {"definition": "acceleration of money-supply YoY growth (pp change). A free proxy for the Total Social Financing credit impulse — moves with the same signal, leads ~6-12mo.", "is_proxy": true, "signal": "credit decelerating — forward headwind", "value_pp": -5.52}
- `10:23:27` review MANMM101CNM189S: status metadata_identity_mismatch, latest None, fresh None, usable False
- `10:23:27` review MYAGM2CNM189N: status metadata_identity_mismatch, latest None, fresh None, usable False
- `10:23:27` review IR3TIB01CNM156N: status measured, latest 2026-09-01, fresh within_age_policy, usable True
- `10:23:27` review DEXCHUS: status measured, latest 2026-11-23, fresh within_age_policy, usable True
- `10:23:27` review PCOPPUSDM: status measured, latest 2026-10-01, fresh within_age_policy, usable True
## 3. where global tide's search of that document lands

- `10:23:27` M2 growth -> legacy_calculation.money.m2_yoy_pct = 8.21
- `10:23:27` M1 growth -> legacy_calculation.money.m1_yoy_pct = 1.5
- `10:23:27` USDCNY -> currency.cny_change_3m_pct = -0.8436244606457373
- `10:23:27` injection score -> nothing
## 4. the readers' own China fields

- `10:23:27` global tide (written 12-06 11:30): china {"injection_score": null, "stance": null, "m2_yoy_pct": 8.21, "m1_yoy_pct": 1.5, "usdcny": -0.8436244606457373}; gli {"impulse_score": -32.0, "regime": "EBBING", "components": ["Fed 13w +12bn", "ECB -2", "BoJ -2"]}
- `10:23:27` boom stage (written 12-06 14:07, version 1.7.2): CN-broad {"stage": "NA", "why": "missing leg", "value": {"flow_trn_cny": null, "period": null, "src": "PBoC TSF flow (credit impulse)", "yoy_pct": null}, "volume": {"n_ports": 5, "src": "portwatch China gateway ports", "vs_baseline_pct": -13.5, "z": -0.56}}
- `10:23:28` cycle clock (written 12-04 23:31): []
- `10:23:28` risk gate (written 12-06 12:09): []
- `10:23:28` risk regime (written 12-06 22:08): []
- `10:23:28` allocator (written 12-06 18:06): 0 line(s) naming China liquidity []
- `10:23:28` liquidity inflection (written 12-06 12:10): [["china_engine", null]]
## 5. the China liquidity engine's last runs

- `10:23:29` 11-28 13:31 UTC: 56.1 s, memory 124 of 256 MB
- `10:23:29` its limit: 120 s, 256 MB
## 6. for information: the engine's older rule on the bank's figures (nothing is switched on)

- `10:23:29` money growth now less a year ago -1.44 pts -> +0; M2 growth 7.14% -> +0; interbank rate over 3 months 0.0 pts -> +0; copper on the year 35.08458150210303% -> +1
- `10:23:29` score +1 -> the older rule would say NEUTRAL (it says EASING at +2 or more, TIGHTENING at -2 or less). The document's regime stays WAIT.
- `10:23:29` risk gate's China input would read M1 growth 4.37% -> adjustment 0.0 (it adds 0.2 above 8%, takes 0.3 below 0%)
## Verdict

