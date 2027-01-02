# ops 7223 - the fails-to-deliver data the system keeps (read only)

**Status:** success  
**Duration:** 9.9s  
**Finished:** 2026-12-03T16:45:43+00:00  

## Data

| dates | latest | observations | read_seconds | records | shards |
|---|---|---|---|---|---|
| 125 | 2026-11-13 | 720793 | 3.8 | 18542 | 256 |

## Log
## A. engines and documents

- `16:45:35` justhodl-squeeze-fuel: deployed (code of 2026-09-25, 300 s, 1024 MB); 7 days: 5 runs, 0 failed
- `16:45:35` justhodl-equity-ftd: deployed (code of 2026-11-21, 600 s, 512 MB); 7 days: 2 runs, 0 failed
- `16:45:36` justhodl-squeeze-pretrigger: deployed (code of 2026-10-01, 540 s, 768 MB); 7 days: 7 runs, 0 failed
- `16:45:37` data/squeeze-fuel.json         written 2026-12-02T21:43:39, 6,465,281 B
- `16:45:37` data/equity-ftd.json           written 2026-11-30T15:11:09, 23,361 B
- `16:45:37` data/squeeze-pretrigger.json   written 2026-12-02T23:32:28, 6,875 B
## B. the summary document

- `16:45:37` scalars: {"archive_count": 12, "borrow_availability": null, "borrow_fee": null, "call": null, "calls_eligible": false, "contract": "sec-ftd-original-research.v1", "engine": "justhodl-squeeze-fuel", "execution_eligible": false, "fail_age_days": null, "forced_buy_in_probability": null, "forecast_qualified": false, "generated_at": "2026-12-02T21:41:05.913431+00:00", "ok": true, "scope": "SEC-published aggregate outstanding CNS equity fails by reported CUSIP and settlement date.", "score": null, "selection_cutoff": "2026-12-02", "settlement_date": "2026-11-13", "short_float_pct": null, "short_interest": null, "short_sale_origin": null, "signal": null, "sizing_eligible": false, "version": "2.0.0"}
- `16:45:37` dates: 125, "2026-05-15" .. "2026-11-13"; last five ["2026-11-06", "2026-11-09", "2026-11-10", "2026-11-12", "2026-11-13"]
- `16:45:37` point_fields: ['source_index', 'source_line', 'settlement_date', 'reported_symbol', 'reported_description', 'fail_balance_shares', 'reported_previous_day_price', 'previous_reported_date', 'previous_record_present', 'previous_fail_balance_shares', 'adjacent_balance_change_shares', 'adjacent_balance_change_pct', 'comparison_status']
- `16:45:37` methodology: {"adjacent_difference": "difference between balances on adjacent dates reported across the selected archives, only with both records and unchanged reported labels; not a new-fail or settlement flow", "balance": "aggregate_net_outstanding_fail_balance_on_each_reported_settlement_date", "file_controls": "record count and sum of reported quantities verify archive integrity; the quantity checksum is not an economic aggregate", "identity": "literal reported CUSIP with every original symbol and description retained; no verified security-master or FINRA join", "missing_row": "not reported; SEC omits zero balances, but eligibility and security continuity are unknown, so no zero is imputed", "percent_difference": "(current - previous) / previous * 100; null when previous is zero, missing, or the reported label changes; half-even to 12 decimals", "source_clock": "actual request and acquisition tim
- `16:45:37` decision: {"abstain": true, "eligible_votes": 0, "reason": "Outstanding settlement balances do not establish short-sale origin, forced buying, a directional forecast or a position size.", "verb": "WAIT"}
- `16:45:37` replay: {"manifest_key": "data/sec-ftd-research/runs/776d377061e3f03d4ed15bb04f85d22025e88ed40a741998ef16cc863eb83c90.json", "output_sha256": "efb0b105c41caee49d9dfdaf020dc10a9e2b5c5193c60eb0057c87d382e65382"}
- `16:45:37` sources: 12 archives: 202605b, 202606a, 202606b, 202607a, 202607b, 202608a, 202608b, 202609a, 202609b, 202610a, 202610b, 202611a
- `16:45:37` issues: 18542; fields ['cusip', 'latest_settlement_present', 'observation_count', 'record_id', 'reported_labels']; with a fail on the latest date: 7583
- `16:45:37` symbols: 18512; one entry: {"record_ids": ["ef22b57195ebeeece29a2bfd2b8797ed86a4aeb053c0ab654be2e470572dc0fe"], "symbol": "KLPPY"}
- `16:45:37` symbols reported under more than one security record: 518
- `16:45:37` record_shards: 256; total 172,488,492 B; one entry {"bytes": 760409, "key": "data/sec-ftd-research/records/723e2602c2a775bc640cbe97f3726f8a0daf3984b8a7a779a4e63256d4a0b3b3.json", "sha256": "723e2602c2a775bc640cbe97f3726f8a0daf3984b8a7a779a4e63256d4a0b
## C. one record file

- `16:45:38` shard 00: 760,409 B; type dict; top-level ['contract', 'records']
- `16:45:38` records: object of 82; key 0000e76b322a...; value fields ['balances_summed_across_dates', 'call', 'calls_eligible', 'dates', 'execution_eligible', 'forecast_qualified', 'identity_basis', 'latest_settlement_present', 'missing_records_imputed_zero', 'missing_reported_dates', 'observations', 'reported_cusip', 'reported_labels', 'score', 'security_identity_continuity_verified', 'signal', 'sizing_eligible']
- `16:45:38`     balances_summed_across_dates false
- `16:45:38`     call                   null
- `16:45:38`     calls_eligible         false
- `16:45:38`     dates                  ["2026-05-15", "2026-05-18", "2026-05-19", "2026-05-20", "2026-05-21", "2026-05-22", "2026-05-26", "2026-05-27", "2026-05-28", "2026-05-29", "2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05", "2026-06-08", "2026-06-09", "2026-06-10", "2026-06-11", "2026-06-12", "2026-06-15", "2026-06-16", "2026-06-17", "2026-0
- `16:45:38`     execution_eligible     false
- `16:45:38`     forecast_qualified     false
- `16:45:38`     identity_basis         "literal_reported_cusip_not_a_verified_security_master"
- `16:45:38`     latest_settlement_present false
- `16:45:38`     missing_records_imputed_zero false
- `16:45:38`     missing_reported_dates ["2026-05-21", "2026-05-22", "2026-05-26", "2026-05-27", "2026-05-28", "2026-05-29", "2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05", "2026-06-08", "2026-06-09", "2026-06-10", "2026-06-11", "2026-06-12", "2026-06-15", "2026-06-16", "2026-06-17", "2026-06-18", "2026-06-22", "2026-06-23", "2026-06-24", "2026-0
- `16:45:38`     observations           [[0, 5161, "2026-05-15", "LUCN", "LUCENT, INC COMMON STOCK", "24", "8.69", null, false, null, null, null, "no_preceding_date_in_selected_archives"], [0, 11392, "2026-05-18", "LUCN", "LUCENT, INC COMMON STOCK", "24", "8.69", "2026-05-15", true, "24", "0", "0.000000000000", "adjacent_reported_balances_only"], [0, 17609, "2026-05-1
- `16:45:38`     reported_cusip         "887801108"
- `16:45:38`     reported_labels        [{"description": "LUCENT, INC COMMON STOCK", "symbol": "LUCN"}]
- `16:45:38`     score                  null
- `16:45:38`     security_identity_continuity_verified false
- `16:45:38`     signal                 null
- `16:45:38`     sizing_eligible        false
## D. a whole read, as a desk engine would do it

- `16:45:42` 256 files read in 3.8 s (16 at a time): 18,542 records, 720,793 dated observations; a point is a list: [0, 5161, "2026-05-15", "LUCN", "LUCENT, INC COMMON STOCK", "24", "8.69", null, false, null, null, null, "no_preceding_date_in_selected_archives"]; other record fields ['balances_summed_across_dates', 'call', 'calls_eligible', 'dates', 'execution_eligible', 'forecast_qualified', 'identity_basis', 'latest_settlement_present', 'missing_records_imputed_zero', 'missing_reported_dates', 'reported_cusip', 'reported_labels', 'score', 'security_identity_continuity_verified', 'signal', 'sizing_eligible']
- `16:45:42` settlement dates with observations: 125, 2026-05-15 .. 2026-11-13
- `16:45:42`     2026-11-03: 5,164 securities, 203,165,763 shares, $3,295.2M at the SEC's previous-day price (22 without a price)
- `16:45:42`     2026-11-04: 5,208 securities, 143,568,114 shares, $2,842.5M at the SEC's previous-day price (32 without a price)
- `16:45:42`     2026-11-05: 5,638 securities, 218,007,920 shares, $5,220.9M at the SEC's previous-day price (31 without a price)
- `16:45:42`     2026-11-06: 6,061 securities, 304,405,952 shares, $12,140.7M at the SEC's previous-day price (41 without a price)
- `16:45:42`     2026-11-09: 5,502 securities, 302,912,822 shares, $7,572.1M at the SEC's previous-day price (32 without a price)
- `16:45:42`     2026-11-10: 5,518 securities, 169,506,533 shares, $6,256.3M at the SEC's previous-day price (39 without a price)
- `16:45:42`     2026-11-12: 9,600 securities, 701,108,417 shares, $17,384.5M at the SEC's previous-day price (61 without a price)
- `16:45:42`     2026-11-13: 7,583 securities, 488,618,480 shares, $7,171.3M at the SEC's previous-day price (37 without a price)
- `16:45:43` largest fails on 2026-11-13 by dollar value: SOXL $537.8M (8,207,042 sh at 65.53); IDEQ $281.6M (8,414,050 sh at 33.47); FELC $238.8M (5,585,093 sh at 42.75); CRWV $181.5M (3,207,360 sh at 56.6); EMB $160.4M (1,755,859 sh at 91.34); HYG $149.3M (1,939,167 sh at 76.98); XTEN $146.9M (3,413,158 sh at 43.03); TQQQ $111.4M (1,860,538 sh at 59.88); EWT $109.5M (1,126,466 sh at 97.25); SOXX $95.1M (613,608 sh at 154.99); IBB $83.9M (392,976 sh at 213.43); IREN $80.5M (4,131,717 sh at 19.48)
- `16:45:43` longest unbroken standing on the list to 2026-11-13 (settlement days in a row): YMZBY 125 days (7 sh); UTDAY 125 days (1 sh); UCFI 125 days (34,360 sh); TXWHY 125 days (15 sh); TRUWY 125 days (3 sh); SKCBY 125 days (51 sh); SAXJY 125 days (367 sh); PJFV 125 days (1,048 sh); PBTHF 125 days (11,418 sh); OABI 125 days (385 sh); MDEVY 125 days (279 sh); LXXGQ 125 days (3,407 sh)
- `16:45:43` securities failing on the latest date: 7546; standing 13 or more settlement days in a row: 350
- `16:45:43` ✅ measured
