# Grading loop: first clean scores

**Status:** success  
**Duration:** 0.0s  
**Finished:** 2026-12-11T03:30:32+00:00  

## Log
- `03:30:32` top-level keys: ['alpha', 'avg_graded_wilson_lb', 'data_quality_flags', 'deprecated_signals', 'elapsed_s', 'generated_at', 'integrity', 'interpretation', 'method', 'n_deprecated', 'n_insufficient', 'n_outcomes_legacy', 'n_outcomes_neutral', 'n_outcomes_quarantined', 'n_outcomes_scanned', 'n_outcomes_scored', 'n_outcomes_unresolved', 'n_promoted', 'n_signals_graded', 'n_signals_tracked', 'outcome_source', 'promoted_signals', 'schema_version', 'scorecard', 'ssm_ok', 'ssm_writes', 'thresholds']
- `03:30:32` generated_at=2026-12-11T03:28:29.992180+00:00 rows=462
- `03:30:32` row keys: ['alpha_descriptive_status', 'alpha_eligibility_reason', 'alpha_hit_rate', 'alpha_mean_excess_pct', 'alpha_n', 'alpha_p_value', 'alpha_status', 'alpha_t_stat', 'alpha_validation_scope', 'avg_return_pct', 'by_regime', 'by_window', 'descriptive_status', 'edge_vs_coinflip_pct', 'grade', 'hit_rate', 'hits', 'info_ratio', 'n_legacy', 'n_neutral', 'n_quarantined', 'n_scored', 'n_total', 'n_unresolved', 'net_alpha_mean_excess_pct', 'net_alpha_t_stat', 'net_info_ratio', 'performance_multiplier', 'promotion_eligible', 'quarantine_reasons', 'signal_type', 'sizing_eligible', 'status', 'stored_flag_agreement', 'validation_scope', 'wilson_lb', 'wilson_ub']
- `03:30:32` alpha verdicts: {'INSUFFICIENT': 462}
- `03:30:32` status counts: {'INSUFFICIENT': 61, 'ACTIVE': 401}
## ALPHA_PROVEN

## ALPHA_NEGATIVE

## Unresolved (zero move) by type

- `03:30:32` eng:finviz-signals unresolved=42 scored=2220
- `03:30:32` eng:ipo-pipeline unresolved=32 scored=1143
- `03:30:32` etf_rotation unresolved=26 scored=3434
- `03:30:32` correlation_break unresolved=19 scored=3817
- `03:30:32` eng:edgar-authority unresolved=16 scored=509
- `03:30:32` eng:liquidity-capacity unresolved=16 scored=1179
- `03:30:32` eng:insider-clusters unresolved=15 scored=792
- `03:30:32` eng:insider-radar unresolved=14 scored=1890
- `03:30:32` eng:tape-reader unresolved=13 scored=1532
- `03:30:32` eng:talent-migration unresolved=11 scored=1212
- `03:30:32` best-setup-stack unresolved=11 scored=6708
- `03:30:32` eng:index-recon unresolved=10 scored=1248
## Sample row

- `03:30:32` ```
{"signal_type": "attention_distribution", "n_total": 4200, "n_scored": 4195, "n_neutral": 0, "n_legacy": 0, "n_unresolved": 0, "n_quarantined": 5, "quarantine_reasons": {"ungraded_split_basis_ambiguous": 5}, "hits": 2800, "hit_rate": 0.667, "wilson_lb": 0.653, "wilson_ub": 0.682, "edge_vs_coinflip_pct": 15.3, "avg_return_pct": -5.06, "stored_flag_agreement": 1.0, "grade": "A", "status": "ACTIVE", "descriptive_status": "PROMOTED", "validation_scope": "DESCRIPTIVE_VERIFIED_MARKS", "alpha_validation_scope": "NOT_OUT_OF_SAMPLE", "sizing_eligible": false, "promotion_eligible": false, "performance_multiplier": 1.0, "alpha_status": "INSUFFICIENT", "alpha_n": 4195, "alpha_mean_excess_pct": 4.857, "alpha_t_stat": 24.3, "info_ratio": 0.375, "alpha_hit_rate": 0.667, "alpha_p_value": 0.0, "net_alpha_mean_excess_pct": 4.557, "net_alpha_t_stat": 22.8, "net_info_ratio": 0.352, "by_window": {"day_10": {"n": 1500, "hit_rate": 0.629, "wilson_lb": 0.605}, "day_20": {"n": 1399, "hit_rate": 0.688, "wilson_lb": 0.664}, "day_30": {"n": 1296, "hit_rate": 0.689, "wilson_lb": 0.663}}, "by_regime": {"NEUTRAL": {"n": 1980, "hit_rate": 0.614, "wilson_lb": 0.592, "avg_return_pct": -1.59, "alpha_mean_excess_pct": 2.46}, "UNKNOWN": {"n": 1615, "hit_rate": 0.746, "wilson_lb": 0.724, "avg_return_pct": -10.47, "alpha_mean_excess_pct": 8.82}, "BULL": {"n": 480, "hit_rate": 0.65, "wilson_lb": 0.606, "avg_return_pct": -2.72, "alpha_mean_excess_pct": 2.51}, "BEAR": {"n": 120, "hit_rate": 0.567, "wilson_lb": 0.477, "avg_return_pct": 1.26, "alpha_mean_excess_pct": 0.39}}, "alpha_descriptive_status": "ALPHA_PROVEN", "alpha_eligibility_reason": "Independent effective sample and prospective validation protocol not established"}
```
- `03:30:32` ✅ read only
