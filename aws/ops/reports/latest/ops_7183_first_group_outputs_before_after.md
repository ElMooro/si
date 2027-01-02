# 7183 - the first group's documents before and after the switch (read-only), 2026-12-03T14:31+00:00

**Status:** success  
**Duration:** 3.3s  
**Finished:** 2026-12-03T14:31:36+00:00  

## Data

| changed | same | waiting |
|---|---|---|
| 0 | 9 | 12 |

## Log
- `14:31:33` the switch: massive=first for 20 engines, set 2026-12-03T01:37:29+00:00
- `14:31:33`    same shape     corporate-actions  data/corporate-actions-index.json: before 12-02 06:44 (1122027 bytes, 45052 values, 3760 empty) | after 12-03 06:44 (1122985 bytes, 45068 values, 3705 empty)
- `14:31:33`         its largest table tickers{} (5633 rows), first rows now: [["A", {"generated_at": "2026-11-13T06:30:33.977492+00:00", "n_events": 60, "n_splits": 1, "n_dividends": 59, "latest_event_date": "2026-10-06", "agreement_rate": 0.9836, "factor_gaps": true, "stale": false}], ["AA", {"generated_at": "2026-11-12T06:30:33.907708+00:00", "n_events": 51, "n_splits": 2, "n_dividends": 49, "latest_event_date": "2026-10-27", "agreement_rate": 0.018, "factor_gaps": true, "stale": false}]]
- `14:31:33`    same shape     etf-flows  data/etf-flows.json: before 12-02 11:35 (95482 bytes, 2624 values, 79 empty) | after 12-03 11:35 (90704 bytes, 2492 values, 75 empty)
- `14:31:33`         its largest table by_etf{} (69 rows), first rows now: [["MTUM", {"ticker": "MTUM", "price_volume_measurement": {"measurement_type": "price_volume_proxy", "source": "Polygon /v2/aggs daily bars", "as_of": "2026-12-02T21:00:00+00:00", "as_of_basis": "Provider daily-bar start timestamp; not acquisition or publication time", "close_times_volume_usd": 160411178.52165696, "unit": "USD (daily close times shares traded approximation), not net fund flow", "net_fund_flow_usd": nu
- `14:31:34`    same shape     upside-radar  data/upside-radar.json: before 12-02 13:35 (14090 bytes, 719 values, 2 empty) | after 12-03 13:35 (15026 bytes, 770 values, 4 empty)
- `14:31:34`         its largest table scans.rs_leaders (20 rows), first rows now: [{"t": "AGL", "c": 92.31, "hi": 129.84, "dist_hi_pct": -28.9, "range63_pct": 44.3, "ret63": 6.7, "ret252": 459.4, "ring_n": 256, "dv": 23092792.662466083, "suspect_split": false, "rs_pctile": 99.9}, {"t": "ATEX", "c": 111.04, "hi": 111.04, "dist_hi_pct": 0.0, "range63_pct": 39.3, "ret63": 27.5, "ret252": 453.3, "ring_n": 256, "dv": 26830729.167129733, "suspect_split": false, "rs_pctile": 99.9}]
- `14:31:34`    same shape     market-internals  data/market-internals.json: before 12-02 12:44 (1601426 bytes, 44699 values, 2021 empty) | after 12-03 12:44 (1566246 bytes, 44699 values, 2086 empty)
- `14:31:34`         its largest table current_constituents (6453 rows), first rows now: [{"above_200": true, "above_50": true, "change": "up", "closing_high": true, "closing_low": false, "previous_source_row_index": 5256, "prior_consecutive_sessions": 252, "source_row_index": 3833, "symbol": "A"}, {"above_200": false, "above_50": false, "change": "down", "closing_high": false, "closing_low": false, "previous_source_row_index": 4161, "prior_consecutive_sessions": 252, "source_row_index": 4249, "symbol": 
- `14:31:34`    same shape     risk-regime  data/risk-regime.json: before 12-02 22:08 (217388 bytes, 10912 values, 577 empty) | after 12-03 14:30 (217037 bytes, 10900 values, 589 empty)
- `14:31:34`         its largest table fx_measurement.history (56 rows), first rows now: [{"bar_timestamp_ms": 1790640000000.0, "date": "2026-09-29", "decimal": "109.85", "row_index": 0, "value": 109.85}, {"bar_timestamp_ms": 1790726400000.0, "date": "2026-09-30", "decimal": "109.277", "row_index": 1, "value": 109.277}]
- `14:31:35`    same shape     gap-metrics  data/gap-metrics.json: before 12-02 02:29 (6426 bytes, 166 values, 3 empty) | after 12-03 02:30 (6426 bytes, 166 values, 3 empty)
- `14:31:35`         its largest table modules{} (12 rows), first rows now: [["sloos", {"key": "data/sloos.json", "status": "OK", "gap_id": "M1", "headline": {"status": "OK", "direction": "NEUTRAL", "headline_pct_tightening": 1.7, "headline_pctile_history": 54.7, "read": "Net % of banks tightening C&I standards. Leads HY spreads and default rates by 2-3 quarters.", "gap_id": "M1", "source": "FRED SLOOS (quarterly)", "generated_at": "2026-12-03T02:29:37.094043+00:00", "engine": "justhodl-gap-
- `14:31:35`    same shape     price-redundancy  data/price-redundancy.json: before 12-02 13:00 (14077 bytes, 537 values, 9 empty) | after 12-03 13:00 (14086 bytes, 537 values, 9 empty)
- `14:31:35`         its largest table tickers{} (23 rows), first rows now: [["SPY", {"price": 738.86, "change_7d": 0.02794, "change_30d": -0.02231, "sources": ["stooq", "yahoo"], "yahoo_deviation": 0.0, "as_of": "2026-12-02T21:00:00+00:00", "observed_at": "2026-12-02T21:00:00+00:00", "received_at": "2026-12-03T13:00:39+00:00", "source": "stooq", "served_by": "stooq", "served_by_chain": [{"source": "stooq", "latency_ms": 1059.2, "ok": true, "as_of": "2026-12-02T21:00:00+00:00"}, {"source": "
- `14:31:35`    same shape     price-redundancy  data/quote-health.json: before 12-02 13:00 (3693 bytes, 288 values, 0 empty) | after 12-03 13:00 (3693 bytes, 288 values, 0 empty)
- `14:31:36`    same shape     financial-secretary  data/secretary-latest.json: before 12-02 12:45 (267301 bytes, 6918 values, 239 empty) | after 12-03 12:45 (283971 bytes, 7671 values, 237 empty)
- `14:31:36`         its largest table research_network.source_contexts{} (87 rows), first rows now: [["13f-positions", {"status": "context_only", "snapshot_key": "data/research-network/originals/5cb10d2fa674d12e5815010aaf70c55ac527ff84f49797c1bae0c445ab7b94f5.json.gz", "sha256": "5cb10d2fa674d12e5815010aaf70c55ac527ff84f49797c1bae0c445ab7b94f5", "summary": {"additional_independent_votes": 0, "call": null, "calls_eligible": false, "contract": "holdings-canonical.v1", "current_cohort_count": 15, "execution_eligible":
- `14:31:36` documents written since the switch: 9 (same shape 9, changed shape 0); engines that have not run since: ['crypto-ma200 (12-03 00:45)', 'supply-chain-graph (12-02 22:06)', 'supply-chain-graph (12-02 22:06)', 'deal-scanner (12-02 22:05)', 'ma200-reclaim (12-02 21:30)', 'spx-ma (12-02 21:56)', 'sector-tilt (12-02 18:06)', 'breadth-thrust (12-02 21:47)', 'asset-compass (12-02 22:51)', 'accumulation-radar (12-02 21:50)', 'tape-reader (12-02 22:00)', 'symbol-dictionary (11-29 05:02)']
- `14:31:36` ✅ no document changed shape
