# ops 7214 - what each of the fabric's sources carries against what its adapter expects (read only)

**Status:** success  
**Duration:** 3.9s  
**Finished:** 2026-12-03T15:46:14+00:00  

## Data

| source_stats | sources | tickers |
|---|---|---|
| {"13f-flows": 0, "ai-rerating": 8, "compound-aggregator": 0, "congress-direct": 11, "insider-clusters": 0, "magic-formula": 0, "opportunities": 0, "short-interest": 0, "squeeze-fuel": 0, "trend-reversal": 255} | 8 | 269 |

## Log
## ai-rerating  <-  data/ai-rerating-radar.json

- `15:46:14` adapter looks for a collection named ['all_ranked', 'rows']; picked 'all_ranked' (received); rows 400; rows that became a stance 8
- `15:46:14` collections in the document: all_ranked (list 400), sources (list 17), summary (object 11), methodology (object 6), coverage (object 6)
- `15:46:14` document written 2026-12-03T14:37:23; generated_at 2026-12-03T14:37:22
- `15:46:14` fields of a row (in how many rows): accelerating 400, ai_deal 400, analyst_upgrading 400, bottleneck 400, cap_bucket 400, composite 400, contagion 400, discount_to_implied_pct 400, estimates_falling 400, estimates_rising 400, etf_sector 400, etf_sector_flow_z 400, ev_sales 400, ev_sales_implied 400, flow_signals 400, growth_basis 400, growth_pct 400, in_ai_cohort 400, industry 400, insider_buying 400, is_candidate 400, is_small_mid 400
- `15:46:14` rule field composite      present in 400 rows; numeric 400; min 8.0 / median 19.8 / max 64.3
- `15:46:14` rule: composite >= 55 -> 8 of 400 rows pass; rows with a usable ticker 400
## congress-direct/house  <-  data/congress-direct.json

- `15:46:14` adapter looks for a collection named (sub-object); picked 'filings' (received); rows 100; rows that became a stance 0
- `15:46:14` collections in the document: senate (object 6), house (object 3)
- `15:46:14` document written 2026-12-03T15:30:29; generated_at 2026-12-03T15:30:28
- `15:46:14` fields of a row (in how many rows): doc_id 100, filing_date 100, name 100, pdf 100, state_district 100
## congress-direct/senate  <-  data/congress-direct.json

- `15:46:14` adapter looks for a collection named (sub-object); picked 'transactions' (received); rows 80; rows that became a stance 16
- `15:46:14` collections in the document: senate (object 6), house (object 3)
- `15:46:14` document written 2026-12-03T15:30:29; generated_at 2026-12-03T15:30:28
- `15:46:14` fields of a row (in how many rows): amount 80, asset 80, filer 80, owner 80, ticker 80, tx_date 80, type 80
## insider-clusters  <-  data/insider-clusters.json

- `15:46:14` adapter looks for a collection named ['clusters', 'rows']; picked 'clusters' (received); rows 402; rows that became a stance 0
- `15:46:14` collections in the document: all_ticker_buys (list 647), clusters (list 402), hygiene (object 15), stats (object 13), book_as_of (object 7), thresholds (object 4), feed_basis (object 4), fundamentals_sources (object 1)
- `15:46:14` document written 2026-12-03T13:50:33; generated_at 2026-12-03T13:50:32
- `15:46:14` fields of a row (in how many rows): also_filed_as 402, avg_price 402, cik 402, company 402, first_buy 402, fundamentals 402, has_ceo 402, has_cfo 402, has_chairman 402, has_director 402, highest_role 402, insiders 402, last_buy 402, n_insiders 402, n_off_tape 402, n_transactions 402, rationale 402, score 402, signal_type 402, ticker 402, total_shares 402, total_value 402
- `15:46:14` rule field insiders       present in 402 rows; numeric 0; example [{'n_buys': 7, 'name': 'Foran Joseph Wm', 'role': 'Director, Chairman and CEO', 'role_tier': 100, 'total_shares': 19770, 'total_value': 987481.3}, {'n_buys': 1, 'name': 'Calvert Christopher P', 'role': 'EVP and CFO', 'role_tier': 90, 'total_shares': 2000, 'total_value': 105140.0}, {'n_buys': 1, 'name': 'Stetson Glenn W', 'role': 'EVP and COO', 'role_tier': 75, 'total_shares': 1000, 'total_value': 50800.0}, {'n_buys': 1, 'name': 'Colodney Benjamin T', 'role': 'SVP & Chief Accounting Officer', 'role_tier': 60, 'total_shares': 500, 'total_value': 25760.0}, {'n_buys': 1, 'name': 'Elsener William Thomas', 'role': 'EVP, Reservoir Engineering', 'role_tier': 55, 'total_shares': 900, 'total_value': 46332.0}, {'n_buys': 1, 'name': 'Ehrman Monika U', 'role': 'Director', 'role_tier': 40, 'total_shares': 339, 'total_value': 16983.9}, {'n_buys': 3, 'name': 'Appel Shelley F', 'role': 'Director', 'role_tier': 40, 'total_shares': 1350, 'total_value': 67521.25}, {'n_buys': 1, 'name': 'Harvey Paul W', 'role': 'Director', 'role_tier': 40, 'total_shares': 500, 'total_value': 26360.0}, {'n_buys': 1, 'name': 'Erman Bryan A', 'role': 'President', 'role_tier': 30, 'total_shares': 915, 'total_value': 46472.85}]
- `15:46:14` rule field n_insiders     present in 402 rows; numeric 402; min 1 / median 2.0 / max 9
- `15:46:14` rule field cluster_size   present in 0 rows
- `15:46:14` rule: integer count >= 2 -> 0 of 402 rows pass; rows with a usable ticker 402
## magic-formula  <-  data/magic-formula.json

- `15:46:14` adapter looks for a collection named ['rows', 'top', 'ranked', 'top_50', 'stocks']; picked None (collection_absent); rows 0; rows that became a stance 0
- `15:46:14` collections in the document: all_eligible (list 1102), top_30 (list 30), bottom_30 (list 30), sector_breakdown_top_30 (object 8), methodology (object 8), book_as_of (object 7), sources (list 6)
- `15:46:14` document written 2026-12-02T22:46:13; generated_at 2026-12-02T22:45:12
## opportunities  <-  data/opportunities.json

- `15:46:14` adapter looks for a collection named ['rows', 'opportunities', 'ranked', 'results']; picked None (collection_absent); rows 0; rows that became a stance 0
- `15:46:14` collections in the document: all (list 1240), industry_benchmarks (object 87), top_opportunities (list 30), capital_structure_context (object 20), accounting_context (object 20), avoid_list (list 12), sector_benchmarks (object 11), verdict_counts (object 6)
- `15:46:14` document written 2026-12-03T14:04:11; generated_at 2026-12-03T14:04:10
## squeeze-fuel  <-  data/squeeze-fuel.json

- `15:46:14` adapter looks for a collection named ['rows', 'scored', 'ranked', 'candidates']; picked 'rows' (received); rows 0; rows that became a stance 0
- `15:46:14` collections in the document: issues (list 18542), symbols (list 18512), record_shards (object 256), dates (list 125), point_fields (list 13), sources (list 12), counts (object 11), quality (object 8)
- `15:46:14` document written 2026-12-02T21:43:39; generated_at 2026-12-02T21:41:05
## trend-reversal  <-  data/trend-reversal.json

- `15:46:14` adapter looks for a collection named ['rows']; picked 'rows' (received); rows 651; rows that became a stance 255
- `15:46:14` collections in the document: rows (list 651), sectors (list 16), movers (list 10), dropped (list 4), breadth (object 4), stages (object 3), built (object 2)
- `15:46:14` document written 2026-12-02T20:53:05; generated_at 2026-12-02T20:53:03
- `15:46:14` fields of a row (in how many rows): as_of 651, asset_class 651, close 651, closes30 651, direction 651, families 651, ma 651, n_signals 651, prevailing_trend 651, px_vs_200dma_pct 651, reversal_score 651, sector 651, signals 651, spk 651, spk50 651, stage 651, ticker 651, weekly_confirm 651, score_delta 639
- `15:46:14` rule field reversal_score present in 651 rows; numeric 651; min 0.0 / median 10.8 / max 70.5
- `15:46:14` rule: score >= 15 and a TOP_FORMING / BOTTOM_FORMING direction -> 255 of 651 rows pass; rows with a usable ticker 646
- `15:46:14` ✅ measured
