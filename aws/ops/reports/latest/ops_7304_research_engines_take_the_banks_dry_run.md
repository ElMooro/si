# ops 7304 - the banks in the four research engines, dry run from the checkout, 2026-12-07 08:55 UTC

**Status:** success  
**Duration:** 3.4s  
**Finished:** 2026-12-07T08:55:53+00:00  

## Log
## A - microcap float squeeze 1.2.0: the borrow step on the tickers it published last

- `08:55:50` the document it published last: version 1.1.0, generated 2026-12-06T22:01, 600 request records, 600 distinct tickers
- `08:55:50` ✅ status read (None): 600 tickers asked, 598 with a reading, 4 at 10% a year or more, 0 at 50% or more, 0 with few shares on offer
- `08:55:50` ✅ one read, through the reader, of the bank's newest table; nothing written (1 reads, 0 writes)
- `08:55:50` what the document will say of its source: day 2026-12-04, file time 2026-12-06 23:28:13, 19212 tickers in the bank, 598 shown; rule: One broker's indicative fee and shares on offer, read once a day from its public file; not a quote, and other lenders differ. Shown for the rows on these boards only.
- `08:55:50` ✅ every eligibility flag is False; no borrow rate is established; the table is not kept under the public sources
- `08:55:50` fee across the engine's own rows: lowest 0.25%, middle 0.34%, highest 33.74% a year; the market's middle is 1.22%
- `08:55:50` dearest twelve of its own rows: GRFS 33.74% (8,200,000 shares); VFS 29.94% (30,000 shares); MAAS 20.41% (750,000 shares); OUT 10.64% (1,100,000 shares); UGP 8.85% (4,600,000 shares); OTEX 6.26% (3,200,000 shares); ICL 6.22% (1,700,000 shares); PBLS 5.44% (40,000 shares); BEPC 5.36% (55,000 shares); ASR 4.56% (35,000 shares); ELPC 3.97% (400,000 shares); AVAL 3.18% (2,600,000 shares)
- `08:55:50` ✅ the context passes the engine's own strict reader; it adds 140,889 bytes to a document of 9,415,888 bytes
- `08:55:50` ✅ its rows are an excerpt (600 tickers; the reader refuses more than 800)
## B - squeeze pre-trigger 2.1.0: the borrow context from the published borrow page's document

- `08:55:50` ✅ the fourth declared input is the PUBLISHED document data/borrow-desk.json; the closed table is not named
- `08:55:50` ✅ status descriptive_excerpt: day 2026-12-04, 4 boards, columns ['ticker', 'class', 'fee', 'available', 'capped', 'fee_1d', 'fee_5d', 'days']; the input is 43,528 bytes and is kept whole beside each run
- `08:55:50`    board dearest                       300 rows in the source, 120 carried; first: ['CHSN', 'stock', 4438.4777]
- `08:55:50`    board rising                          0 rows in the source,   0 carried; first: None
- `08:55:50`    board falling                         0 rows in the source,   0 carried; first: None
- `08:55:50`    board scarce                        150 rows in the source, 120 carried; first: ['HWGV', 'fund', 113.9407]
- `08:55:50` ✅ no board carries more than 120 rows
- `08:55:50` ✅ its flags are False and it casts no vote
- `08:55:50` the market's counts as published: {"tickers": 19212, "with_fee": 19078, "fee_median": 1.22, "fee_p90": 17.8689, "fee_p99": 167.0754, "over_10": 3564, "over_50": 770, "over_100": 404, "capped": 769, "under_10k_shares": 3546}
- `08:55:50` the context is 11,774 bytes
## C - Asia leads 1.5.0: the Taiwan company-sales context

- `08:55:50` ✅ ok True (None): month 2026-10; Taiwan's hardware chain billed NT$4,420bn in 2026-10, +66.0% on the year (53 of 54 companies growing, growth quickening).
- `08:55:50` ✅ a description beside the export series: research status descriptive_company_filings_context, every flag False
- `08:55:50` fields: ['being_filed', 'calls_eligible', 'chain', 'execution_eligible', 'forecast_qualified', 'groups', 'headline', 'largest', 'month', 'note', 'ok', 'research_status', 'sizing_eligible', 'source', 'us_listed']; 6,874 bytes
- `08:55:50` ✅ without the reading it says so and goes on: the Taiwan reading was not there
## D - boom stage 1.8.0: the Taiwan chip companies' sales and the TW-semis pair

- `08:55:50` ✅ chip companies' sales on the year: 61.83% in 2026-10 (17 companies, NT$909.35 bn; the whole hardware chain 65.95%, quickening)
- `08:55:50` by group: [{"role": "Foundry", "companies": 4, "revenue_twd_bn": 624.83, "yoy": 57.46, "yoy_3m": 54.34, "quickening": 9.61, "growing_pct": 100.0, "trend": "quickening"}, {"role": "Chip design", "companies": 7, "revenue_twd_bn": 98.5, "yoy": 30.11, "yoy_3m": 34.04, "quickening": 17.49, "growing_pct": 100.0, "trend": "quickening"}, {"role": "Memory", "companies": 3, "revenue_twd_bn": 84.25, "yoy": 348.49, "yoy_3m": 367.83, "quickening": 6.5, "growing_pct": 100.0, "trend": "quickening"}, {"role": "Packaging and test", "companies": 3, "revenue_twd_bn": 101.77, "yoy": 44.11, "yoy_3m": 43.24, "quickening": 9.13, "growing_pct": 100.0, "trend": "quickening"}]
- `08:55:50` Asia leads today: orders on the year None / None, goods exports on the year 32.62989891824792 -> the pair will stand on the chip companies' filed sales (61.83%)
- `08:55:50` the pair as published last (version 1.7.2): TW-semis | value source: asia-leads TW goods exports yoy (orders series still building its 12m vintage) | on the year 32.62989891824792 | stage EARLY_PRICE_LED
## E - Taiwan export orders 1.1.0 in its dry mode, and the block APAC flows 1.2.1 will carry

- `08:55:53` ✅ the dry mode writes nothing (0 writes caught)
- `08:55:53` ✅ export orders: 2026-07, on the year 61.85% (three-month 56.16%), read EXPANDING — global tech demand firm; door: open-data platform copy; 5 months behind, stale True
- `08:55:53` ✅ electronic-components production: 2026-07, on the year 50.98% (three-month 43.99%); door: open-data platform copy; 5 months behind, stale True
- `08:55:53` the document: version 1.1.0, stale True, doors {"export_orders": "open-data platform copy", "semiconductor": "open-data platform copy", "order": ["ministry", "open-data platform copy"], "stale_after_months": 3}; headline: Taiwan export orders 56.16% YoY (3mma), semiconductor production 43.99% YoY — the global tech supply chain's forward pulse. STALE: the newest month is 5 months old (2026-07).
- `08:55:53` ✅ APAC flows 1.2.1 will carry its age beside the figures: {'as_of': '2026-07', 'months_behind': 5, 'stale': True, 'door': 'open-data platform copy'}
- `08:55:53` the canary grid leaves a reading older than 95 days out of its composite: this copy's month is 2026-07, so its two Taiwan canaries stay out until a fresher file answers
## Verdict

- `08:55:53` ✅ dry run clean: nothing written, no function run in AWS
