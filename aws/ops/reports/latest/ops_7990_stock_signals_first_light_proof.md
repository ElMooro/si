# ops 7990 - stock signals first run and live chart proof

**Status:** failure  
**Duration:** 1235.6s  
**Finished:** 2026-12-15T17:44:38+00:00  

## Error

```
SystemExit: 1
```

## Data

| description | function_state | memory | not_counted | schedule | schedule_state | site_serves_new_files | stocks | timeout | upcoming | written |
|---|---|---|---|---|---|---|---|---|---|---|
|  | ('Active', 'Successful') |  |  |  |  |  |  |  |  |  |
| What every JustHodl engine says about one stock (valuation band, analysts, Congress, insiders, cheap vs peers, deep valu |  | 1024 |  |  |  |  |  | 300 |  |  |
|  |  |  |  | cron(10 15 * * ? *) | ENABLED |  |  |  |  |  |
|  |  |  | theme_cascade, polygon_options_flow, retail_sentiment, trade_tickets, executive_intel, capital_flow, backlog, finra_short |  |  |  | 2156 |  | 317 | {"cards": 2156, "cleared": 0} |
|  |  |  |  |  |  | False |  |  |  |  |

## Log
## 1. the engine

- `17:24:19` run 1: 16 s, error=None, {"ok": true, "stocks": 2156, "written": 2156, "cleared": 0, "index_bytes": 49321, "not_counted": ["theme_cascade", "polygon_options_flow", "retail_sentiment", "trade_tickets", "executive_intel", "capital_flow", "backlog", "finra_short"], "lists": {"best_setups": 50, "undervalued": 168, "expensive": 208, "analyst_upside": 187, "insider_clusters": 387, "congress_buys": 116, "cheap_vs_peers": 120, "deep_value": 61, "engine_alerts": 74, "many_agree": 58}}
## 2. what it wrote

- `17:24:19` list best_setups         50  first: NVDA, META, AVGO, MU, PLTR, BKNG, SNPS, NOC, DDOG, BIIB
- `17:24:19` list undervalued        168  first: GOOG, GOOGL, MSFT, NVDA, AMZN, META, AVGO, WMT, MU, JNJ
- `17:24:19` list expensive          208  first: TSLA, V, JPM, ABBV, CSCO, PLTR, PANW, ORCL, BAC, MS
- `17:24:19` list analyst_upside     187  first: GOOG, GOOGL, MSFT, NVDA, AMZN, META, AVGO, LLY, WMT, MU
- `17:24:19` list insider_clusters   387  first: PLTR, BX, ETN, WMB, HOOD, COHR, BG, TSM, YPF, MELI
- `17:24:19` list congress_buys      116  first: AAPL, GOOGL, AMZN, META, AVGO, WMT, JPM, AMD, ORCL, IBM
- `17:24:19` list cheap_vs_peers     120  first: MU, DHR, PGR, BKNG, REGN, SNDK, FDX, BSX, ALL, CTSH
- `17:24:19` list deep_value          61  first: MU, LMT, ACN, BA, WMB, HOOD, NKE, COHR, PAYX, CCL
- `17:24:19` list engine_alerts       74  first: AAPL, GOOGL, MSFT, NVDA, AMZN, META, AVGO, TSLA, LLY, WMT
- `17:24:19` list many_agree          58  first: GOOGL, MSFT, NVDA, AMZN, META, AVGO, WMT, MU, JPM, AMD
- `17:24:19` source opportunities         ok      n=1215   as_of 2026-12-15T14:04:23.310023+00:00
- `17:24:19` source analyst_consensus     ok      n=281    as_of 2026-12-15T11:45:34.844358+00:00
- `17:24:19` source political_intel       ok      n=199    as_of 2026-12-15T11:02:03+00:00
- `17:24:19` source insider_clusters      ok      n=629    as_of 2026-12-15T13:50:32.312279+00:00
- `17:24:19` source dislocations          ok      n=120    as_of 2026-12-15T14:30:39.270882+00:00
- `17:24:19` source deep_value_overlap    ok      n=61     as_of 2026-12-15T17:00:44.886456+00:00
- `17:24:19` source best_setups           ok      n=50     as_of 2026-12-14T23:42:49+00:00
- `17:24:19` source predictions           ok      n=74     as_of 2026-12-14T21:00:25.559391+00:00
- `17:24:19` source catalyst_calendar     ok      n=168    as_of 2026-12-15T12:00:22+00:00
- `17:24:19` source earnings              ok      n=303    as_of 2026-12-15T12:30:36.338719+00:00
- `17:24:19` source theme_cascade         empty   n=0      as_of 2026-12-14T18:35:10.846748+00:00 (research_only)
- `17:24:19` source polygon_options_flow  empty   n=0      as_of 2026-12-10T19:15:07.432493+00:00 (superseded_by_original_research)
- `17:24:19` source retail_sentiment      empty   n=0      as_of 2026-12-14T19:10:53.722039+00:00
- `17:24:19` source trade_tickets         empty   n=0      as_of 2026-12-14T19:25:08.819863+00:00
- `17:24:19` source executive_intel       empty   n=0      as_of 2026-12-15T11:18:02+00:00
- `17:24:19` source capital_flow          empty   n=0      as_of 2026-12-15T16:30:50.869874+00:00
- `17:24:19` source backlog               empty   n=0      as_of 2026-12-15T11:31:17.776102+00:00
- `17:24:19` source finra_short           empty   n=0      as_of 2026-12-15T01:00:52.732826+00:00
- `17:24:19` MU: {"bull": 6, "bear": 0, "info": 1} | lines 4 marks 2 upcoming 1 | Best setups #1 · Triple Threat · conviction 90.0 / Opportunity · fair value $1427.30 (+50% vs $739.65 then) / Analysts' median target $965.00 (+30% then) · Buy, 70 analysts / Congress: 2 buys, 2 sells by 2 members / Cheap vs peers: score 80.5 in Semiconductors · laggard of a strong gro / Deep value: 5 value lenses + earnings soon / Engine alerts: several engines agree (medium), Congress buy
- `17:24:19` NVDA: {"bull": 4, "bear": 0, "info": 1} | lines 4 marks 5 upcoming 0 | Best setups #14 · Watch · conviction 27.8 / Opportunity · fair value $246.18 (+50% vs $123.62 then) / Analysts' median target $222.00 (+80% then) · Buy, 82 analysts / Congress: 6 buys, 6 sells by 2 members / Engine alerts: several engines agree (medium), Congress buy
- `17:24:19` AAPL: {"bull": 2, "bear": 0, "info": 2} | lines 4 marks 3 upcoming 0 | Fair Value · fair value $307.32 (-8% vs $332.67 then) / Analysts' median target $354.29 (+6% then) · Buy, 112 analysts / Congress: 4 buys, 2 sells by 3 members / Engine alerts: several engines agree (low), Congress buy
## 3. live site

- `17:44:38` ✗ justhodl.ai does not serve the new chart files yet
