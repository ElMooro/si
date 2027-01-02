# 7173 - what Massive still answers that the warehouse does not, 2026-12-02T17:56+00:00 (read-only)

**Status:** success  
**Duration:** 23.5s  
**Finished:** 2026-12-02T17:56:58+00:00  

## Data

| answered | asked | refused |
|---|---|---|
| 8 | 14 | 5 |

## Log
## 1. one small question per family

- `17:56:37`    news                       ANSWERS (HTTP 200, 1 row)   asked by: deal-scanner (one leg), financial-secretary, narrative-density-tracker, stock-analyzer
- `17:56:38`    news for one ticker        ANSWERS (HTTP 200, 1 row)   asked by: the same
- `17:56:40`    Benzinga earnings          HTTP 403 ERROR   asked by: benzinga-earnings, estimate-revisions, earnings-tracker (aws/shared/benzinga.py)
- `17:56:41`    Benzinga ratings           HTTP 403 ERROR   asked by: aws/shared/benzinga.py
- `17:56:43`    Benzinga guidance          HTTP 403 ERROR   asked by: aws/shared/benzinga.py
- `17:56:44`    financial statements       HTTP 404    asked by: financial-secretary
- `17:56:46`    IPO calendar               ANSWERS (HTTP 200, 1 row)   asked by: financial-secretary
- `17:56:47`    ETF Global constituents    ANSWERS (HTTP 200, 1 row)   asked by: the ETF lane
- `17:56:49`    ETF Global fund flows      ANSWERS (HTTP 200, 1 row)   asked by: the ETF lane
- `17:56:50`    quotes (bid and ask)       HTTP 403 NOT_AUTHORIZED   asked by: liquidity-profile
- `17:56:52`    the one-call snapshot      ANSWERS (HTTP 200, 1 row)   asked by: trade-ticket-monitor
- `17:56:53`    an index's bars            HTTP 403 NOT_AUTHORIZED   asked by: several
- `17:56:54`    option contracts           ANSWERS (HTTP 200, 1 row)   asked by: the options engines (set aside)
- `17:56:56`    an option chain            ANSWERS (HTTP 200, 1 row)   asked by: the options engines (set aside)
- `17:56:56` answered today: news, news for one ticker, IPO calendar, ETF Global constituents, ETF Global fund flows, the one-call snapshot, option contracts, an option chain
- `17:56:56` refused today (the plan does not carry it - the cancellation takes nothing away here): Benzinga earnings, Benzinga ratings, Benzinga guidance, quotes (bid and ask), an index's bars
## 2. the documents behind them

- `17:56:57`    data/benzinga-earnings.json                          written   6.6 h ago, 2299517 bytes  {"source": "benzinga/v1/earnings (Massive)", "status": "EXPIRED", "generated_at": "2026-12-02T11:20:42.490072+00:00"}
- `17:56:57`    data/benzinga-earnings-calendar.json                 written   6.6 h ago,  774227 bytes  {"status": "EXPIRED", "generated_at": "2026-12-02T11:20:42.490106+00:00"}
- `17:56:57`    data/estimate-revisions.json                         written 1277.9 h ago, 4668982 bytes  
- `17:56:57`    data/narrative-density.json                          written   6.9 h ago,   77795 bytes  {"generated_at": "2026-12-02T11:00:22+00:00"}
- `17:56:57`    data/earnings-tracker.json                           written   6.4 h ago,   38492 bytes  {"generated_at": "2026-12-02T11:31:44.411776+00:00"}
- `17:56:57`    data/tape-reader.json                                written  19.9 h ago,   21760 bytes  {}
- `17:56:58`    data/accumulation-radar.json                         written  20.1 h ago,  116311 bytes  {"generated_at": "2026-12-01T21:50:22.361492+00:00"}
- `17:56:58`    data/warm/us-equities-daily/latest-summary.json      written  20.4 h ago,     575 bytes  {}
- `17:56:58`    data/symbol-dictionary.json                          written  84.9 h ago, 1819151 bytes  {"generated_at": "2026-11-29T05:00:29.057384+00:00"}
- `17:56:58`    data/liquidity-inflection.json                       written   5.8 h ago, 2011261 bytes  {"generated_at": "2026-12-02T12:08:35.417833+00:00"}
- `17:56:58`    data/katlin.json                                     written  13.7 h ago, 1782114 bytes  {"degraded": ["crypto lane: 88/93 Polygon errors"], "generated_at": "2026-12-02T04:13:19Z"}
- `17:56:58` ✅ looked
