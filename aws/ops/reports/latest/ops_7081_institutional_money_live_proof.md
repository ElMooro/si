# 7081 - Institutional money on the live site, in a real browser, 2026-11-30T05:31+00:00

**Status:** failure  
**Duration:** 390.9s  
**Finished:** 2026-11-30T05:38:30+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7081_institutional_money_live_proof.py", line 196, in main
    "\"Download as a file\" saved %s: %d rows under the page's headings, in the order shown (first %s)" % (dl.value.suggested_filename, len(lines) - 1, lines[1].split(",")[0]))
                                                                                                                                                        ~~~~~^^^
IndexError: list index out of range

```

## Log
- `05:32:01` in the bucket: institutions 2026-06-30 against 2026-03-31, generated 2026-11-30T04:22:55+00:00 (8857 managers); funds as of 2026-11-27, generated 2026-11-30T05:21:33+00:00 (7392 funds)
## 1. What the site serves

- `05:38:20` ✅ the page is served (after 375 s) and names its script at ['/jh-institutional-money.js?v=c4f0abe1']; chart.html carries the new cache tag
- `05:38:20` ✅ the script as served kept its data colours (61993 bytes): the site build did not recolour it
- `05:38:22` ✅ the site hands out the two engines' documents of 2026-11-30T04:22:55+00:00 and 2026-11-30T05:21:33+00:00
- `05:38:22` installing playwright
## 2. Institutions

- `05:38:28` script as loaded: ['https://justhodl.ai/jh-institutional-money.js?v=c4f0abe1']
- `05:38:28` as of: Q2 2026 (holdings as of Jun 30, 2026) against Q1 2026 · 8,857 managers filed, 8,455 in both quarters · SEC Form 13F
- `05:38:28` tiles: ['Managers / 8,857 / 8,455 filed in both quarters', 'They hold / $74.97T / stocks $65.11T, ETFs $9.66T', 'Bought / $5.97T / by managers in both quarters', 'Sold / $5.24T / by managers in both quarters', 'Net bought / +$729B / stocks +$522B, ETFs +$382B', 'New listings · gone / $865B · $133B / counted apart from buying and selling']
- `05:38:28` ✅ the totals on the page are the document's: 8,857 managers, $74.97T held, $5.97T bought, $5.24T sold, +$729B net
- `05:38:28` ✗ 24 cards, every list named (0 of 21); the sector picture draws 11 solid bars (bought) and 11 hatched (sold); nothing overflows; no page error []
- `05:38:29` ✅ "Bought most" showed 8 rows; a click on its title opened all 100; first GOOG +$36.5B (the document: GOOG +$36.5B)
- `05:38:29` ✅ a click on "Holders" sorts it largest first (MSFT: 6,205), a second click smallest first (EGO: 234)
- `05:38:30` ✅ typing "goog" in its search box leaves 2 row(s): 2 of 100 names
