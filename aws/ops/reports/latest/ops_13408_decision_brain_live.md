## 1. site serves the page and the engine's document

**Status:** failure  
**Duration:** 44.8s  
**Finished:** 2026-12-21T19:24:07+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_13408_decision_brain_live.py", line 67, in <module>
    ctx = br.new_context(**kw)
          ^^^^^^^^^^^^^^
AttributeError: 'dict' object has no attribute 'new_context'

```

## Data

| desktop_errors |
|---|
| [] |

## Log
- `19:23:23` ✅ justhodl.ai serves decisions.html, jh-decision-desk.js, jh-tool-cats.js with t-decide and data/decision-desk.json
- `19:23:23` installing playwright
## desktop decisions.html

- `19:23:50` desktop page: {"ready": "1", "hist": "1", "stance": "DEFENSIVE", "why": "\u00a71.1DEFENSIVEHold less in stocks than usualUS stocks: Reduce B (odds the S&P 500 beats bills in 3 months: 46%) \u00b7 Market regime: Risk off B \u00b7 Backdrop: Disinflation with growth steadyFavor: Long bonds BReduce: Gold B Emerging B Nasdaq 100 D Copper B S&P 500 B World ex-US B Oil B Bitcoin BCalls you can lean on most (grade A or B): Risk on or off Risk off B \u00b7 Inflation Disinflation A \u00b7 US stocks (S&P 500) Reduce B \u00b7 Stocks outside the US (developed) Reduce B \u00b7 Emerging market stocks Reduce B \u00b7 Long Treasuries Favor B \u00b7 Gold Reduce B \u00b7 Crude oil Reduce B \u00b7 Copper and industrial metals Reduce B \u00b7 B", "reward_first": "S&P 500ReduceB+4.0%6.7%0.61", "reward": 9, "tiles": 17, "first_tile": "spy", "engines": 52, "grades": 59, "canvas": 1, "record": 17, "sectors": 11, "status": "Defensive: Hold less in stocks than usual. Favor Long bonds. Reduce Gold, Emerging, Nasdaq 100, Copper, S&P 500. Backdrop: Disinflation with growth steady. Read 2026-12-18: 17 topics, 361 engine readings graded (72 carry weight after testing; A 8, B 26, C 69, D 139, E 119, F 0). Weights set on 1996-2010, judged on 2011 onward.", "bad": false, "wide": false}
- `19:23:50` ✅ desktop: conclusion, reward table (S&P 500 first), 17 topics (S&P 500 first), graded engines, history, record and sectors drawn
- `19:23:51` desktop visuals: {"viz": "1", "viz2": "1", "meter": 16, "meter_first": "spy", "bars": 15, "ya": 15, "dots": 9, "ring": 5, "gbars": 17, "agree": 16, "stnow": "Defensive", "stcanvas": 1, "strec": 5, "pull": 8, "pull_t": "What pushes the S&P 500 decision: each weighted engine's pull (weight \u00d7 today's ", "emap": 30, "ecells": 122, "heat": 1, "heat_h": 298, "recviz": 9, "secviz": 11, "secs": "s-today,s-glance,s-overall,s-topics,s-engines,s-map,s-history,s-heat,s-record,s-sectors,s-method", "bad": false}
- `19:23:51` desktop brain: {'eng': True, 'map': False}
- `19:23:51` ✅ desktop: Brain notes graded under the S&P 500 decision
- `19:23:51` ✅ desktop: every new visual drawn (meter S&P 500 first, reward map 9 markets, grade ring, agreement, overall call since 1996 + record, pull, engine map, heat map, rule vs hold, sector bars), sections in order
- `19:23:58` ✅ desktop: overall call view yoy draws: yoy|1
- `19:23:59` ✅ desktop: overall call view breadth draws: breadth|1
- `19:24:00` ✅ desktop: heat map change on a year draws: Change on a year|1
- `19:24:01` ✅ desktop: Show all opens every engine in the map: 143 rows
- `19:24:02` ✅ desktop: a press on the Gold tile switches the engines and the history: {'eng': 'Gold', 'ht': 'Gold', 't': 'Gold'}
- `19:24:02` ✅ desktop: what pushes the decision follows the topic: What pushes the Gold decision: each weighted engine's pull (
- `19:24:04` ✅ desktop: a press on a meter row opens that topic's engines: Long Treasuries
## desktop icon under GO

- `19:24:06` ✅ desktop: the Final decisions icon sits under GO: ['t-buy', 'home', 't-risk', 't-timing', 't-picks', 't-score', 't-alloc', 't-turns', 't-earn', 't-regime', 't-decide']
- `19:24:06` ✅ desktop: a press opens its pages: {'title': 'Final decisions×', 'links': 14}
