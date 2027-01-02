# 8019 - leverage pulse: one catch-up run after the bar-lookup throttling

**Status:** success  
**Duration:** 46.7s  
**Finished:** 2026-12-16T00:21:35+00:00  

## Log
- `00:20:49` before: 2026-12-15T23:20:42+00:00 generated 2026-12-15T23:20:40+00:00 perf {'bull': 1, 'bear': 1}
- `00:21:35` invoke 46s status=200 error=None payload={"ok": true, "headline": "Margin debt $1361 billion, +12.1% on the year (growing slower). 3x money: piling into bull funds.", "margin_months": 359, "finra": "dated", "funds": 51, "priced": 41, "missing_prices": [], "dry_run": false}
- `00:21:35` ✅ data/leverage-pulse.json published 2026-12-16T00:21:36+00:00
- `00:21:35` after: perf {'bull': 7, 'bear': 7}
- `00:21:35` ✅ 3x bull and 3x inverse returns are back: {'bull': 7, 'bear': 7}
- `00:21:35` ✅ clean
