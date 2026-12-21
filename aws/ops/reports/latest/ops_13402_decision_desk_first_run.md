## 1. deploy and schedule

**Status:** success  
**Duration:** 32.9s  
**Finished:** 2026-12-21T15:51:35+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `15:51:03` deployed 2026-12-21T15:49:09.000+0000, 1536 MB, 600 s
- `15:51:03` ✅ the engine is deployed
- `15:51:03` ✅ async retries 0
- `15:51:03` ✅ schedule cron(10 5 * * ? *) ENABLED
- `15:51:04` ✅ bucket schedule manifest: added justhodl-decision-desk-daily (backup backups/decision-desk-20261221T155103Z/)
## 2. dry run

- `15:51:11` dry: {"as_of": "2026-12-18", "conclusion": "Defensive: Hold less in stocks than usual. Favor Long bonds. Reduce Gold, Emerging, Nasdaq 100, Copper, S&P 500. Backdrop: Disinflation with growth steady.", "topics": {"risk": ["Risk off", -0.301, "B", "cuts risk"], "growth": ["Growth steady", -0.043, "C", "weak edge"], "inflation": ["Disinflation", -0.339, "A", "edge"], "liquidity": ["Liquidity tightening", -0.128, "D", "no edge"], "credit": ["Credit stress rising", -0.418, "D", "no edge"], "rates": ["Yields falling", -0.339, "D", "no edge"], "dollar": ["No tested reading", null, "E", "no tested reading"], "spy": ["Reduce", -0.385, "B", "cuts risk"], "qqq": ["Reduce", -0.439, "D", "no edge"], "efa": ["Reduce", -0.348, "B", "cuts risk"], "eem": ["Reduce", -0.548, "B", "cuts risk"], "bonds": ["Favor", 0.3, "B", "cuts risk"], "gold": ["Reduce", -0.582, "B", "cuts risk"], "oil": ["Reduce", -0.339, "B", "cuts risk"], "copper": ["Reduce", -0.392, "B", "cuts risk"], "btc": ["Reduce", -0.33, "B", "cuts risk"], "sectors": ["Favor Real estate, Health care, Consumer staples", null, "D", "no edge"]}, "counts": {"topics": 17, "readings": 355, "by_grade": {"A": 8, "B": 23, "C": 66, "D": 139, "E": 119, "F": 0}, "weighted": 72, "distinct_sources": 166}, "notes": [], "context_rows": 124, "elapsed": 6.2, "dry": true}
- `15:51:11` ✅ dry run built the desk
## 3. real run

- `15:51:35` log: [WARNING]	2026-12-21T15:51:07.457Z	465332c1-6858-4568-87b6-52bcfe5058a0	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: [WARNING]	2026-12-21T15:51:07.459Z	465332c1-6858-4568-87b6-52bcfe5058a0	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: [WARNING]	2026-12-21T15:51:08.138Z	465332c1-6858-4568-87b6-52bcfe5058a0	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: [WARNING]	2026-12-21T15:51:08.154Z	465332c1-6858-4568-87b6-52bcfe5058a0	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: REPORT RequestId: 465332c1-6858-4568-87b6-52bcfe5058a0	Duration: 6267.76 ms	Billed Duration: 6463 ms	Memory Size: 1536 MB	Max Memory Used: 326 MB	Init Duration: 194.72 ms	
XRAY TraceId: 1-6b294ae8-6911a99613df35f2729b3f9e	SegmentId: 2baa21bb6547a3ff	Sampled: true
- `15:51:35` log: [WARNING]	2026-12-21T15:51:13.076Z	d976228d-c4a6-4562-8bf0-ab06308adf3c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: [WARNING]	2026-12-21T15:51:13.261Z	d976228d-c4a6-4562-8bf0-ab06308adf3c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: [WARNING]	2026-12-21T15:51:13.772Z	d976228d-c4a6-4562-8bf0-ab06308adf3c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: [WARNING]	2026-12-21T15:51:13.788Z	d976228d-c4a6-4562-8bf0-ab06308adf3c	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
- `15:51:35` log: REPORT RequestId: d976228d-c4a6-4562-8bf0-ab06308adf3c	Duration: 4733.77 ms	Billed Duration: 4734 ms	Memory Size: 1536 MB	Max Memory Used: 397 MB	
XRAY TraceId: 1-6b294aef-4c37118d0fc1f2ec7a556a6c	SegmentId: a251a108806e2d2e	Sampled: true
- `15:51:35` ✅ the engine wrote data/decision-desk.json
- `15:51:35` as of 2026-12-18, 4.5 s (fetch 4.1 s), documents 83, missing [], counts {"topics": 17, "readings": 355, "by_grade": {"A": 8, "B": 23, "C": 66, "D": 139, "E": 119, "F": 0}, "weighted": 72, "distinct_sources": 166}
- `15:51:35` CONCLUSION: {"stance": "Defensive", "stance_text": "hold less in stocks than usual", "text": "Defensive: Hold less in stocks than usual. Favor Long bonds. Reduce Gold, Emerging, Nasdaq 100, Copper, S&P 500. Backdrop: Disinflation with growth steady.", "favor": [{"id": "bonds", "name": "Long Treasuries", "short": "Long bonds", "score": 0.3, "grade": "B", "reward_risk": 0.26}], "avoid": [{"id": "gold", "name": "Gold", "short": "Gold", "score": -0.582, "grade": "B", "reward_risk": 0.05}, {"id": "eem", "name": "Emerging market stocks", "short": "Emerging", "score": -0.548, "grade": "B", "reward_risk": 0.14}, {"id": "qqq", "name": "US tech (Nasdaq 100)", "short": "Nasdaq 100", "score": -0.439, "grade": "D", "reward_risk": 0.58}, {"id": "copper", "name": "Copper and industrial metals", "short": "Copper", "score": -0.392, "grade": "B", "reward_risk": 0.2}, {"id": "spy", "name": "US stocks (S&P 500)", "short": "S&P 500", "score": -0.385, "grade": "B", "reward_risk": 0.61}, {"id": "efa", "name": "Stocks outside the US (developed)", "short": "World ex-US", "score": -0.348, "grade": "B", "reward_risk": 0.31}, {"id": "oil", "name": "Crude oil", "short": "Oil", "score": -0.339, "grade": "B", "reward_risk": 0.4}, {"id": "btc", "name": "Bitcoin", "short": "Bitcoin", "score": -0.33, "grade": "B", "reward_risk": 0.23}], "reward_risk": [{"id": "spy", "short": "S&P 500", "call": "down", "label": "Reduce", "expected_3m": 4.05, "vol_3m": 6.69, "reward_risk": 0.61, "grade": "B"}, {"id": "qqq", "short": "Nasdaq 100", "call": "down", "label": "Reduce", "expected_3m": 5.3, "vol_3m": 9.21, "reward_risk": 0.58, "grade": "D"}, {"id": "oil", "short": "Oil", "call": "down", "label": "Reduce", "expected_3m": 9.57, "vol_3m": 23.71, "reward_risk": 0.4, "grade": "B"}, {"id": "efa", "short": "World ex-US", "call": "down", "label": "Reduce", "expected_3m": 2.23, "vol_3m": 7.16, "reward_risk": 0.31, "grade": "B"}, {"id": "bonds", "short": "Long bonds", "call": "up", "label": "Favor", "expected_3m": 1.71, "vol_3m": 6.63, "reward_risk": 0.26, "grade": "B"}, {"id": "btc", "short": "Bitcoin", "call": "down", "label": "Reduce", "expected_3m": 11.74, "vol_3m": 50.95, "reward_risk": 0.23, "grade": "B"}, {"id": "copper", "short": "Copper", "call": "down", "label": "Reduce", "expected_3m": 2.11, "vol_3m": 10.43, "reward_risk": 0.2, "grade": "B"}, {"id": "eem", "short": "Emerging", "call": "down", "label": "Reduce", "expected_3m": 1.22, "vol_3m": 8.6, "reward_risk": 0.14, "grade": "B"}, {"id": "gold", "short": "Gold", "call": "down", "label": "Reduce", "expected_3m": 0.43, "vol_3m": 7.93, "reward_risk": 0.05, "grade": "B"}], "risk": {"label": "Risk off", "grade": "B", "verdict": "cuts risk"}, "spy": {"label": "Reduce", "grade": "B", "verdict": "cuts risk", "p_up": 45.7}, "macro": "Disinflation with growth steady", "quadrant": "Deflation", "trusted": [{"id": "risk", "name": "Risk on or off", "label": "Risk off", "grade": "B"}, {"id": "inflation", "name": "Inflation", "label": "Disinflation", "grade": "A"}
- `15:51:35` topic risk      Risk off                   score -0.301 p_up 45.4 grade B cuts risk    engines 37 weighted 8 | test {"n": 189, "called": 109, "hit": 58.7, "base_up": 73.5, "best_guess": 73.5, "ic": -0.065, "t": -0.51, "avg_when_up": 2.52, "avg_when_down": 3.59, "n_up": 66, "n_down": 43} | drivers [["VIX above GARCH forecast (fear premium)", "down", -1.563], ["Combined score, S&P 500", "down", -0.758], ["CCC spread vs its 1-year average (narrow", "down", -0.499], ["Risk appetite index", "down", -0.491]]
- `15:51:35`    #1 B Earnings beat rate vs a year ago                 w 1.38 lean flat 
- `15:51:35`    #2 C VIX above GARCH forecast (fear premium)          w 1.95 lean down 
- `15:51:35`    #3 C Combined score, S&P 500                          w 1.73 lean down 
- `15:51:35`    #4 C Financial conditions loose (Chicago Fed)         w 1.7 lean up 
- `15:51:35`    #5 C CCC spread vs its 1-year average (narrower = on) w 1.53 lean down 
- `15:51:35`    #6 C S&P 500 above its 10-month average               w 1.29 lean down 
- `15:51:35` topic growth    Growth steady              score -0.043 p_up 46.1 grade C weak edge    engines 26 weighted 12 | test {"n": 186, "called": 60, "hit": 78.3, "base_up": 43.0, "best_guess": 57.0, "ic": 0.263, "t": 1.47, "avg_when_up": 2.39, "avg_when_down": -0.22, "n_up": 20, "n_down": 40} | drivers [["Regime engine growth momentum", "up", 0.94], ["S&P 500, 6-month return", "down", -0.869], ["Building permits, 12-month change", "down", -0.751], ["Yield curve, 10-year minus 3-month", "down", -0.582]]
- `15:51:35`    #1 A Base effects: payrolls turn forecast             w 2.52 lean up 
- `15:51:35`    #2 A Regime board growth pillar                       w 2.16 lean down 
- `15:51:35`    #3 A Base effects: industrial production turn forecas w 1.73 lean down 
- `15:51:35`    #4 B Baa spread, 6-month change (narrowing = up)      w 3.0 lean down 
- `15:51:35`    #5 B Chicago Fed activity index, 3-month average      w 1.94 lean None 
- `15:51:35`    #6 C Consumer sentiment vs a year ago                 w 3.0 lean up 
- `15:51:35` topic inflation Disinflation               score -0.339 p_up 15.6 grade A edge         engines 18 weighted 8 | test {"n": 183, "called": 117, "hit": 76.1, "base_up": 51.4, "best_guess": 51.4, "ic": 0.622, "t": 4.24, "avg_when_up": 0.71, "avg_when_down": -0.71, "n_up": 61, "n_down": 56} | drivers [["Base effects: CPI turn forecast", "down", -1.16], ["Oil price, 3-month change", "down", -1.13], ["Gasoline price, 3-month change", "down", -0.906], ["Producer prices 3-month pace minus 12-mo", "down", -0.549]]
- `15:51:35`    #1 A Base effects: CPI turn forecast                  w 3.0 lean down 
- `15:51:35`    #2 A Producer prices 3-month pace minus 12-month      w 1.62 lean down 
- `15:51:35`    #3 A CPI 3-month pace minus 12-month                  w 1.31 lean flat 
- `15:51:35`    #4 A Dollar index falling over 12 months              w 1.03 lean down 
- `15:51:35`    #5 B Consumers' 1-year inflation expectation minus CP w 2.45 lean down 
- `15:51:35`    #6 B Oil price, 3-month change                        w 2.41 lean down 
- `15:51:35` topic liquidity Liquidity tightening       score -0.128 p_up 47.1 grade D no edge      engines 17 weighted 3 | test {"n": 189, "called": 123, "hit": 50.4, "base_up": 52.4, "best_guess": 52.4, "ic": -0.172, "t": -1.36, "avg_when_up": 0.01, "avg_when_down": 0.03, "n_up": 49, "n_down": 74} | drivers [["Yield curve, 10-year minus 3-month", "down", -0.376], ["Financial conditions, 3-month change (lo", "down", -0.251], ["Money supply M2, 12-month growth", "flat", 0.018]]
- `15:51:35`    #1 C Financial conditions, 3-month change (loosening) w 2.34 lean down 
- `15:51:35`    #2 C Yield curve, 10-year minus 3-month               w 1.3 lean down 
- `15:51:35`    #3 C Money supply M2, 12-month growth                 w 1.11 lean flat 
- `15:51:35`    #4 D Financial conditions tight (mean reversion)      w 0.0 lean down 
- `15:51:35`    #5 D St. Louis Fed stress index (high = loosening ahe w 0.0 lean down 
- `15:51:35`    #6 D S&P 500, 3-month return                          w 0.0 lean down 
- `15:51:35` topic credit    Credit stress rising       score -0.418 p_up 41.5 grade D no edge      engines 19 weighted 2 | test {"n": 189, "called": 101, "hit": 51.5, "base_up": 57.1, "best_guess": 57.1, "ic": -0.057, "t": -0.44, "avg_when_up": 0.38, "avg_when_down": 0.1, "n_up": 32, "n_down": 69} | drivers [["VIX above GARCH forecast (fear premium)", "down", -1.852], ["Financial conditions, 3-month change (lo", "down", -0.307]]
- `15:51:35`    #1 B Combined score (high yield bonds)                w 0.0 lean down High yield bonds 12/100, sell
- `15:51:35`    #2 B Regime board (High-yield company bonds)          w 0.0 lean up High-yield company bonds in today's regime: score 0.10
- `15:51:35`    #3 C Financial conditions, 3-month change (loosening) w 2.86 lean down 
- `15:51:35`    #4 C VIX above GARCH forecast (fear premium)          w 2.31 lean down 
- `15:51:35`    #5 C Quant tools (High yield bonds)                   w 0.0 lean flat High yield bonds: Kalman trend down for 65 days, 12-1 momentum on, GARCH volatility 5% (32
- `15:51:35`    #6 D High yield spread level (wide = mean reversion)  w 0.0 lean down 
- `15:51:35` topic rates     Yields falling             score -0.339 p_up 45.1 grade D no edge      engines 11 weighted 2 | test {"n": 189, "called": 123, "hit": 53.7, "base_up": 51.9, "best_guess": 51.9, "ic": 0.014, "t": 0.11, "avg_when_up": -0.01, "avg_when_down": -0.04, "n_up": 71, "n_down": 52} | drivers [["S&P 500, 3-month return", "down", -0.61], ["10-year breakeven, 3-month change", "down", -0.606]]
- `15:51:35`    #1 C 10-year breakeven, 3-month change                w 2.02 lean down 
- `15:51:35`    #2 C S&P 500, 3-month return                          w 1.57 lean down 
- `15:51:35`    #3 D 10-year yield minus Fed funds (steep = falling a w 0.0 lean up 
- `15:51:35`    #4 D Combined score, long Treasuries (low = yields up w 0.0 lean up 
- `15:51:35`    #5 D Jobless claims vs a year ago (falling = higher y w 0.0 lean up 
- `15:51:35`    #6 D Regime board rates pillar                        w 0.0 lean up 
- `15:51:35` topic dollar    No tested reading          score None p_up None grade E no tested reading engines 17 weighted 0 | test {} | drivers []
- `15:51:35`    #1 B Regime board (US dollar index)                   w 0.0 lean up US dollar index in today's regime: score 0.11
- `15:51:35`    #2 C Quant tools (US dollar index)                    w 0.0 lean up US dollar index: Kalman trend up for 74 days, 12-1 momentum on, GARCH volatility 6% (33th 
- `15:51:35`    #3 D Copper price, 12-month change (inverse)          w 0.0 lean None 
- `15:51:35`    #4 D Regime board carry pillar (carry trades on = dol w 0.0 lean None 
- `15:51:35`    #5 D Dollar index 12-1 momentum                       w 0.0 lean None 
- `15:51:35`    #6 D VIX, 3-month change (fear lifts the dollar)      w 0.0 lean None 
- `15:51:35` topic spy       Reduce                     score -0.385 p_up 45.7 grade B cuts risk    engines 51 weighted 8 | test {"n": 189, "called": 98, "hit": 55.1, "base_up": 75.1, "best_guess": 75.1, "ic": -0.06, "t": -0.47, "avg_when_up": 3.19, "avg_when_down": 4.05, "avg_when_mixed": 2.44, "avg_all": 3.03, "n_up": 55, "n_down": 43} | drivers [["Fear premium: VIX above its GARCH foreca", "down", -1.684], ["Market regime verdict: credit call", "down", -0.963], ["Market regime verdict: risk on / off", "down", -0.743], ["Combined score for S&P 500", "down", -0.495]]
- `15:51:35`    #1 B Regime board (S&P 500)                           w 0.0 lean up S&P 500 in today's regime: score 0.11
- `15:51:35`    #2 C Fear premium: VIX above its GARCH forecast       w 2.1 lean down 
- `15:51:35`    #3 C High yield spread under its 1-year average       w 1.86 lean down 
- `15:51:35`    #4 C Market regime verdict: credit call               w 1.67 lean down 
- `15:51:35`    #5 C Market regime verdict: risk on / off             w 1.54 lean down 
- `15:51:35`    #6 C S&P 500 above its 10-month average               w 1.36 lean down 
- `15:51:35` topic qqq       Reduce                     score -0.439 p_up 49.4 grade D no edge      engines 23 weighted 3 | test {"n": 189, "called": 90, "hit": 44.4, "base_up": 75.1, "best_guess": 75.1, "ic": -0.035, "t": -0.28, "avg_when_up": 5.42, "avg_when_down": 5.3, "avg_when_mixed": 3.06, "avg_all": 4.15, "n_up": 37, "n_down": 53} | drivers [["Fear premium: VIX above its GARCH foreca", "down", -1.563], ["Nasdaq 100 above its 10-month average", "down", -0.34], ["Nasdaq 100 12-1 month momentum", "down", -0.212]]
- `15:51:35`    #1 B Beta vs leaders (Nasdaq)                         w 0.0 lean up High-beta stocks are beating the S&P 500 by +8.5 points over 21 days (91st percentile of h
- `15:51:35`    #2 B Regime board (Nasdaq 100)                        w 0.0 lean up Nasdaq 100 in today's regime: score 0.09
- `15:51:35`    #3 C Fear premium: VIX above its GARCH forecast       w 1.95 lean down 
- `15:51:35`    #4 C Nasdaq 100 12-1 month momentum                   w 1.44 lean down 
- `15:51:35`    #5 C Nasdaq 100 above its 10-month average            w 1.43 lean down 
- `15:51:35`    #6 C Quant tools (Nasdaq 100)                         w 0.0 lean flat Nasdaq 100: Kalman trend down for 35 days, 12-1 momentum on, GARCH volatility 36% (87th pc
- `15:51:35` topic efa       Reduce                     score -0.348 p_up 57.4 grade B cuts risk    engines 17 weighted 8 | test {"n": 189, "called": 115, "hit": 55.7, "base_up": 63.0, "best_guess": 63.0, "ic": -0.024, "t": -0.19, "avg_when_up": 2.41, "avg_when_down": 2.23, "avg_when_mixed": 0.02, "avg_all": 1.43, "n_up": 62, "n_down": 53} | drivers [["Market regime verdict: credit call", "down", -1.008], ["Market regime verdict: risk on / off", "down", -0.849], ["Risk appetite index", "down", -0.606], ["World ex-US 3-month move", "down", -0.511]]
- `15:51:35`    #1 B Regime board (Developed markets outside the US)  w 0.0 lean up Developed markets outside the US in today's regime: score 0.09
- `15:51:35`    #2 C Market regime verdict: credit call               w 1.79 lean down 
- `15:51:35`    #3 C Market regime verdict: risk on / off             w 1.7 lean down 
- `15:51:35`    #4 C Risk appetite index                              w 1.52 lean down 
- `15:51:35`    #5 C World ex-US 3-month move                         w 1.48 lean down 
- `15:51:35`    #6 C High yield spread under its 1-year average       w 1.36 lean down 
- `15:51:35` topic eem       Reduce                     score -0.548 p_up 67.5 grade B cuts risk    engines 16 weighted 1 | test {"n": 189, "called": 109, "hit": 49.5, "base_up": 55.6, "best_guess": 55.6, "ic": 0.02, "t": 0.15, "avg_when_up": 1.57, "avg_when_down": 1.22, "avg_when_mixed": 0.21, "avg_all": 0.9, "n_up": 57, "n_down": 52} | drivers [["Market regime verdict: credit call", "down", -0.631]]
- `15:51:35`    #1 B Regime board (Emerging markets)                  w 0.0 lean up Emerging markets in today's regime: score 0.08
- `15:51:35`    #2 C Market regime verdict: credit call               w 1.15 lean down 
- `15:51:35`    #3 C Quant tools (Emerging markets)                   w 0.0 lean flat Emerging markets: Kalman trend down for 45 days, 12-1 momentum on, GARCH volatility 32% (8
- `15:51:35`    #4 D Dollar index falling over 12 months              w 0.0 lean down 
- `15:51:35`    #5 D High yield spread under its 1-year average       w 0.0 lean down 
- `15:51:35`    #6 D Copper price, 12-month change                    w 0.0 lean up 
- `15:51:35` topic bonds     Favor                      score 0.3 p_up 62.5 grade B cuts risk    engines 20 weighted 4 | test {"n": 189, "called": 106, "hit": 59.4, "base_up": 51.3, "best_guess": 51.3, "ic": 0.101, "t": 0.79, "avg_when_up": 1.71, "avg_when_down": -0.11, "avg_when_mixed": 0.39, "avg_all": 0.44, "n_up": 34, "n_down": 72} | drivers [["Market regime verdict: credit call (inve", "up", 1.044], ["Market regime verdict: rates call (yield", "up", 0.56], ["10-year breakeven inflation falling (3 m", "up", 0.393], ["Yield curve steep (10-year minus 3-month", "down", -0.298]]
- `15:51:35`    #1 B Yield curve steep (10-year minus 3-month, bond c w 1.03 lean down 
- `15:51:35`    #2 B Picking models (US bonds: carry, value, momentum w 0.0 lean flat US 10-year bonds score 40/100 among 20 countries' bonds
- `15:51:35`    #3 B Regime board (Treasuries 20+ years)              w 0.0 lean up Treasuries 20+ years in today's regime: score 0.10
- `15:51:35`    #4 C Market regime verdict: credit call (inverse)     w 1.81 lean up 
- `15:51:35`    #5 C Market regime verdict: rates call (yields up) (i w 1.52 lean up 
- `15:51:35`    #6 C 10-year breakeven inflation falling (3 months)   w 1.31 lean up 
- `15:51:35` topic gold      Reduce                     score -0.582 p_up 28.6 grade B cuts risk    engines 18 weighted 1 | test {"n": 189, "called": 160, "hit": 54.4, "base_up": 54.5, "best_guess": 54.5, "ic": 0.186, "t": 1.47, "avg_when_up": 2.93, "avg_when_down": 0.43, "avg_when_mixed": 0.58, "avg_all": 1.52, "n_up": 81, "n_down": 79} | drivers [["Gold 12-1 month momentum", "down", -0.768]]
- `15:51:35`    #1 B Gold 12-1 month momentum                         w 1.32 lean down 
- `15:51:35`    #2 B Regime board (Gold)                              w 0.0 lean up Gold in today's regime: score 0.07
- `15:51:35`    #3 C Quant tools (Gold)                               w 0.0 lean down Gold: Kalman trend down for 53 days, 12-1 momentum off, GARCH volatility 27% (94th pct), C
- `15:51:35`    #4 D Market regime verdict: liquidity call            w 0.0 lean down 
- `15:51:35`    #5 D Market regime verdict: inflation call            w 0.0 lean down 
- `15:51:35`    #6 D Gold above its 10-month average                  w 0.0 lean down 
- `15:51:35` topic oil       Reduce                     score -0.339 p_up 55.8 grade B cuts risk    engines 17 weighted 3 | test {"n": 189, "called": 125, "hit": 46.4, "base_up": 49.2, "best_guess": 50.8, "ic": -0.097, "t": -0.76, "avg_when_up": 3.81, "avg_when_down": 9.57, "avg_when_mixed": -7.19, "avg_all": 1.64, "n_up": 74, "n_down": 51} | drivers [["Market regime verdict: inflation call", "down", -0.674], ["Market regime verdict: risk on / off", "down", -0.632], ["Market regime verdict: growth call", "flat", -0.028]]
- `15:51:35`    #1 B Regime board (Crude oil)                         w 0.0 lean up Crude oil in today's regime: score 0.09
- `15:51:35`    #2 C Market regime verdict: growth call               w 1.41 lean flat 
- `15:51:35`    #3 C Market regime verdict: risk on / off             w 1.31 lean down 
- `15:51:35`    #4 C Market regime verdict: inflation call            w 1.22 lean down 
- `15:51:35`    #5 C Quant tools (Crude oil (WTI))                    w 0.0 lean flat Crude oil (WTI): Kalman trend down for 24 days, 12-1 momentum on, GARCH volatility 41% (76
- `15:51:35`    #6 D Oil 3-month move                                 w 0.0 lean down 
- `15:51:35` topic copper    Reduce                     score -0.392 p_up 45.4 grade B cuts risk    engines 14 weighted 4 | test {"n": 189, "called": 120, "hit": 47.5, "base_up": 49.2, "best_guess": 50.8, "ic": 0.009, "t": 0.07, "avg_when_up": 1.97, "avg_when_down": 2.11, "avg_when_mixed": -1.99, "avg_all": 0.56, "n_up": 69, "n_down": 51} | drivers [["Copper 3-month move", "down", -1.097], ["Market regime verdict: risk on / off", "down", -0.883], ["Risk appetite index", "down", -0.422], ["Market regime verdict: growth call", "flat", -0.029]]
- `15:51:35`    #1 B Regime board (Copper)                            w 0.0 lean up Copper in today's regime: score 0.07
- `15:51:35`    #2 C Market regime verdict: risk on / off             w 1.83 lean down 
- `15:51:35`    #3 C Copper 3-month move                              w 1.8 lean down 
- `15:51:35`    #4 C Market regime verdict: growth call               w 1.47 lean flat 
- `15:51:35`    #5 C Risk appetite index                              w 1.1 lean down 
- `15:51:35`    #6 C Quant tools (Copper)                             w 0.0 lean flat Copper: Kalman trend down for 35 days, 12-1 momentum on, GARCH volatility 30% (83th pct), 
- `15:51:35` topic btc       Reduce                     score -0.33 p_up 51.9 grade B cuts risk    engines 26 weighted 5 | test {"n": 93, "called": 68, "hit": 57.4, "base_up": 55.9, "best_guess": 55.9, "ic": 0.253, "t": 1.41, "avg_when_up": 36.01, "avg_when_down": 11.74, "avg_when_mixed": 6.08, "avg_all": 15.7, "n_up": 21, "n_down": 47} | drivers [["Combined score for Bitcoin", "down", -0.922], ["Dollar index falling over 3 months", "down", -0.539], ["Risk appetite index", "down", -0.521], ["Market regime verdict: liquidity call", "down", -0.202]]
- `15:51:35`    #1 A Dollar index falling over 3 months               w 1.34 lean down 
- `15:51:35`    #2 B Regime board (Bitcoin)                           w 0.0 lean flat Bitcoin in today's regime: score 0.04
- `15:51:35`    #3 C Combined score for Bitcoin                       w 1.56 lean down 
- `15:51:35`    #4 C Market regime verdict: liquidity call            w 1.19 lean down 
- `15:51:35`    #5 C Risk appetite index                              w 1.14 lean down 
- `15:51:35`    #6 C Fed net liquidity, 4-week change                 w 1.03 lean up 
- `15:51:35` topic sectors   Favor Real estate, Health  score None p_up None grade D no edge      engines 8 weighted 0 | test {"months": 191, "lead_per_month": 0.151, "t": 0.82, "beat_pct": 56.5, "top": {"cagr": 15.16, "vol": 14.84, "worst": -19.1, "months": 191}, "all": {"cagr": 13.24, "vol": 14.03, "worst": -23.0, "months": 191}, "bottom": {"cagr": 11.16, "vol": 17.72, "worst": -33.7, "months": 191}} | drivers []
- `15:51:35`    #1 D Combined score ranking of US sectors             w 0.0 lean flat 
- `15:51:35`    #2 D Picking models (sector momentum)                 w 0.0 lean flat 12-1 momentum leaders: Energy, Health care, Consumer staples; laggards: Utilities, Consume
- `15:51:35`    #3 D Regime board (sectors)                           w 0.0 lean flat No tested edge for sectors: since 2001 this ranking did not reliably put the better ones o
- `15:51:35`    #4 E Industry cycle                                   w 0.0 lean flat Booming or about to: Chemicals, Beverages and tobacco, Semiconductors, Electric and gas ut
- `15:51:35`    #5 E Momentum scanner                                 w 0.0 lean flat Strongest sector Healthcare, weakest Communication Services
- `15:51:35`    #6 E Sector emergence                                 w 0.0 lean flat Emerging now: none
- `15:51:35` hist 1996-12 {"spy": 0.431, "qqq": 0.467, "efa": null, "eem": null, "bonds": -0.267, "gold": -0.265, "oil": null, "copper": 0.431, "btc": null, "risk": 0.372, "growth": 0.116, "inflation": -0.095, "liquidity": -0.082, "credit": -0.048, "rates": 0.341, "dollar": null}
- `15:51:35` hist 2000-12 {"spy": -0.663, "qqq": -0.588, "efa": null, "eem": null, "bonds": 0.054, "gold": -0.158, "oil": -0.914, "copper": -0.622, "btc": null, "risk": -0.581, "growth": -0.433, "inflation": -0.263, "liquidity": -0.253, "credit": -0.087, "rates": -0.728, "dollar": null}
- `15:51:35` hist 2008-10 {"spy": -0.93, "qqq": -0.736, "efa": -0.941, "eem": -1.0, "bonds": 0.904, "gold": 0.102, "oil": -1.0, "copper": -1.0, "btc": null, "risk": -0.863, "growth": -0.603, "inflation": -0.725, "liquidity": -0.3, "credit": -0.922, "rates": -1.0, "dollar": null}
- `15:51:35` hist 2020-03 {"spy": -0.829, "qqq": -0.5, "efa": -0.919, "eem": -1.0, "bonds": 0.746, "gold": 0.445, "oil": -0.728, "copper": -0.783, "btc": -0.419, "risk": -0.631, "growth": -0.296, "inflation": -0.383, "liquidity": -0.552, "credit": -1.0, "rates": -1.0, "dollar": null}
- `15:51:35` hist 2022-06 {"spy": -0.456, "qqq": -0.363, "efa": -0.507, "eem": -0.123, "bonds": 0.392, "gold": -0.047, "oil": -0.661, "copper": -0.655, "btc": -0.616, "risk": -0.426, "growth": -0.384, "inflation": -0.351, "liquidity": -0.135, "credit": -0.14, "rates": -0.8, "dollar": null}
- `15:51:35` hist 2026-11 {"spy": -0.416, "qqq": -0.507, "efa": -0.376, "eem": -0.712, "bonds": 0.323, "gold": -0.401, "oil": -0.261, "copper": -0.38, "btc": -0.345, "risk": -0.306, "growth": -0.035, "inflation": -0.181, "liquidity": -0.158, "credit": -0.524, "rates": -0.291, "dollar": null}
- `15:51:35` hist 2026-12 {"spy": -0.385, "qqq": -0.439, "efa": -0.348, "eem": -0.548, "bonds": 0.3, "gold": -0.582, "oil": -0.339, "copper": -0.392, "btc": -0.33, "risk": -0.301, "growth": -0.043, "inflation": -0.339, "liquidity": -0.128, "credit": -0.418, "rates": -0.339, "dollar": null}
- `15:51:35` ✅ 17 topics
- `15:51:35` ✅ history from 1996-01
- `15:51:35` ✅ 72 weighted readings
- `15:51:35` ✅ 355 readings graded
- `15:51:35` ✅ regime verdict and S&P 500 closes read
- `15:51:35` ✅ justhodl-decision-desk first run published
