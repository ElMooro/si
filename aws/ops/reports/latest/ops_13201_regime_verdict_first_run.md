## 1. deploy and schedule

**Status:** success  
**Duration:** 298.9s  
**Finished:** 2026-12-20T10:13:08+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `10:12:11` deployed 2026-12-20T10:11:52.000+0000, 1536 MB, 600 s
- `10:12:11` ✅ the engine is deployed
- `10:12:11` ✅ async retries 0
- `10:12:11` ✅ schedule cron(47 4 * * ? *) ENABLED
- `10:12:12` ✅ bucket schedule manifest: added justhodl-regime-verdict-daily (backup backups/regime-verdict-20261220T100810Z/)
## 2. dry run

- `10:12:44` dry: {"as_of": "2026-12-18", "headline": "Risk off. Disinflation with growth steady.", "axes": {"risk": ["down", -0.301, "cuts risk"], "growth": ["mixed", -0.043, "weak edge"], "inflation": ["down", -0.339, "edge"], "liquidity": ["down", -0.128, "no edge"], "credit": ["down", -0.418, "no edge"], "rates": ["down", -0.339, "no edge"], "dollar": ["none", null, "no tested reading"]}, "engines": 19, "notes": [], "counts": {"axes": 7, "readings": 83, "tested": 35}, "elapsed": 31.3, "dry": true}
- `10:12:44` ✅ dry run built the desk
## 3. real run

- `10:13:08` log: REPORT RequestId: c5228629-b87f-41d3-9fce-13484caf4baf	Duration: 31314.53 ms	Billed Duration: 31485 ms	Memory Size: 1536 MB	Max Memory Used: 194 MB	Init Duration: 170.01 ms	
XRAY TraceId: 1-6b27a9fc-4a07a8f43e9c3de23f990c23	SegmentId: 3d8aaf8a1b48d350	Sampled: true
- `10:13:08` log: REPORT RequestId: cf1f23b5-17a1-434d-937e-a44e01687120	Duration: 8738.28 ms	Billed Duration: 8739 ms	Memory Size: 1536 MB	Max Memory Used: 204 MB	
XRAY TraceId: 1-6b27aa1c-3e079f7202c857e7082586dc	SegmentId: 8f6614d5ba680231	Sampled: true
- `10:13:08` ✅ the engine wrote data/regime-verdict.json
- `10:13:08` as of 2026-12-18, 8.5 s (fetch 8.1 s), missing [], counts {"axes": 7, "readings": 83, "tested": 35}
- `10:13:08` HEADLINE: {"risk": "Risk off", "risk_call": "down", "risk_score": -0.301, "risk_confidence": 55.0, "quadrant": "Deflation", "quadrant_text": "growth slowing and inflation falling", "quadrant_firm": false, "macro": "Disinflation with growth steady", "nearest_quadrant": "Deflation", "text": "Risk off. Disinflation with growth steady.", "others": [{"id": "growth", "label": "Growth steady", "verdict": "weak edge"}, {"id": "inflation", "label": "Disinflation", "verdict": "edge"}, {"id": "liquidity", "label": "Liquidity tightening", "verdict": "no edge"}, {"id": "credit", "label": "Credit stress rising", "verdict": "no edge"}, {"id": "rates", "label": "Yields falling", "verdict": "no edge"}, {"id": "dollar", "label": "No tested reading", "verdict": "no tested reading"}]}
- `10:13:08` axis risk      Risk off               score -0.301 p_up 45.4 conf 55.0 agree 86.0 verdict cuts risk yoy -0.465 | train {"n": 180, "called": 133, "hit": 64.7, "base_up": 59.4, "best_guess": 59.4, "ic": 0.275, "t": 2.17, "avg_when_up": 2.79, "avg_when_down": -2.22, "n_up": 70, "n_down": 63} | test {"n": 189, "called": 109, "hit": 58.7, "base_up": 73.5, "best_guess": 73.5, "ic": -0.065, "t": -0.51, "avg_when_up": 2.52, "avg_when_down": 3.59, "n_up": 66, "n_down": 43} | drivers [["vrp", "down", -1.563], ["cscore", "down", -0.758], ["ccc_trend", "down", -0.499], ["rai", "down", -0.491]]
- `10:13:08`    leg vrp        w 1.95 z -0.8 src quant tools (VRP) test {"n": 189, "ic": 0.111, "t": 0.87, "hit": 46.0}
- `10:13:08`    leg cscore     w 1.73 z -0.44 src combined score test {"n": 189, "ic": -0.128, "t": -1.01, "hit": 59.3}
- `10:13:08`    leg nfci       w 1.7 z 0.07 src FRED NFCI test {"n": 189, "ic": -0.173, "t": -1.37, "hit": 64.0}
- `10:13:08`    leg ccc_trend  w 1.53 z -0.33 src quant tools (credit trend) test {"n": 189, "ic": -0.021, "t": -0.17, "hit": 56.6}
- `10:13:08`    leg beat       w 1.38 z -0.04 src earnings growth test {"n": 189, "ic": 0.132, "t": 1.04, "hit": 56.1}
- `10:13:08`    leg trend10    w 1.29 z -0.25 src quant tools (trend) test {"n": 189, "ic": -0.18, "t": -1.43, "hit": 58.7}
- `10:13:08`    leg mom12      w 1.28 z -0.06 src quant tools (momentum) test {"n": 189, "ic": -0.105, "t": -0.82, "hit": 56.6}
- `10:13:08`    leg rai        w 1.28 z -0.38 src quant tools (risk appetite) test {"n": 189, "ic": -0.117, "t": -0.92, "hit": 56.1}
- `10:13:08` axis growth    Growth steady          score -0.043 p_up 46.1 conf 54.0 agree None verdict weak edge yoy -0.003 | train {"n": 180, "called": 122, "hit": 86.1, "base_up": 49.4, "best_guess": 50.6, "ic": 0.809, "t": 7.28, "avg_when_up": 0.7, "avg_when_down": -0.7, "n_up": 57, "n_down": 65} | test {"n": 186, "called": 60, "hit": 78.3, "base_up": 43.0, "best_guess": 57.0, "ic": 0.263, "t": 1.47, "avg_when_up": 2.39, "avg_when_down": -0.22, "n_up": 20, "n_down": 40} | drivers [["rg_growth", "up", 0.94], ["spx6", "down", -0.869], ["permits", "down", -0.751], ["curve", "down", -0.582]]
- `10:13:08`    leg sent       w 3.0 z 0.06 src FRED test {"n": 186, "ic": -0.32, "t": -1.82, "hit": 39.2}
- `10:13:08`    leg spread6    w 3.0 z -0.05 src FRED test {"n": 186, "ic": 0.21, "t": 1.16, "hit": 60.8}
- `10:13:08`    leg spx6       w 3.0 z -0.29 src quant tools (S&P closes) test {"n": 186, "ic": 0.174, "t": 0.95, "hit": 54.3}
- `10:13:08`    leg claims     w 2.75 z 0.06 src FRED / US cycle test {"n": 186, "ic": -0.302, "t": -1.7, "hit": 38.7}
- `10:13:08`    leg base_pay   w 2.52 z 0.09 src turns (YoY forecast) test {"n": 186, "ic": 0.401, "t": 2.36, "hit": 59.7}
- `10:13:08`    leg nfci_g     w 2.45 z 0.07 src FRED NFCI test {"n": 186, "ic": 0.155, "t": 0.84, "hit": 52.7}
- `10:13:08`    leg rg_growth  w 2.22 z 0.42 src regime engine test {"n": 185, "ic": 0.161, "t": 0.88, "hit": 58.9}
- `10:13:08`    leg rb_growth  w 2.16 z -0.07 src regime board test {"n": 186, "ic": 0.444, "t": 2.67, "hit": 57.0}
- `10:13:08`    leg curve      w 2.01 z -0.29 src FRED / regime board test {"n": 186, "ic": 0.107, "t": 0.58, "hit": 58.6}
- `10:13:08`    leg cfnai      w 1.94 z None src FRED test {"n": 186, "ic": 0.183, "t": 1.0, "hit": 59.7}
- `10:13:08`    leg permits    w 1.8 z -0.42 src FRED test {"n": 186, "ic": -0.041, "t": -0.22, "hit": 57.0}
- `10:13:08`    leg base_ip    w 1.73 z -0.18 src turns (YoY forecast) test {"n": 186, "ic": 0.395, "t": 2.31, "hit": 65.6}
- `10:13:08` axis inflation Disinflation           score -0.339 p_up 15.6 conf 84.0 agree 100.0 verdict edge yoy -0.437 | train {"n": 180, "called": 114, "hit": 82.5, "base_up": 57.2, "best_guess": 57.2, "ic": 0.626, "t": 4.25, "avg_when_up": 0.77, "avg_when_down": -0.97, "n_up": 65, "n_down": 49} | test {"n": 183, "called": 117, "hit": 76.1, "base_up": 51.4, "best_guess": 51.4, "ic": 0.622, "t": 4.24, "avg_when_up": 0.71, "avg_when_down": -0.71, "n_up": 61, "n_down": 56} | drivers [["base_cpi", "down", -1.16], ["oil3", "down", -1.13], ["gas", "down", -0.906], ["ppi_mom", "down", -0.549]]
- `10:13:08`    leg base_cpi   w 3.0 z -0.39 src turns (YoY forecast) test {"n": 183, "ic": 0.526, "t": 3.3, "hit": 65.0}
- `10:13:08`    leg mich       w 2.45 z -0.13 src FRED test {"n": 183, "ic": 0.338, "t": 1.92, "hit": 69.4}
- `10:13:08`    leg oil3       w 2.41 z -0.47 src FRED test {"n": 183, "ic": 0.333, "t": 1.89, "hit": 60.7}
- `10:13:08`    leg ppi_mom    w 1.62 z -0.34 src FRED test {"n": 183, "ic": 0.393, "t": 2.28, "hit": 54.6}
- `10:13:08`    leg cpi_mom    w 1.31 z -0.01 src FRED test {"n": 182, "ic": 0.448, "t": 2.67, "hit": 59.9}
- `10:13:08`    leg gas        w 1.11 z -0.82 src FRED test {"n": 183, "ic": 0.294, "t": 1.64, "hit": 61.2}
- `10:13:08`    leg bei        w 1.08 z -0.3 src FRED test {"n": 183, "ic": 0.323, "t": 1.82, "hit": 54.6}
- `10:13:08`    leg dxy_infl   w 1.03 z -0.34 src earnings growth (DXY) test {"n": 183, "ic": 0.364, "t": 2.08, "hit": 63.9}
- `10:13:08` axis liquidity Liquidity tightening   score -0.128 p_up 47.1 conf 53.0 agree 77.0 verdict no edge yoy -0.017 | train {"n": 180, "called": 120, "hit": 55.8, "base_up": 53.9, "best_guess": 53.9, "ic": 0.319, "t": 2.56, "avg_when_up": 0.1, "avg_when_down": -0.04, "n_up": 58, "n_down": 62} | test {"n": 189, "called": 123, "hit": 50.4, "base_up": 52.4, "best_guess": 52.4, "ic": -0.172, "t": -1.36, "avg_when_up": 0.01, "avg_when_down": 0.03, "n_up": 49, "n_down": 74} | drivers [["curve_l", "down", -0.376], ["nfci_mom", "down", -0.251], ["m2_l", "flat", 0.018]]
- `10:13:08`    leg nfci_mom   w 2.34 z -0.11 src FRED NFCI test {"n": 189, "ic": -0.254, "t": -2.05, "hit": 46.0}
- `10:13:08`    leg curve_l    w 1.3 z -0.29 src FRED test {"n": 189, "ic": -0.142, "t": -1.12, "hit": 43.9}
- `10:13:08`    leg m2_l       w 1.11 z 0.02 src FRED test {"n": 189, "ic": 0.017, "t": 0.13, "hit": 50.8}
- `10:13:08` axis credit    Credit stress rising   score -0.418 p_up 41.5 conf 59.0 agree 100.0 verdict no edge yoy -0.401 | train {"n": 169, "called": 127, "hit": 58.3, "base_up": 57.4, "best_guess": 57.4, "ic": 0.405, "t": 3.27, "avg_when_up": 0.67, "avg_when_down": -0.49, "n_up": 47, "n_down": 80} | test {"n": 189, "called": 101, "hit": 51.5, "base_up": 57.1, "best_guess": 57.1, "ic": -0.057, "t": -0.44, "avg_when_up": 0.38, "avg_when_down": 0.1, "n_up": 32, "n_down": 69} | drivers [["vrp_c", "down", -1.852], ["nfci_c", "down", -0.307]]
- `10:13:08`    leg nfci_c     w 2.86 z -0.11 src FRED NFCI test {"n": 189, "ic": -0.132, "t": -1.04, "hit": 46.6}
- `10:13:08`    leg vrp_c      w 2.31 z -0.8 src quant tools (VRP) test {"n": 189, "ic": 0.018, "t": 0.14, "hit": 55.0}
- `10:13:08` axis rates     Yields falling         score -0.339 p_up 45.1 conf 55.0 agree 100.0 verdict no edge yoy -0.253 | train {"n": 180, "called": 137, "hit": 56.9, "base_up": 48.3, "best_guess": 51.7, "ic": 0.28, "t": 2.22, "avg_when_up": 0.13, "avg_when_down": -0.19, "n_up": 63, "n_down": 74} | test {"n": 189, "called": 123, "hit": 53.7, "base_up": 51.9, "best_guess": 51.9, "ic": 0.014, "t": 0.11, "avg_when_up": -0.01, "avg_when_down": -0.04, "n_up": 71, "n_down": 52} | drivers [["y_spx", "down", -0.61], ["y_bei", "down", -0.606]]
- `10:13:08`    leg y_bei      w 2.02 z -0.3 src FRED test {"n": 189, "ic": -0.049, "t": -0.38, "hit": 50.8}
- `10:13:08`    leg y_spx      w 1.57 z -0.39 src quant tools (S&P closes) test {"n": 189, "ic": 0.072, "t": 0.57, "hit": 56.1}
- `10:13:08` axis dollar    No tested reading      score None p_up None conf None agree None verdict no tested reading yoy None | train null | test null | drivers []
- `10:13:08` state: {"risk": {"text": "S&P 500 -4.6% in 3 months, below its 10-month average", "now": -4.6, "unit": "% 3m"}, "inflation": {"text": "CPI inflation 3.7%, down from 4.2% six months earlier", "now": 3.73, "unit": "% y/y"}, "growth": {"text": "Industrial production +1.8% and payrolls +0.5% over 12 months (production up from +1.2% six months earlier)", "now": 1.84, "unit": "% y/y"}, "liquidity": {"text": "Chicago Fed financial conditions index -0.43, up from -0.51 three months earlier", "now": -0.43, "unit": ""}, "credit": {"text": "High yield spread 3.71%, up from 3.12% three months earlier", "now": 3.71, "unit": "%"}, "rates": {"text": "10-year Treasury yield 4.99%, down from 5.29% three months earlier", "now": 4.99, "unit": "%"}, "dollar": {"text": "Dollar index 105.44, up from 101.35 three months earlier", "now": 105.44, "unit": ""}}
- `10:13:08` risk timing: {"train": {"rule": {"cagr": 8.06, "vol": 9.38, "worst": -15.6, "months": 180}, "hold": {"cagr": 4.81, "vol": 16.35, "worst": -52.6, "months": 180}, "sharpe_rule": 0.54, "sharpe_hold": 0.18}, "test": {"rule": {"cagr": 7.89, "vol": 7.94, "worst": -12.7, "months": 190}, "hold": {"cagr": 11.63, "vol": 14.06, "worst": -24.8, "months": 190}, "sharpe_rule": 0.8, "sharpe_hold": 0.74}}
- `10:13:08` crash odds: {"train": {"up": {"n": 70, "fall_pct": 14.3, "avg_worst": -3.6}, "mixed": {"n": 47, "fall_pct": 8.5, "avg_worst": -4.3}, "down": {"n": 63, "fall_pct": 50.8, "avg_worst": -9.5}}, "test": {"up": {"n": 66, "fall_pct": 15.2, "avg_worst": -3.5}, "mixed": {"n": 79, "fall_pct": 22.8, "avg_worst": -4.8}, "down": {"n": 43, "fall_pct": 34.9, "avg_worst": -5.4}}}
- `10:13:08` engine Crisis score: 82.9, elevated (alarm at 85) {"risk": "down"}
- `10:13:08` engine Alarm board: 3 of 4 alarm blocks flashing: Stress ELEVATED, Black swan ELEVATED, Liquidity WATCH. {"risk": "down"}
- `10:13:08` engine Regime engine (state now): Goldilocks for 2026-11, liquidity easy {"growth": "up", "inflation": "down", "liquidity": "up"}
- `10:13:08` engine Market regime model (HMM): stressed for 15 days, stock exposure 46% {"risk": "down"}
- `10:13:08` engine Combined score, S&P 500: 28/100, sell {"risk": "down"}
- `10:13:08` engine Beta vs leaders: High-beta stocks are beating the S&P 500 by +8.5 points over 21 days (91st percentile of history) while the S&P 500 is sideways (-0.3% in 21 days). Signal condi {"risk": "up"}
- `10:13:08` engine Earnings growth: 390 growing, 50 flat, 57 falling of 497 S&P 500 companies {"growth": "up"}
- `10:13:08` engine Cross-asset regime (20 days): Mixed, risk off {"risk": "down"}
- `10:13:08` engine Volatility regime: Concerned (53.0/100) {"risk": "down"}
- `10:13:08` engine Canaries early warning: 139 of 279 canaries firing across 9 voting mechanisms (12 watched); early-warning 23.7 (WATCH). 1 cross-mechanism divergence. {"risk": "flat"}
- `10:13:08` engine Systemic stress (ECB CISS): 68.9/100, elevated {"risk": "down", "credit": "down"}
- `10:13:08` engine Fusion verdict (shadow): mixed, score -0.088, mixed {"risk": "flat"}
- `10:13:08` engine Global business cycle: global z -0.09, 48.7% of countries expanding {"growth": "flat"}
- `10:13:08` engine US cycle canaries: 54.8/100, watch {"growth": "down"}
- `10:13:08` engine Plumbing gauges: 16 normal, 6 elevated, 1 high, 0 extreme of 23 {"liquidity": "flat"}
- `10:13:08` engine Fed net liquidity: $5900bn, +75bn in a month {"liquidity": "up"}
- `10:13:08` engine Credit stress: high yield 3.71%, CCC 13.54% {}
- `10:13:08` engine Regime composite: 58.3/100 over 18 modules (descriptive) {"risk": "flat"}
- `10:13:08` engine Timing tools: VIX/VIX3M 0.926, risk appetite -0.79, net liquidity $5.89T, +66bn in 4 weeks {}
- `10:13:08` hist 1996-12 {"risk": 0.372, "growth": 0.116, "inflation": -0.095, "liquidity": -0.082, "credit": -0.048, "rates": 0.341, "dollar": null}
- `10:13:08` hist 1998-09 {"risk": -0.462, "growth": -0.255, "inflation": 0.192, "liquidity": -0.407, "credit": -0.708, "rates": -0.94, "dollar": null}
- `10:13:08` hist 2000-12 {"risk": -0.581, "growth": -0.433, "inflation": -0.263, "liquidity": -0.253, "credit": -0.087, "rates": -0.728, "dollar": null}
- `10:13:08` hist 2001-09 {"risk": -0.54, "growth": -0.335, "inflation": -0.416, "liquidity": 0.122, "credit": -0.242, "rates": -1.0, "dollar": null}
- `10:13:08` hist 2007-12 {"risk": -0.418, "growth": -0.427, "inflation": -0.021, "liquidity": -0.415, "credit": -0.308, "rates": -0.202, "dollar": null}
- `10:13:08` hist 2008-10 {"risk": -0.863, "growth": -0.603, "inflation": -0.725, "liquidity": -0.3, "credit": -0.922, "rates": -1.0, "dollar": null}
- `10:13:08` hist 2009-03 {"risk": -0.537, "growth": -0.511, "inflation": -0.016, "liquidity": 0.778, "credit": 0.612, "rates": 0.263, "dollar": null}
- `10:13:08` hist 2011-08 {"risk": -0.248, "growth": -0.172, "inflation": -0.235, "liquidity": -0.162, "credit": -0.43, "rates": -0.373, "dollar": null}
- `10:13:08` hist 2015-08 {"risk": -0.295, "growth": -0.106, "inflation": 0.317, "liquidity": -0.054, "credit": -0.278, "rates": -0.307, "dollar": null}
- `10:13:08` hist 2020-03 {"risk": -0.631, "growth": -0.296, "inflation": -0.383, "liquidity": -0.552, "credit": -1.0, "rates": -1.0, "dollar": null}
- `10:13:08` hist 2020-06 {"risk": 0.049, "growth": -0.432, "inflation": 0.218, "liquidity": 0.543, "credit": 0.569, "rates": 0.763, "dollar": null}
- `10:13:08` hist 2022-06 {"risk": -0.426, "growth": -0.384, "inflation": -0.351, "liquidity": -0.135, "credit": -0.14, "rates": -0.8, "dollar": null}
- `10:13:08` hist 2023-03 {"risk": -0.184, "growth": -0.114, "inflation": -0.415, "liquidity": -0.513, "credit": -0.136, "rates": 0.126, "dollar": null}
- `10:13:08` hist 2026-11 {"risk": -0.306, "growth": -0.035, "inflation": -0.181, "liquidity": -0.158, "credit": -0.524, "rates": -0.291, "dollar": null}
- `10:13:08` hist 2026-12 {"risk": -0.301, "growth": -0.043, "inflation": -0.339, "liquidity": -0.128, "credit": -0.418, "rates": -0.339, "dollar": null}
- `10:13:08` ✅ seven axes
- `10:13:08` ✅ history from 1996-01
- `10:13:08` ✅ 35 weighted readings
- `10:13:08` ✅ 19 engines shown for context
- `10:13:08` ✅ warehouse spreads and S&P closes read
- `10:13:08` ✅ justhodl-regime-verdict first run published
