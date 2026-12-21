## 1. deploy

**Status:** success  
**Duration:** 540.3s  
**Finished:** 2026-12-21T20:34:28+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `20:25:28` deployed 2026-12-21T20:13:48.000+0000
- `20:25:28` ✅ the engine with theme heat is deployed
## 2. full run

- `20:34:27` ✅ the engine wrote data/buy-check.json
- `20:34:27` inputs missing: []
- `20:34:27` LEAN today: {"score": 65.6, "threshold": 40, "on": true, "parts": [{"id": "spx", "label": "S&P 500 in an uptrend (3-month trend, monthly when sideways)", "weight": 0.0446, "ok": true}, {"id": "credit", "label": "Credit spreads narrowing, never spiking (ICE BofA high yield)", "weight": 0.0664, "ok": false}, {"id": "junk", "label": "Junk bonds rising or sideways, never dumping (ICE BofA high yield)", "weight": 0.1004, "ok": true}, {"id": "angel", "label": "Fallen angel bonds rising or sideways, never dumping", "weight": 0.0577, "ok": false}, {"id": "rates", "label": "US 10-year yield in a clear downtrend, auctions calm", "weight": 0.0094, "ok": false}, {"id": "fed", "label": "Fed balance sheet, liquidity and securities held outright expanding", "weight": 0.01, "ok": true}, {"id": "repo", "label": "SOFR and the overnight repo market calm", "weight": 0.0233, "ok": true}, {"id": "infl", "label": "Inflation contained (CPI 3% or less)", "weight": 0.1448, "ok": false}, {"id": "ciss", "label": "Systemic stress (CISS) calm: US, Japan, Europe", "weight": 0.0131, "ok": true}, {"id": "world", "label": "Emerging, frontier and four developed markets expanding", "weight": 0.0653, "ok": false}, {"id": "lei", "label": "US leading index rising (OECD leading indicator)", "weight": 0.064, "ok": true}, {"id": "cycle", "label": "Business cycle and growth: economy growing, no recession signal", "weight": 0.1759, "ok": true}, {"id": "mfg", "label": "Manufacturing and industrial production expanding", "weight": 0.1101, "ok": true}, {"id": "jobs", "label": "Unemployment not rising: US, California, Las Vegas, Black men", "weight": 0.095, "ok": true}, {"id": "crisis", "label": "No sign of a black swan or financial crisis", "weight": 0.02, "ok": true}]}
- `20:34:27` LEAN record: {"early": {"pass": {"weeks": 656, "r13": 0.027510525090436545, "up13": 0.6722560975609756, "r26": 0.05098368391305862, "dd13": -0.034117167443489894}, "fail": {"weeks": 127, "r13": -0.04431017999429411, "up13": 0.3858267716535433, "r26": -0.06185260791202705, "dd13": -0.11413917462227578}, "all": {"weeks": 783, "r13": 0.015861445210793135, "up13": 0.6257982120051085, "r26": 0.03268201205892596, "dd13": -0.04709647128985747}}, "late": {"pass": {"weeks": 796, "r13": 0.029284990758629642, "up13": 0.7535121328224776, "r26": 0.06074827813057193, "dd13": -0.03171694043426588}, "fail": {"weeks": 37, "r13": 0.04832400412433704, "up13": 0.6756756756756757, "r26": 0.07359511668440463, "dd13": -0.032872576778239744}, "all": {"weeks": 833, "r13": 0.03014406819098473, "up13": 0.75, "r26": 0.06133729055497318, "dd13": -0.03176833291590894}}, "verdict": "cuts risk", "switch": {"early": {"years": 15.1, "gate_cagr": 0.08244354927157516, "hold_cagr": 0.049242210003465736, "gate_worst": -0.4283079352998074, "hold_worst": -0.5608945048060163, "gate_sharpe": 0.41631884387376356, "hold_sharpe": 0.18376353287051103, "time_in": 0.8378033205619413}, "late": {"years": 16.0, "gate_cagr": 0.09631211540553952, "hold_cagr": 0.11429599082925046, "gate_worst": -0.28588240027358136, "hold_worst": -0.28588240027358136, "gate_sharpe": 0.5995558820106628, "hold_sharpe": 0.6765995388964292, "time_in": 0.8461538461538461}, "all": {"years": 31.1, "gate_cagr": 0.08956617141720202, "hold_cagr": 0.08226716226792141, "gate_worst": -0.4283079352998074, "hold_worst": -0.5608945048060163, "gate_sharpe": 0.5130151069138887, "hold_sharpe": 0.412076644611196, "time_in": 0.8984520123839009}}, "weights": {"spx": 0.0446, "credit": 0.0664, "junk": 0.1004, "angel": 0.0577, "rates": 0.0094, "fed": 0.01, "repo": 0.0233, "infl": 0.1448, "ciss": 0.0131, "world": 0.0653, "lei": 0.064, "cycle": 0.1759, "mfg": 0.1101, "jobs": 0.095, "crisis": 0.02}, "threshold": 40, "pass_share": 0.8985148514851485}
- `20:34:27` ✅ softer score today 65.6 (line 40, on), weights {'spx': 0.0446, 'credit': 0.0664, 'junk': 0.1004, 'angel': 0.0577, 'rates': 0.0094, 'fed': 0.01, 'repo': 0.0233, 'infl': 0.1448, 'ciss': 0.0131, 'world': 0.0653, 'lei': 0.064, 'cycle': 0.1759, 'mfg': 0.1101, 'jobs': 0.095, 'crisis': 0.02}, verdict cuts risk
- `20:34:27` ASSET lean rules ['base', 'ath', 'theme'] | lean {"early": {"picks": 286, "excess_3m": 0.018753781572453724, "beat": 0.48951048951048953}, "late": {"picks": 470, "excess_3m": 0.009081114543265094, "beat": 0.4851063829787234}, "verdict": "edge"} | lean_market {"early": {"picks": 203, "excess_3m": 0.016709651005415202, "beat": 0.49261083743842365}, "late": {"picks": 455, "excess_3m": 0.005467271087600139, "beat": 0.48131868131868133}, "verdict": "edge"}
- `20:34:27` ✅ asset softer read tested
- `20:34:28` SCREENER lean head: {"market": {"score": 65.6, "threshold": 40, "on": true, "parts": [{"id": "spx", "label": "S&P 500 in an uptrend (3-month trend, monthly when sideways)", "weight": 0.0446, "ok": true}, {"id": "credit", "label": "Credit spreads narrowing, never spiking (ICE BofA high yield)", "weight": 0.0664, "ok": false}, {"id": "junk", "label": "Junk bonds rising or sideways, never dumping (ICE BofA high yield)", "weight": 0.1004, "ok": true}, {"id": "angel", "label": "Fallen angel bonds rising or sideways, never dumping", "weight": 0.0577, "ok": false}, {"id": "rates", "label": "US 10-year yield in a clear downtrend, auctions calm", "weight": 0.0094, "ok": false}, {"id": "fed", "label": "Fed balance sheet, liquidity and securities held outright expanding", "weight": 0.01, "ok": true}, {"id": "repo", "label": "SOFR and the overnight repo market calm", "weight": 0.0233, "ok": true}, {"id": "infl", "label": "Inflation contained (CPI 3% or less)", "weight": 0.1448, "ok": false}, {"id": "ciss", "label": "Systemic stress (CISS) calm: US, Japan, Europe", "weight": 0.0131, "ok": true}, {"id": "world", "label": "Emerging, frontier and four developed markets expanding", "weight": 0.0653, "ok": false}, {"id": "lei", "label": "US leading index rising (OECD leading indicator)", "weight": 0.064, "ok": true}, {"id": "cycle", "label": "Business cycle and growth: economy growing, no recession signal", "weight": 0.1759, "ok": true}, {"id": "mfg", "label": "Manufacturing and industrial production expanding", "weight": 0.1101, "ok": true}, {"id": "jobs", "label": "Unemployment not rising: US, California, Las Vegas, Black men", "weight": 0.095, "ok": true}, {"id": "crisis", "label": "No sign of a black swan or financial crisis", "weight": 0.02, "ok": true}]}, "asset_rules": ["base", "ath", "theme"], "lean_buy": 1338, "asset_good": 1338, "top": ["IHS", "DHC", "CZR", "ZIM", "CURB", "PRCT", "RPD", "COLL", "OBIO", "CRMD", "PYXS", "WDC"]}
- `20:34:28` ✅ screener rows carry the softer read
- `20:34:28` row ^GSPC    lean wait
- `20:34:28` row SPY      lean wait
- `20:34:28` row IHS      lean buy
- `20:34:28` row DHC      lean buy
- `20:34:28` row CZR      lean buy
- `20:34:28` row ZIM      lean buy
- `20:34:28` row CURB     lean buy
- `20:34:28` row PRCT     lean buy
- `20:34:28` row RPD      lean buy
- `20:34:28` row COLL     lean buy
- `20:34:28` row OBIO     lean buy
- `20:34:28` row CRMD     lean buy
- `20:34:28` ✅ softer score live on the buy checklist and screener
