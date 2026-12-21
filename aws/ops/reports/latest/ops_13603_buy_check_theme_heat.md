## 1. deploy

**Status:** success  
**Duration:** 556.2s  
**Finished:** 2026-12-21T20:21:32+00:00  

## Data

| fails | problems |
|---|---|
| [] | 0 |

## Log
- `20:12:17` deployed 2026-12-21T19:46:43.000+0000
- `20:12:17` ✅ the engine with theme heat is deployed
## 2. full run

- `20:21:32` ✅ the engine wrote data/buy-check.json
- `20:21:32` inputs missing: []
- `20:21:32` ASSET record (2026-12-21T20:12:18+00:00): {"own": {"early": {"picks": 1379, "excess_3m": -0.0017219535413828492, "beat": 0.47353154459753444}, "late": {"picks": 4037, "excess_3m": -0.001575480379778422, "beat": 0.46296755016101065}, "verdict": "no edge"}, "base": {"early": {"picks": 118, "excess_3m": 0.0031267706140232034, "beat": 0.4576271186440678}, "late": {"picks": 313, "excess_3m": 0.013827789633602492, "beat": 0.5175718849840255}, "verdict": "edge"}, "resil": {"early": {"picks": 347, "excess_3m": -0.011320909170081037, "beat": 0.4034582132564842}, "late": {"picks": 744, "excess_3m": -0.011987751501125849, "beat": 0.41263440860215056}, "verdict": "no edge"}, "ath": {"early": {"picks": 607, "excess_3m": 0.023546545110736367, "beat": 0.515650741350906}, "late": {"picks": 653, "excess_3m": 0.014794015001340723, "beat": 0.4900459418070444}, "verdict": "edge"}, "tech": {"early": {"picks": 675, "excess_3m": -0.0036133207639355482, "beat": 0.4192592592592593}, "late": {"picks": 1599, "excess_3m": -0.003952550249804142, "beat": 0.44777986241400874}, "verdict": "no edge"}, "sr3m": {"early": {"picks": 2102, "excess_3m": -0.0055158065118694685, "beat": 0.4609895337773549}, "late": {"picks": 5693, "excess_3m": -0.001944434734522452, "beat": 0.4663621991919902}, "verdict": "no edge"}, "theme": {"early": {"picks": 684, "excess_3m": 0.009629879314761516, "beat": 0.48391812865497075}, "late": {"picks": 2525, "excess_3m": -0.002724542554992717, "beat": 0.45782178217821784}, "verdict": "no edge"}, "bars_all": {"early": {"picks": 3, "excess_3m": -0.05540983849377797, "beat": 0.3333333333333333}, "late": {"picks": 5, "excess_3m": 0.07674982392386549, "beat": 0.6}, "verdict": "too few picks"}, "bars_all_gate": {"early": {"picks": 0, "excess_3m": null, "beat": null}, "late": {"picks": 0, "excess_3m": null, "beat": null}, "verdict": "too few picks"}, "universe": 97, "readings": 8346, "first": "1995-12-31", "last": "2026-06-30", "step": "quarter end"}
- `20:21:32` ✅ theme rule tested: no edge (1996-2010 684 picks 0.009629879314761516, 2011 on 2525 picks -0.002724542554992717)
- `20:21:32` SCREENER head: {"as_of": "2026-12-21", "screened": 5025, "stocks": 3312, "etfs": 1681, "assets": 32, "fits": 2, "one_away": 9, "gate_open": false, "gate_failed": ["dxy", "credit", "angel", "rates", "infl", "world"], "buy_now": 0, "top": ["IHS", "DHC"], "near": ["CZR", "ZIM", "CURB", "PRCT", "RPD", "COLL", "OBIO", "CRMD", "PYXS"], "status": {"read": 4993, "short": 271}, "seconds": 279.0, "pass_counts": {"own": 1830, "sector": 3978, "flows": 3280, "base": 70, "resil": 390, "ath": 1437, "tech": 1480, "sr3m": 4033, "theme": 364}}
- `20:21:32` screener notes: []
- `20:21:32` ✅ 364 screened names pass the theme rule
- `20:21:32` row ^GSPC    theme None | no theme heat for it
- `20:21:32` row SPY      theme None | no theme heat for it
- `20:21:32` row IHS      theme None | no theme heat for it
- `20:21:32` row DHC      theme None | no theme heat for it
- `20:21:32` row CZR      theme None | no theme heat for it
- `20:21:32` row ZIM      theme True | Shipping theme heat 90; its own heat 64; hot (warm from 55, hot from 75)
- `20:21:32` row CURB     theme None | no theme heat for it
- `20:21:32` row PRCT     theme None | no theme heat for it
- `20:21:32` row RPD      theme None | no theme heat for it
- `20:21:32` row COLL     theme None | no theme heat for it
- `20:21:32` row OBIO     theme None | no theme heat for it
- `20:21:32` row CRMD     theme None | no theme heat for it
- `20:21:32` row PYXS     theme None | no theme heat for it
- `20:21:32` row PANW     theme True | Cybersecurity theme heat 96; its own heat 89; hot (warm from 55, hot from 75)
- `20:21:32` row WDC      theme None | no theme heat for it
- `20:21:32` ✅ theme heat wired into the buy checklist and screener
