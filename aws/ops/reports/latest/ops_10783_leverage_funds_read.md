# Leverage pulse

**Status:** success  
**Duration:** 0.6s  
**Finished:** 2026-12-30T09:49:17+00:00  

## Data

| as_of | bear | bull | columns | generated | key | lev_flagged | modified | rows | size | three_x_and_lev | three_x_names | top_keys | tx_as_of |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  |  | data/leverage-pulse.json |  | 2026-12-29 23:20:23+00:00 |  | 11452 |  |  |  |  |
|  |  |  |  |  | data/smart-money-footprints/etfs.json |  | 2026-12-29 22:50:19+00:00 |  | 664789 |  |  |  |  |
| 2026-12-28 | {"n": 0, "aum_b": 0.0, "d1_m": null, "d1_n": 0, "w1_m": null, "w1_n": 0, "m1_m": null, "m1_n": 0, "m3_m": null, "m3_n": 0} | {"n": 2, "aum_b": 7.77, "d1_m": -7.3, "d1_n": 2, "w1_m": 550.6, "w1_n": 2, "m1_m": null, "m1_n": 0, "m3_m": null, "m3_n": 0} |  | 2026-12-29T23:20:22+00:00 |  |  |  |  |  |  |  |  | 2026-12-28 |
| 2026-12-28 |  |  | t,n,cls,cat,focus,lev,bear,aum,score,verdict,n_legs,n_buy,n_sell,s_tape,s_flows,s_inst13f,s_funds,s_short,tape,d21,w1,w5,w20,w60,p5,p20,inst_net,inst_dh,fund_net,si_chg,px | 2026-12-29T22:50:12+00:00 |  |  |  | 2844 |  |  |  | columns,rows,engine,generated_at,as_of |  |
|  |  |  |  |  |  | 26 |  |  |  | 2 | 2 |  |  |

## Log
- `09:49:17` ✅ lp fund {"t": "SPXL", "name": "Direxion Daily S&P 500 Bull 3X ETF", "side": "bull", "cls": "Equity", "focus": "Large Cap", "aum": 6740236231.0, "d1": 0, "w1": 528390000, "m1": null, "m3": null, "m1_pct": null
- `09:49:17` ✅ lp fund {"t": "TNA", "name": "Direxion Daily Small Cap Bull 3X ETF", "side": "bull", "cls": "Equity", "focus": "Small Cap", "aum": 1031368049.0, "d1": -7332000, "w1": 22207000, "m1": null, "m3": null, "m1_pct
# Footprints ETF table

- `09:49:17` ✅ 3x {"t": "SPXL", "n": "Direxion Daily S&P 500 Bull 3X ETF", "lev": true, "bear": null, "aum": 6740236231.0, "w20": null, "cls": "Equity"}
- `09:49:17` ✅ 3x {"t": "TNA", "n": "Direxion Daily Small Cap Bull 3X ETF", "lev": true, "bear": null, "aum": 1031368049.0, "w20": null, "cls": "Equity"}
- `09:49:17` ✅ TQQQ missing
- `09:49:17` ✅ SOXL missing
- `09:49:17` ✅ SQQQ missing
- `09:49:17` ✅ SOXS missing
- `09:49:17` ✅ UPRO missing
- `09:49:17` ✅ SPXU missing
- `09:49:17` ✅ TNA {"n": "Direxion Daily Small Cap Bull 3X ETF", "lev": true, "bear": null, "aum": 1031368049.0, "w20": null}
- `09:49:17` ✅ TZA missing
- `09:49:17` ✅ LABU missing
- `09:49:17` ✅ FAS missing
- `09:49:17` ✅ read done
