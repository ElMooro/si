# ops 7470 - every-asset smart money footprints, dry run (read-only)

**Status:** success  
**Duration:** 401.8s  
**Finished:** 2026-12-11T20:58:22+00:00  

## Log
## A. the deployed code

- `20:58:18` ✅ justhodl-smart-money-footprints runs the repository's code (lambda_function.py, fp_build.py, fp_assets.py)
## B. dry run

- `20:58:22` dry run 5 s; function error None; 8030 bytes
- `20:58:22` source tape: used True, 0.06 days old
- `20:58:22` source campaign: used True, 0.06 days old
- `20:58:22` source inst13f: used True, 0.9 days old
- `20:58:22` source inst13f_doc: used True, 0.9 days old
- `20:58:22` source funds: used True, 10.88 days old
- `20:58:22` source funds_doc: used True, 10.88 days old
- `20:58:22` source etf: used True, 0.37 days old
- `20:58:22` source etf_doc: used True, 0.37 days old
- `20:58:22` source own: used True, 0.97 days old
- `20:58:22` source own_doc: used True, 0.97 days old
- `20:58:22` source dp: used True, 3.74 days old
- `20:58:22` source dp_doc: used True, 1.74 days old
- `20:58:22` source flows: used True, 0.53 days old
- `20:58:22` source cot: used True, 0.95 days old
- `20:58:22` source ftd: used True, 0.28 days old
- `20:58:22` source congress: used True, 0.23 days old
- `20:58:22` source etf_funds: used True, 0.37 days old
- `20:58:22` source cx: used True, 0.96 days old
- `20:58:22` source ccot: used True, 0.96 days old
- `20:58:22` source cbasis: used True, 0.77 days old
- `20:58:22` source copts: used True, 0.52 days old
- `20:58:22` source stable: used True, 0.29 days old
- `20:58:22` source lev: used True, 0.21 days old
- `20:58:22` source funding: used True, 93.68 days old
- `20:58:22` stocks 4097, ETF files 4228, run 3.6 s
- `20:58:22` ETFs: {"etfs": 4228, "over_250m": 1811, "by_verdict": {"STRONG BUYING": 324, "BUYING": 412, "MIXED": 589, "SELLING": 327, "STRONG SELLING": 159}, "buying_share_pct": 40.6, "selling_share_pct": 27.1, "w5": 40656524406.0, "w20": 163680054096.0, "aum": 15818665732070.0, "flows_as_of": "2026-12-11"}
## C. markets: id, score, legs, legs read, plain ETFs, futures

- `20:58:22` ["gold", -6.6, 4, ["flows", "inst13f", "positioning", "tape"], 17, "GC"]
- `20:58:22` ["silver", -59.5, 4, ["flows", "inst13f", "positioning", "tape"], 6, "SI"]
- `20:58:22` ["platinum", -54.1, 4, ["flows", "inst13f", "positioning", "tape"], 2, "PL"]
- `20:58:22` ["palladium", -55.3, 4, ["flows", "inst13f", "positioning", "tape"], 1, "PA"]
- `20:58:22` ["precious", -26.7, 3, ["flows", "inst13f", "tape"], 2, null]
- `20:58:22` ["copper", -88.2, 4, ["flows", "inst13f", "positioning", "tape"], 1, "HG"]
- `20:58:22` ["industrial", -36.4, 3, ["flows", "inst13f", "tape"], 1, null]
- `20:58:22` ["gold_miners", -4.3, 3, ["flows", "inst13f", "tape"], 10, null]
- `20:58:22` ["silver_miners", -65.8, 3, ["flows", "inst13f", "tape"], 4, null]
- `20:58:22` ["crude", -53.3, 4, ["flows", "inst13f", "positioning", "tape"], 6, "CL"]
- `20:58:22` ["natgas", -15.0, 4, ["flows", "inst13f", "positioning", "tape"], 2, "NG"]
- `20:58:22` ["gasoline", 30.0, 4, ["flows", "inst13f", "positioning", "tape"], 1, "RB"]
- `20:58:22` ["heating_oil", null, 1, ["positioning"], 0, "HO"]
- `20:58:22` ["corn", -93.1, 4, ["flows", "inst13f", "positioning", "tape"], 1, "ZC"]
- `20:58:22` ["soybeans", -12.0, 4, ["flows", "inst13f", "positioning", "tape"], 1, "ZS"]
- `20:58:22` ["wheat", -52.4, 4, ["flows", "inst13f", "positioning", "tape"], 1, "ZW"]
- `20:58:22` ["sugar", -51.7, 4, ["flows", "inst13f", "positioning", "tape"], 1, "SB"]
- `20:58:22` ["coffee", null, 1, ["positioning"], 0, "KC"]
- `20:58:22` ["cocoa", null, 1, ["positioning"], 0, "CC"]
- `20:58:22` ["cotton", null, 1, ["positioning"], 0, "CT"]
- `20:58:22` ["cattle", null, 1, ["positioning"], 0, "LE"]
- `20:58:22` ["hogs", null, 1, ["positioning"], 0, "HE"]
- `20:58:22` ["farm_basket", -28.3, 3, ["flows", "inst13f", "tape"], 4, null]
- `20:58:22` ["broad_commodities", -16.9, 3, ["flows", "inst13f", "tape"], 22, null]
- `20:58:22` ["bitcoin", -40.8, 5, ["exchange", "flows", "inst13f", "positioning", "tape"], 32, "BTC"]
- `20:58:22` ["ether", -31.8, 5, ["exchange", "flows", "inst13f", "positioning", "tape"], 12, "ETH"]
- `20:58:22` ["solana", -44.8, 4, ["flows", "inst13f", "positioning", "tape"], 11, "SOL"]
- `20:58:22` ["xrp", -48.8, 4, ["flows", "inst13f", "positioning", "tape"], 7, "XRP"]
- `20:58:22` ["crypto_stocks", -36.7, 3, ["flows", "inst13f", "tape"], 13, null]
- `20:58:22` ["sp500", -10.3, 4, ["flows", "inst13f", "positioning", "tape"], 37, "ES"]
- `20:58:22` ["nasdaq", 16.9, 4, ["flows", "inst13f", "positioning", "tape"], 26, "NQ"]
- `20:58:22` ["russell", 16.6, 4, ["flows", "inst13f", "positioning", "tape"], 10, "RTY"]
- `20:58:22` ["dow", 2.0, 4, ["flows", "inst13f", "positioning", "tape"], 10, "YM"]
- `20:58:22` ["total_us", 3.6, 3, ["flows", "inst13f", "tape"], 2, null]
- `20:58:22` ["emerging", -10.4, 4, ["flows", "inst13f", "positioning", "tape"], 119, "MME"]
- `20:58:22` ["developed", 10.1, 4, ["flows", "inst13f", "positioning", "tape"], 96, "MFS"]
- `20:58:22` ["tbills", 79.5, 4, ["flows", "inst13f", "positioning", "tape"], 15, "SR3"]
- `20:58:22` ["ust_2y", -23.3, 4, ["flows", "inst13f", "positioning", "tape"], 3, "ZT"]
- `20:58:22` ["ust_10y", -9.0, 4, ["flows", "inst13f", "positioning", "tape"], 7, "ZN"]
- `20:58:22` ["ust_30y", 26.3, 4, ["flows", "inst13f", "positioning", "tape"], 10, "ZB"]
- `20:58:22` ["tips", 26.1, 3, ["flows", "inst13f", "tape"], 40, null]
- `20:58:22` ["ig_credit", 38.5, 3, ["flows", "inst13f", "tape"], 136, null]
- `20:58:22` ["hy_credit", -3.4, 3, ["flows", "inst13f", "tape"], 92, null]
- `20:58:22` ["loans", 77.6, 3, ["flows", "inst13f", "tape"], 45, null]
- `20:58:22` ["munis", 37.6, 3, ["flows", "inst13f", "tape"], 153, null]
- `20:58:22` ["mbs", -20.0, 3, ["flows", "inst13f", "tape"], 14, null]
- `20:58:22` ["em_debt", -79.6, 3, ["flows", "inst13f", "tape"], 16, null]
- `20:58:22` ["dollar", 30.3, 4, ["flows", "inst13f", "positioning", "tape"], 2, "DX"]
- `20:58:22` ["euro", -25.2, 4, ["flows", "inst13f", "positioning", "tape"], 1, "6E"]
- `20:58:22` ["yen", -23.8, 4, ["flows", "inst13f", "positioning", "tape"], 1, "6J"]
- `20:58:22` ["pound", 4.9, 4, ["flows", "inst13f", "positioning", "tape"], 1, "6B"]
- `20:58:22` ["franc", 12.5, 4, ["flows", "inst13f", "positioning", "tape"], 1, "6S"]
- `20:58:22` ["aussie", -54.8, 4, ["flows", "inst13f", "positioning", "tape"], 1, "6A"]
- `20:58:22` ["loonie", -41.3, 4, ["flows", "inst13f", "positioning", "tape"], 1, "6C"]
- `20:58:22` ["peso", null, 1, ["positioning"], 0, "6M"]
- `20:58:22` ["vix", 46.9, 4, ["flows", "inst13f", "positioning", "tape"], 2, "VX"]
- `20:58:22` ["reits", 26.9, 3, ["flows", "inst13f", "tape"], 37, null]
## D. classes

- `20:58:22` {"id": "metals", "label": "Gold, silver and metals", "markets": 9, "scored": 9, "mean": -44.1, "buying": 0, "selling": 7, "top": "Gold miners", "bottom": "Copper"}
- `20:58:22` {"id": "energy", "label": "Energy", "markets": 4, "scored": 3, "mean": -12.8, "buying": 1, "selling": 2, "top": "Gasoline", "bottom": "Crude oil"}
- `20:58:22` {"id": "farm", "label": "Farm goods", "markets": 10, "scored": 5, "mean": -47.5, "buying": 0, "selling": 4, "top": "Soybeans", "bottom": "Corn"}
- `20:58:22` {"id": "commodities", "label": "Broad commodities", "markets": 1, "scored": 1, "mean": -16.9, "buying": 0, "selling": 1, "top": "Broad commodities", "bottom": "Broad commodities"}
- `20:58:22` {"id": "crypto", "label": "Crypto", "markets": 5, "scored": 5, "mean": -40.6, "buying": 0, "selling": 5, "top": "Ether", "bottom": "XRP"}
- `20:58:22` {"id": "stocks", "label": "Stock indexes", "markets": 7, "scored": 7, "mean": 4.1, "buying": 2, "selling": 0, "top": "Nasdaq 100", "bottom": "Emerging markets"}
- `20:58:22` {"id": "bonds", "label": "Bonds and rates", "markets": 11, "scored": 11, "mean": 13.7, "buying": 6, "selling": 3, "top": "Treasury bills and cash", "bottom": "Emerging market bonds"}
- `20:58:22` {"id": "currencies", "label": "Currencies", "markets": 8, "scored": 7, "mean": -13.9, "buying": 1, "selling": 4, "top": "US dollar", "bottom": "Australian dollar"}
- `20:58:22` {"id": "volatility", "label": "Volatility", "markets": 1, "scored": 1, "mean": 46.9, "buying": 1, "selling": 0, "top": "Volatility (VIX)", "bottom": "Volatility (VIX)"}
- `20:58:22` {"id": "real_estate", "label": "Real estate", "markets": 1, "scored": 1, "mean": 26.9, "buying": 1, "selling": 0, "top": "Real estate (REITs)", "bottom": "Real estate (REITs)"}
## E. leverage and signals

- `20:58:22` {"cycle": {"score": null, "phase": null, "change": null, "layers_live": null, "method": "leverage_monitor_v2"}, "margin_debt": null, "treasury_shorts_usd": 801019800000.0, "stale": [{"what": "Crypto perpetual funding (OKX)", "age_days": 93.7}]}
- `20:58:22` asset signals that would be logged: [['DOWN', 'copper', 'CPER'], ['DOWN', 'silver_miners', 'SIL'], ['DOWN', 'crude', 'USO'], ['DOWN', 'corn', 'CORN'], ['DOWN', 'wheat', 'WEAT'], ['DOWN', 'sugar', 'CANE'], ['UP', 'tbills', 'SGOV'], ['UP', 'loans', 'JAAA'], ['DOWN', 'em_debt', 'EMB'], ['DOWN', 'aussie', 'FXA'], ['DOWN', 'loonie', 'FXC'], ['UP', 'vix', 'VIXM']]
- `20:58:22` stock top buying [['TRAX', 85.8, 4], ['GENB', 73.6, 4], ['PURR', 72.4, 4], ['MDA', 71.7, 4], ['EQPT', 68.0, 6], ['JBS', 67.6, 7], ['TENB', 65.5, 7], ['QNST', 63.5, 5], ['WEN', 62.5, 7], ['VRNS', 61.5, 5]]
- `20:58:22` ✅ dry run done; nothing written
