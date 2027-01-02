# ops 7471 - every-asset smart money footprints go live (apply once)

**Status:** success  
**Duration:** 551.2s  
**Finished:** 2026-12-11T21:18:50+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## A. the deployed code

- `21:17:57` ✅ justhodl-smart-money-footprints runs the repository's code byte for byte (lambda_function.py, fp_build.py, fp_assets.py)
## B. private backup

- `21:17:58` backed up data/smart-money-footprints.json (133072 bytes)
- `21:17:59` backed up data/smart-money-footprints/stocks.json (1200518 bytes)
- `21:17:59` backed up data/smart-money-footprints/history.json (268 bytes)
- `21:17:59` ✅ published files backed up under backups/smart-money-assets-20261211T211757Z
## C. dry run, then the real run

- `21:18:04` dry run 5 s; function error None
- `21:18:04`    source tape: used True, 0.07 days old
- `21:18:04`    source campaign: used True, 0.07 days old
- `21:18:04`    source inst13f: used True, 0.91 days old
- `21:18:04`    source inst13f_doc: used True, 0.91 days old
- `21:18:04`    source funds: used True, 10.89 days old
- `21:18:04`    source funds_doc: used True, 10.89 days old
- `21:18:04`    source etf: used True, 0.38 days old
- `21:18:04`    source etf_doc: used True, 0.38 days old
- `21:18:04`    source own: used True, 0.99 days old
- `21:18:04`    source own_doc: used True, 0.99 days old
- `21:18:04`    source dp: used True, 3.75 days old
- `21:18:04`    source dp_doc: used True, 1.75 days old
- `21:18:04`    source flows: used True, 0.54 days old
- `21:18:04`    source cot: used True, 0.96 days old
- `21:18:04`    source ftd: used True, 0.3 days old
- `21:18:04`    source congress: used True, 0.24 days old
- `21:18:04`    source etf_funds: used True, 0.38 days old
- `21:18:04`    source cx: used True, 0.97 days old
- `21:18:04`    source ccot: used True, 0.97 days old
- `21:18:04`    source cbasis: used True, 0.79 days old
- `21:18:04`    source copts: used True, 0.54 days old
- `21:18:04`    source stable: used True, 0.3 days old
- `21:18:04`    source lev: used True, 0.22 days old
- `21:18:04`    source funding: used False, 93.69 days old (older than 7 days)
- `21:18:04`    leverage {"cycle": {"score": 53.4, "phase": "COOLING", "change": -4.4, "layers_live": 3, "method": "Composite of clamped z-scores, weights renormalized over live layers (retail .30 / NFCI .25 / HF .15 / lev-ETF .15 / crypto .15); phase = level x momentum quadrant + FINRA forced-deleveraging override"}, "margin_debt": {"latest_b": 1360.7, "month": "2026-11", "yoy_pct": 12.1, "m6_pct": -3.9, "pct_of_market_cap": 2.03, "status": "NORMAL", "provisional": true, "history": [{"date": "2025-05-01", "b": 921.0}, {"date": "2025-06-01", "b": 1008.0}, {"date": "2025-07-01", "b": 1022.5}, {"date": "2025-08-01", "b": 1059.7}, {"date": "2025-09-01", "b": 1126.5}, {"date": "2025-10-01", "b": 1183.7}, {"date": "2025-11-01", "b": 1214.3}, {"date": "2025-12-01", "b": 1225.6}, {"date": "2026-01-01", "b": 1279.0}, {"date": "2026-02-01", "b": 1253.2}, {"date": "2026-03-01", "b": 1220.9}, {"date": "2026-04-01", "b": 1304.3}, {"date": "2026-05-01", "b": 1415.6}, {"date": "2026-06-01", "b": 1502.1}, {"date": "2026-07-01", "b": 1417.2}, {"date": "2026-08-01", "b": 1453.8}, {"date": "2026-09-01", "b": 1480.1}, {"date": "2026-10-01", "b": 1448.4}, {"date": "2026-11-01", "b": 1360.7}]}, "treasury_shorts_usd": 801019800
- `21:18:04`    ETFs {"etfs": 4228, "over_250m": 1811, "by_verdict": {"STRONG BUYING": 324, "BUYING": 412, "MIXED": 589, "SELLING": 327, "STRONG SELLING": 159}, "buying_share_pct": 40.6, "selling_share_pct": 27.1, "w5": 40656524406.0, "w20": 163680054096.0, "aum": 15818665732070.0, "flows_as_of": "2026-12-11"}
- `21:18:04` ✅ the dry run is sound: 4097 stocks, 4228 ETF files, 50 markets scored, leverage cycle 53.4, margin debt $1360.7B
- `21:18:45` real run 42 s; function error None; answer {"statusCode": 200, "key": "data/smart-money-footprints.json", "as_of": "2026-12-10", "stocks": 4097, "etfs": 4228, "signals": 0, "asset_signals": 12, "bytes": 147644, "stock_files": 8325}
- `21:18:45` ✅ the real run published 4097 stocks and 4228 ETFs; 0 stock signals and 12 asset signals logged
## D. the public files

- `21:18:46` ✅ published: main doc 1.1.0 with an assets block; 57 markets; 4228 ETFs in the table; GLD -14.7 MIXED
- `21:18:46`    Gold: -6.6 MIXED; positioning managed money long 92,294 contracts net, +0.4% of open interest in 4 weeks, 3-year percentile 35 (week of 2026-12-01); flows its ETFs took -$948.3M over 20 sessions (-0.41% of $230.2B), +$367.5M over 5; tape tape read -72 across 14 of its ETFs by size (0 under accumulation, 13 under distribution); inst13f 13F managers net bought $5.2B of 16 of its ETFs over the quarter (+4.8% of their 
- `21:18:46`    Silver: -59.5 STRONG SELLING; positioning managed money short 1,137 contracts net, -4.5% of open interest in 4 weeks, 3-year percentile 3 (week of 2026-12-01); flows its ETFs took -$298.7M over 20 sessions (-1.15% of $25.9B), -$170.5M over 5; tape tape read -88 across 3 of its ETFs by size (0 under accumulation, 3 under distribution); inst13f 13F managers net bought $174.8M of 5 of its ETFs over the quarter (+2.0% of their hol
- `21:18:46`    Platinum: -54.1 STRONG SELLING; positioning managed money short 6,011 contracts net, -4.1% of open interest in 4 weeks, 3-year percentile 9 (week of 2026-12-01); flows its ETFs took -$47.4M over 20 sessions (-2.74% of $1.7B), -$25.7M over 5; tape tape read -43 across 2 of its ETFs by size (0 under accumulation, 1 under distribution); inst13f 13F managers net bought $24.4M of 2 of its ETFs over the quarter (+4.7% of their holding
- `21:18:46`    Copper: -88.2 STRONG SELLING; positioning managed money long 18,341 contracts net, -4.3% of open interest in 4 weeks, 3-year percentile 19 (week of 2026-12-01); flows its ETFs took -$57.5M over 20 sessions (-11.64% of $493.8M), -$3.3M over 5; tape tape read -78 across 1 of its ETFs by size (0 under accumulation, 1 under distribution); inst13f 13F managers net sold $28.7M of 1 of its ETFs over the quarter (-14.6% of their holdi
- `21:18:46`    Crude oil: -53.3 STRONG SELLING; positioning managed money long 11,962 contracts net, -0.5% of open interest in 4 weeks, 3-year percentile 8 (week of 2026-12-01); flows its ETFs took -$386.4M over 20 sessions (-13.14% of $2.9B), -$102.0M over 5; tape tape read -4 across 6 of its ETFs by size (1 under accumulation, 1 under distribution); inst13f 13F managers net sold $994.0M of 6 of its ETFs over the quarter (-48.1% of their holdi
- `21:18:46`    Bitcoin: -40.8 STRONG SELLING; positioning asset managers long 963 net (-7.8% of open interest in 4 weeks); hedge funds short 868 net (+9.5% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took -$5.3B over 20 sessions (-9.26% of $57.2B), -$420.5M over 5; tape tape read -81 across 14 of its ETFs by size (0 under accumulation, 14 under distribution); inst13f 13F managers net bought $4.8B of 31 of its ETFs over t
- `21:18:46`    Ether: -31.8 SELLING; positioning asset managers short 1,905 net (-0.8% of open interest in 4 weeks); hedge funds short 1,252 net (+10.4% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took -$1.2B over 20 sessions (-16.08% of $7.3B), -$237.8M over 5; tape tape read -64 across 10 of its ETFs by size (0 under accumulation, 10 under distribution); inst13f 13F managers net bought $935.5M of 11 of its ETF
- `21:18:46`    S&P 500: -10.3 MIXED; positioning asset managers long 931,356 net (-2.2% of open interest in 4 weeks); hedge funds short 248,360 net (+6.9% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took +$30.7B over 20 sessions (+1.09% of $2.8T), -$7.7B over 5; tape tape read -49 across 17 of its ETFs by size (1 under accumulation, 11 under distribution); inst13f 13F managers net sold $42.5B of 34 of its ETFs o
- `21:18:46`    Nasdaq 100: 16.9 BUYING; positioning asset managers long 82,414 net (+1.5% of open interest in 4 weeks); hedge funds short 18,061 net (-9.2% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took +$12.9B over 20 sessions (+2.32% of $554.2B), +$5.6B over 5; tape tape read -62 across 10 of its ETFs by size (4 under accumulation, 4 under distribution); inst13f 13F managers net bought $5.5B of 25 of its ETFs o
- `21:18:46`    Long Treasuries (30-year): 26.3 BUYING; positioning asset managers long 328,140 net (-4.1% of open interest in 4 weeks); hedge funds short 102,561 net (+3.2% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took +$2.6B over 20 sessions (+3.78% of $68.4B), -$327.9M over 5; tape tape read +35 across 7 of its ETFs by size (3 under accumulation, 2 under distribution); inst13f 13F managers net bought $8.2B of 9 of its ETFs o
- `21:18:46`    Treasury bills and cash: 79.5 STRONG BUYING; positioning asset managers long 319,157 net (+3.4% of open interest in 4 weeks); hedge funds short 2,452,730 net (+1.7% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took +$11.3B over 20 sessions (+4.77% of $236.6B), +$3.9B over 5; tape tape read +78 across 12 of its ETFs by size (11 under accumulation, 0 under distribution); inst13f 13F managers net bought $10.2B of 15 of its 
- `21:18:46`    US dollar: 30.3 BUYING; positioning asset managers long 19,554 net (+2.9% of open interest in 4 weeks); hedge funds short 1,546 net (-9.7% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took +$116.7M over 20 sessions (+12.54% of $930.6M), +$49.3M over 5; tape tape read +70 across 2 of its ETFs by size (2 under accumulation, 0 under distribution); inst13f 13F managers net sold $18.0M of 2 of its ETFs ov
- `21:18:46`    Volatility (VIX): 46.9 STRONG BUYING; positioning asset managers long 56,238 net (+27.2% of open interest in 4 weeks); hedge funds short 35,622 net (-2.7% of open interest in 4 weeks) (week of 2026-12-01); flows its ETFs took +$4.1M over 20 sessions (+4.28% of $94.7M), -$699.4K over 5; tape tape read +45 across 2 of its ETFs by size (2 under accumulation, 0 under distribution); inst13f 13F managers net bought $15.4M of 2 of its ETFs o
- `21:18:46`    classes: Gold, silver and metals -44.1, Energy -12.8, Farm goods -47.5, Broad commodities -16.9, Crypto -40.6, Stock indexes 4.1, Bonds and rates 13.7, Currencies -13.9, Volatility 46.9, Real estate 26.9
- `21:18:46`    ETF summary: {"etfs": 4228, "over_250m": 1811, "by_verdict": {"STRONG BUYING": 324, "BUYING": 412, "MIXED": 589, "SELLING": 327, "STRONG SELLING": 159}, "buying_share_pct": 40.6, "selling_share_pct": 27.1, "w5": 40656524406.0, "w20": 163680054096.0, "aum": 15818665732070.0, "flows_as_of": "2026-12-11"}
- `21:18:46`    flows: {"boards": {"in_5d": [{"t": "VOO", "n": "Vanguard S&P 500 ETF", "cls": "Equity", "focus": "Large Cap", "aum": 1072498226302, "w5": 17182615195, "w20": 51278894228, "p20": 4.781, "lev": null, "bear": null}, {"t": "QQQ", "n": "Invesco QQQ", "cls": "Equity", "focus": "Large Cap", "aum": <account>, "w5": 4486095640, "w20": 7138842940, "p20": 1.616, "lev": null, "bear": null}, {"t": "IWR", "n": "iShares Russell Mid-Cap ETF", "cls": "Equity", "focus": "Mid Cap", "aum": 59610291636, "w5": 3096495467, "w20": 3250950050, "p20": 5.454, "lev": null, "bear": null}, {"t": "SGOV", "n": "iShares 0-3 Month Treasury Bond ETF", "cls": "Fixed Income", "focus": "Treasury", "aum": <account>, "w5": 2512012235, "w20": 7200604121, "p20": 5.803, "lev": null, "bear": null}, {"t": "VTI", "n": "Vanguard Total Stock M
- `21:18:46`    leverage: cycle {"score": 53.4, "phase": "COOLING", "change": -4.4, "layers_live": 3, "method": "Composite of clamped z-scores, weights renormalized over live layers (retail .30 / NFCI .25 / HF .15 / lev-ETF .15 / crypto .15); phase = level x momentum quadrant + FINRA forced-deleveraging override"}; margin debt {"latest_b": 1360.7, "month": "2026-11", "yoy_pct": 12.1, "m6_pct": -3.9, "pct_of_market_cap": 2.03, "status": "NORMAL", "provisional": true}; treasury shorts 801019800000.0; stale [{'what': 'Crypto perpetual funding (OKX)', 'age_days': 93.7}]
- `21:18:46`    board buying: VBIL, WCPB, BRIE, CSPF, CGGE, UTHY, VPL, INMU, IBTI, IBTH
- `21:18:46`    board selling: NLR, SHLD, IEZ, OSEA, CQQQ, FXZ, REMX, EWW, EMB, IDEF
- `21:18:46` ✅ a stranger can read data/smart-money-footprints.json: 200
- `21:18:47` ✅ a stranger can read data/smart-money-footprints/assets.json: 200
- `21:18:47` ✅ a stranger can read data/smart-money-footprints/etfs.json: 200
- `21:18:47` ✅ a stranger can read data/smart-money-footprints/t/GLD.json: 200
- `21:18:47` ✅ a stranger can read data/smart-money-footprints/t/IBIT.json: 200
- `21:18:47` ✅ a stranger can read data/smart-money-footprints/history.json: 200
## E. the bucket's engine list

- `21:18:50` ✅ the bucket's engine list now carries the footprints' new description (previous copy backed up)
## Verdict

- `21:18:50` ✅ every-asset smart money footprints are live
