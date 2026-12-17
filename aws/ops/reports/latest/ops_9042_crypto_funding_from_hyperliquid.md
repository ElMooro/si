## 1. code

**Status:** success  
**Duration:** 15.9s  
**Finished:** 2026-12-17T07:50:29+00:00  

## Data

| btc_oi_chg_24h_pct | btc_px_chg_24h_pct | extreme_long | extreme_short | leverage_regime | median_ann_pct | oi_b | regime | signal | total_oi_chg_24h_pct | vw_ann_pct |
|---|---|---|---|---|---|---|---|---|---|---|
|  |  | 0 | 0 |  | 10.95 | 5.35 | BALANCED | Funding balanced across coins: no major positioning tilt |  | 10.24 |
| 7.2 | 1.1 |  |  | NEUTRAL |  |  |  |  | 6.8 |  |

## Log
- `07:50:25` ✅ justhodl-hyperliquid-perps code 1313622 bytes, timeout 120 s, modified 2026-12-17T07:50:20.000+0000
## 2. run

- `07:50:29` answer {"statusCode": 200, "body": "{\"total_oi_usd\": 5904071396, \"leverage_regime\": \"NEUTRAL\", \"btc_funding_ann\": 10.95, \"funding_file\": {\"status\": \"OK\", \"coins\": 16, \"regime\": \"BALANCED\", \"with_history\": 16, \"with_venues\": 15}}"}
- `07:50:29` ✅ run status 200 None
## 3. data/crypto-funding.json

- `07:50:29` ✅ fresh 2026-12-17T07:50:29.275254+00:00 from Hyperliquid api.hyperliquid.xyz/info (metaAndAssetCtxs + fundingHistory + predictedFundings), version 2.0.0
- `07:50:29` ✅ 16 coins: BTC, HYPE, ETH, SOL, ZEC, LIT, NEAR, XRP, VVV, LINK, BNB, ADA, DOGE, SUI, LTC, AVAX
- `07:50:29` ✅ 16 coins with a 20-day z-score
- `07:50:29` coins with Binance or Bybit rates: 15 (left out for unknown interval: 22)
- `07:50:29` BTC ann 10.95% z 0.64 oi $2.15B regime BALANCED venues {'Binance': 7.81, 'Hyperliquid': 10.95, 'Bybit': 8.44} days 19
- `07:50:29` HYPE ann 10.95% z 0.23 oi $1.22B regime BALANCED venues {'Hyperliquid': 10.95} days 19
- `07:50:29` ETH ann 10.95% z 0.68 oi $1.17B regime BALANCED venues {'Binance': 8.75, 'Hyperliquid': 10.95, 'Bybit': 8.76} days 19
- `07:50:29` SOL ann 10.95% z 0.87 oi $0.27B regime BALANCED venues {'Binance': 9.45, 'Hyperliquid': 10.95, 'Bybit': 5.45} days 19
- `07:50:29` ZEC ann 10.95% z 0.45 oi $0.18B regime BALANCED venues {'Binance': 10.95, 'Hyperliquid': 10.95, 'Bybit': 10.95} days 19
- `07:50:29` LIT ann -38.22% z -1.53 oi $0.07B regime HIGHLY_BEARISH_LEVERAGE venues {'Binance': 10.95, 'Hyperliquid': -38.54, 'Bybit': 10.95} days 19
- `07:50:29` NEAR ann 10.95% z 0.46 oi $0.06B regime BALANCED venues {'Binance': 10.95, 'Hyperliquid': 10.95, 'Bybit': 7.59} days 19
- `07:50:29` XRP ann 10.95% z 1.28 oi $0.06B regime BALANCED venues {'Binance': 5.84, 'Hyperliquid': 10.95, 'Bybit': -1.56} days 19
- `07:50:29` squeeze: [{"coin": "AVAX", "regime": "BALANCED", "z_score": 1.63, "annualized_pct": 10.95, "oi_usd_b": 0.01, "spot": 5.8795, "change_24h_pct": 4.27}, {"coin": "LIT", "regime": "HIGHLY_BEARISH_LEVERAGE", "z_score": -1.53, "annualized_pct": -38.22, "oi_usd_b": 0.07, "spot": 2.4562, "change_24h_pct": 12.21}, {"coin": "DOGE", "regime": "BALANCED", "z_score": 1.49, "annualized_pct": 10.95, "oi_usd_b": 0.02, "spot": 0.045524, "change_24h_pct": 2.34}, {"coin": "XRP", "regime": "BALANCED", "z_score": 1.28, "annualized_pct": 10.95, "oi_usd_b": 0.06, "spot": 0.7568, "change_24h_pct": 1.64}, {"coin": "LTC", "regi
## 4. data/hyperliquid-perps.json

- `07:50:29` ✅ version 1.1, funding_file {'status': 'OK', 'coins': 16, 'regime': 'BALANCED', 'with_history': 16, 'with_venues': 15}
