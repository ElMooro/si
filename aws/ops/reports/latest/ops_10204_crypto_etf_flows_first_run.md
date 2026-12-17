## 1. deploy

**Status:** success  
**Duration:** 612.1s  
**Finished:** 2026-12-17T21:08:08+00:00  

## Data

| diag | generated | history_n | version |
|---|---|---|---|
| None | 2026-12-17T21:08:00Z | 752 | 2.0.0 |

## Log
- `21:07:59` deployed 2026-12-17T21:07:47.000+0000, 512 MB, 300 s
- `21:07:59` ✅ 2.0.0 is deployed
- `21:07:59` ✅ async runs are not retried
## 2. run

- `21:08:07` answer: {"statusCode": 200, "body": "{\"btc_etf_regime\": \"STRONG OUTFLOW\", \"btc_30d_usd\": -7319200000, \"btc_source\": \"farside\", \"eth_etf_regime\": \"STRONG OUTFLOW\", \"history_n\": 752, \"diag\": []}"}
- `21:08:07` ✅ the run ended without an error
- `21:08:07` interpretation: Spot BTC funds STRONG OUTFLOW ($-7.3B over 30 trading days, $49.2B since launch); ETH funds STRONG OUTFLOW ($-1.6B/30d).
- `21:08:07` ✅ document version 2.0.0
- `21:08:07` ✅ BTC from Farside this run
- `21:08:07` ✅ BTC first day 2024-01-11 (want 2024-01-11)
- `21:08:07` ✅ BTC funds: 12
- `21:08:07` ✅ BTC fund sums match Farside's daily totals: {'days_checked': 736, 'days_off': 0}
- `21:08:07` ✅ btc has flow_today_usd
- `21:08:07` ✅ btc has cum_5d_usd
- `21:08:07` ✅ btc has cum_30d_usd
- `21:08:07` ✅ btc has cum_30d_pctile
- `21:08:07` ✅ btc has regime
- `21:08:07` ✅ btc has aum_total_usd
- `21:08:07` ✅ btc has top_inflow
- `21:08:07` ✅ btc has top_outflow
- `21:08:07` ✅ btc has last_date
- `21:08:07` ✅ btc has event_study
- `21:08:07` BTC: last day 2026-12-16, day -281.6M, 5d -1.06B, 30d -7.32B (1th pct, STRONG OUTFLOW), YTD -7.38B, since launch 49.21B, AUM 53.06B, run {'days': 5, 'direction': 'outflow'}, year-ago 30d -3716100000, event study {"fwd10d": {"inflow_mean": 1.0, "outflow_mean": -2.5, "edge_pp": 3.5, "n_in": 193, "n_out": 212}, "fwd20d": {"inflow_mean": 3.8, "outflow_mean": -3.9, "edge_pp": 7.7, "n_in": 193, "n_out": 206}, "hypothesis": "heavy ETF inflow weeks > heavy outflow weeks on forward BTC price", "verdict": "CONFIRMED"

| fund | name | 1d | 1w | 1m | 3m | YTD | since launch | assets | first |
|---|---|---|---|---|---|---|---|---|---|
| IBIT | iShares Bitcoin Trust ETF | -120.8M | -450.4M | -4.69B | -4.44B | -2.52B | 59.57B | 30.80B | 2024-01-11 |
| GBTC | Grayscale Bitcoin Trust ETF | -22.9M | -102.2M | -263.6M | -602.2M | -3.19B | -28.45B | 5.16B | 2024-01-11 |
| FBTC | Fidelity Wise Origin Bitcoin Fund | -137.9M | -527.3M | -203.7M | -111.9M | -2.18B | 9.95B | 9.81B | 2024-01-11 |
| BTC | Grayscale Bitcoin Mini Trust ETF | 0.0M | 37.2M | -90.4M | -142.3M | 867.9M | 2.78B | 2.66B | 2024-07-31 |
| BITB | Bitwise Bitcoin ETF Trust | 0.0M | -12.0M | -169.8M | -271.8M | -286.1M | 1.83B | 1.53B | 2024-01-11 |
| HODL | VanEck Bitcoin ETF | 0.0M | -2.4M | -14.0M | -43.8M | -121.7M | 964.5M | 613.7M | 2024-01-11 |
| MSBT | Morgan Stanley Bitcoin Trust ETF | 0.0M | -13.3M | 17.6M | 311.7M | 884.2M | 884.2M | 510.1M | 2026-04-08 |
| TBIT | 21Shares Bitcoin ETF | 0.0M | -4.2M | -85.9M | -251.9M | -807.0M | 832.0M | 1.19B | 2024-01-11 |
| BRRR | CoinShares Bitcoin ETF | 0.0M | 4.7M | 1.1M | 1.1M | 30.0M | 330.3M | 252.1M | 2024-01-11 |
| EZBC | Franklin Bitcoin ETF | 0.0M | 5.5M | 7.7M | -12.1M | -20.3M | 306.4M | 236.2M | 2024-01-11 |
| BTCO | Invesco Galaxy Bitcoin ETF | 0.0M | 0.0M | 0.0M | -10.8M | -72.3M | 133.0M | 216.6M | 2024-01-11 |
| BTCW | WisdomTree Bitcoin Fund | 0.0M | 0.8M | 1.1M | -6.7M | 31.2M | 75.2M | 92.0M | 2024-01-11 |

- `21:08:07` ✅ ETH from Farside this run
- `21:08:07` ✅ ETH first day 2024-07-23 (want 2024-07-23)
- `21:08:07` ✅ ETH funds: 11
- `21:08:07` ✅ ETH fund sums match Farside's daily totals: {'days_checked': 604, 'days_off': 0}
- `21:08:07` ✅ eth has flow_today_usd
- `21:08:07` ✅ eth has cum_5d_usd
- `21:08:07` ✅ eth has cum_30d_usd
- `21:08:07` ✅ eth has cum_30d_pctile
- `21:08:07` ✅ eth has regime
- `21:08:07` ✅ eth has aum_total_usd
- `21:08:07` ✅ eth has top_inflow
- `21:08:07` ✅ eth has top_outflow
- `21:08:07` ✅ eth has last_date
- `21:08:07` ✅ eth has event_study
- `21:08:07` ETH: last day 2026-12-16, day -12.0M, 5d -28.4M, 30d -1.56B (8th pct, STRONG OUTFLOW), YTD -1.82B, since launch 10.53B, AUM 7.04B, run {'days': 1, 'direction': 'outflow'}, year-ago 30d -1593200000, event study {"fwd10d": {"inflow_mean": 1.3, "outflow_mean": -4.0, "edge_pp": 5.3, "n_in": 193, "n_out": 160}, "fwd20d": {"inflow_mean": 3.9, "outflow_mean": -7.9, "edge_pp": 11.8, "n_in": 193, "n_out": 156}, "hypothesis": "heavy ETF inflow weeks > heavy outflow weeks on forward ETH price", "verdict": "CONFIRMED

| fund | name | 1d | 1w | 1m | 3m | YTD | since launch | assets | first |
|---|---|---|---|---|---|---|---|---|---|
| ETHA | iShares Ethereum Trust ETF | 0.0M | 143.3M | -498.4M | -2.13B | -1.85B | 10.71B | 3.40B | 2024-07-23 |
| ETHE | Grayscale Ethereum Staking ETF | -10.8M | -32.9M | -11.7M | -113.9M | -497.6M | -5.55B | 916.0M | 2024-07-23 |
| FETH | Fidelity Ethereum Fund | 0.0M | -103.6M | -202.2M | -1.0M | -426.9M | 2.23B | 963.2M | 2024-07-23 |
| ETH | Grayscale Ethereum Mini Trust ETF | -1.2M | -21.4M | -146.3M | -123.7M | 320.8M | 1.81B | 1.09B | 2024-07-23 |
| ETHB | iShares Staked Ethereum Trust ETF | 0.0M | -9.6M | -140.9M | -218.6M | 619.1M | 619.1M | 400.5M | 2026-03-12 |
| ETHW | Bitwise Ethereum ETF | 0.0M | -2.7M | -1.9M | -6.1M | -8.3M | 386.7M | 148.3M | 2024-07-23 |
| ETHV | VanEck Ethereum ETF | 0.0M | -1.0M | -1.6M | -10.3M | -23.8M | 148.8M | 57.7M | 2024-07-23 |
| EZET | Franklin Ethereum ETF | 0.0M | 0.0M | 0.0M | -3.9M | 1.2M | 63.9M | 26.6M | 2024-07-23 |
| MSSE | Morgan Stanley Ethereum Trust | 0.0M | 0.0M | -8.1M | 3.3M | 41.1M | 41.1M | 24.6M | 2026-07-28 |
| TETH | 21Shares Ethereum ETF | 0.0M | -0.5M | -4.4M | -3.2M | 7.1M | 30.5M | 10.3M | 2024-07-23 |
| QETH | Invesco Galaxy Ethereum ETF | 0.0M | 0.0M | 0.3M | -0.4M | 2.9M | 25.2M | 12.1M | 2024-07-23 |

- `21:08:07` ✅ history file: 752 days from 2024-01-11
- `21:08:07` ✅ history rows keep the 1.0 fields
## 3. served

- `21:08:08` ✅ justhodl.ai serves 2.0.0 (2026-12-17T21:08:00Z)
