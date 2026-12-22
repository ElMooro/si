- `16:53:54` ✅ justhodl-crypto-venues "1.0.0" is deployed
- `16:53:56` ✅ justhodl-crypto-history-bank "1.1.0" is deployed
**Status:** success  
**Duration:** 106.8s  
**Finished:** 2026-12-22T16:55:32+00:00  

## Data

| problems |
|---|
| 0 |

## Log
- `16:53:57` ✅ justhodl-alts-vs-btc "1.0.1" is deployed
- `16:53:59` config/schedule-manifest.json: added ['justhodl-alts-vs-btc-daily', 'justhodl-crypto-venues-daily']
- `16:54:01` ✅ justhodl-alts-vs-btc-daily ENABLED cron(10 23 * * ? *)
- `16:54:01` ✅ justhodl-crypto-venues-daily ENABLED cron(20 22 * * ? *)
- `16:54:36` ✅ justhodl-crypto-venues wrote data/crypto-venues.json
- `16:54:36` {"totals": {"spot": 13761000000.0, "perp": 67217000000.0, "oi": 45521000000.0, "venues": 11.0, "fund": 3.9993}, "errors": {}, "liq_day": "2026-12-21", "binance_futures_day": "2026-12-21", "seconds": 26.2}
- `16:54:36` {"v": "Binance", "spot_markets": 1363, "spot": 5362000000.0, "perp_markets": 71, "perp": 22820000000.0, "oi": 12545000000.0, "left_out": 1652}
- `16:54:36` {"v": "Coinbase", "spot_markets": 470, "spot": 1088700000.0, "perp_markets": 0, "perp": 0.0, "oi": 0.0, "left_out": 30}
- `16:54:36` {"v": "OKX", "spot_markets": 984, "spot": 1223400000.0, "perp_markets": 367, "perp": 16820000000.0, "oi": 4823700000.0, "left_out": 491}
- `16:54:36` {"v": "Kraken", "spot_markets": 1160, "spot": 1137200000.0, "perp_markets": 176, "perp": 692020000.0, "oi": 299910000.0, "left_out": 124}
- `16:54:36` {"v": "Bitstamp", "spot_markets": 240, "spot": 231860000.0, "perp_markets": 0, "perp": 0.0, "oi": 0.0, "left_out": 14}
- `16:54:36` {"v": "Bitfinex", "spot_markets": 125, "spot": 142080000.0, "perp_markets": 58, "perp": 46769000.0, "oi": 590590000.0, "left_out": 107}
- `16:54:36` {"v": "Bitget", "spot_markets": 533, "spot": 1132900000.0, "perp_markets": 523, "perp": 5177200000.0, "oi": 4805900000.0, "left_out": 3519}
- `16:54:36` {"v": "Gate", "spot_markets": 1379, "spot": 1471900000.0, "perp_markets": 581, "perp": 9543400000.0, "oi": 8699200000.0, "left_out": 765}
- `16:54:36` {"v": "MEXC", "spot_markets": 1348, "spot": 733850000.0, "perp_markets": 534, "perp": 6562600000.0, "oi": 6595100000.0, "left_out": 793}
- `16:54:36` {"v": "KuCoin", "spot_markets": 875, "spot": 1237400000.0, "perp_markets": 544, "perp": 1614100000.0, "oi": 1422700000.0, "left_out": 271}
- `16:54:36` {"v": "Hyperliquid", "spot_markets": 0, "spot": 0.0, "perp_markets": 175, "perp": 3940400000.0, "oi": 5739300000.0, "left_out": 2}
- `16:54:36` ✅ 11 venues, 1981 coins, bitcoin and ether first
- `16:54:36` ✅ no exchange shows an impossible spot volume
- `16:55:10` ✅ justhodl-crypto-history-bank wrote data/dex-by-chain.json
- `16:55:10` [{"chain": "Ethereum", "d1": 946439931, "d7": 8463642455, "d30": 45358231568, "p30": 56323744378, "y30": 53690006249, "from": "2018-11-02"}, {"chain": "Solana", "d1": 956141675, "d7": 6986942071, "d30": 36939830505, "p30": 49469769535, "y30": 113981715915, "from": "2021-10-02"}, {"chain": "Base", "d1": 914342171, "d7": 6886143604, "d30": 32069734225, "p30": 31951845016, "y30": 28331824234, "from": "2023-07-31"}, {"chain": "BSC", "d1": 690460354, "d7": 4998776415, "d30": 23635065816, "p30": 28592673692, "y30": 59031665222, "from": "2020-09-19"}, {"chain": "Robinhood Chain", "d1": 271742224, "d7": 1647561041, "d30": 11511930471, "p30": 18326390097, "y30": null, "from": "2026-06-10"}, {"chain": "Hyperliquid L1", "d1": 174207668, "d7": 1428330790, "d30": 8770503531, "p30": 8835782555, "y30": 10897524989, "from": "2024-09-19"}, {"chain": "Near", "d1": 91690039, "d7": 963735417, "d30": 5154305781, "p30": 4365305958, "y30": 2713619909, "from": "2021-08-22"}, {"chain": "Arbitrum", "d1": 123604778, "d7": 930888667, "d30": 4853450186, "p30": 6089155712, "y30": 15931807155, "from": "2021-08-31"}]
- `16:55:10` ✅ 120 blockchains, 30-day DEX volume $195.0B
- `16:55:10` ✅ justhodl-alts-vs-btc wrote data/alts-vs-btc.json
- `16:55:10` {"coins": 1000, "coins_in_history": 1991, "listing_days": 365, "basket_by_year": {"2017": 15, "2018": 49, "2019": 71, "2020": 76, "2021": 87, "2022": 86, "2023": 89, "2024": 88, "2025": 71, "2026": 78}, "notes": ["coins: 1717 listed by CoinMarketCap in the past year (700 joined to Coin Metrics, 618 market values scaled), 274 older ones from Coin Metrics alone", "left out as copies by their price: AETHWETH, slisBNBx, vBNB, BTC.b, asBNB, INF, vETH, BIM, OHO, sSOL, VAM, vBTC, CMC20, APES, PEANUT, DUCKY, BGSOL; listing values nobody trades at: $MICRO, AETHWETH, BBTC, BTCT, FBTC, FTN, GROW, IOT, MAX, RISE, UZDT, bUSD0, syrupUSDC, syrupUSDT, vBTC"], "seconds": {"listings": 1.2, "coins": 21.7, "breadth": 27.7, "dominance": 30.1, "macro": 35.5, "all": 37.2}}
- `16:55:10` ✅ 1000 coins, 96 series: 60 of the 100 largest altcoins beat bitcoin over the past year and the middle coin is +8% against it; over 30 days 88 beat it.
- `16:55:31` ✅ board.json written
- `16:55:31` ✅ history.json written
- `16:55:31` ✅ ratios.json written
- `16:55:31` ✅ series.json.gz written, 96
- `16:55:32` ✅ cryptocap.json.gz written, 5
