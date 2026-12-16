## 1. deploy and schedule

**Status:** failure  
**Duration:** 64.2s  
**Finished:** 2026-12-16T17:47:20+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8640_crypto_pressure_first_run.py", line 148, in main
    r.log("agg years: %s" % json.dumps(yrs[:3] + ["..."] + yrs[-3:])[:900])
                                       ~~~^^^^
KeyError: slice(None, 3, None)

```

## Log
- `17:46:16` deployed 2026-12-16T17:35:58.000+0000, 1024 MB, 900 s
- `17:46:16` ✅ the engine is deployed
- `17:46:17` ✅ schedule cron(40 0 * * ? *) ENABLED
- `17:46:18` ✅ bucket schedule manifest: added justhodl-crypto-pressure-daily (backup backups/crypto-pressure-20261216T174616Z/ in the private bucket)
## 2. first run

- `17:47:20` ✅ the engine wrote data/crypto-pressure.json
- `17:47:20` as of 2026-12-15, first day 2017-08-17, 150 coins, source [{'name': 'Binance spot market data', 'url': 'https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints', 'note': "Daily bars of every coin's USDT pair: dollars traded a
- `17:47:20` read: Altcoins (not BTC, ETH): net sold $6.6B over a year, net sold $541M over 30 days. Bitcoin: net sold $6.0B over a year, net sold $527M over 30 days. Ether: net sold $4.1B over a year, net sold $442M over 30 days.
- `17:47:20` agg: {"btc": {"net30": -526870549.0, "net365": -6012689961.0, "share30": 0.49546, "vol30": 58046539253, "net365_year_ago": -26199736874.0}, "eth": {"net30": -441681325.0, "net365": -4057325885.0, "share30": 0.4899, "vol30": 21858236721, "net365_year_ago": -9573839589.0}, "alt": {"net30": -541281972.0, "net365": -6613459448.0, "share30": 0.49475, "vol30": 51545571958, "net365_year_ago": -21690594129.0}}
- `17:47:20` notes: {"_universe": "526 USDT pairs traded, 150 followed"}
- `17:47:20` 30d bought: ["RWUSD", "SOL", "TRX", "DODO", "EDEN", "SKY"]
- `17:47:20` 30d sold: ["BTC", "ETH", "XRP", "SOXLB", "BNB", "NEAR"]
- `17:47:20` 30d flow_in: ["MMT", "EDEN", "MEME", "CKB", "SOXSB", "NVDAB"]
- `17:47:20` 30d flow_out: ["RE", "DASH", "MARSCOIN", "ARB", "QNT", "MUBARAK"]
