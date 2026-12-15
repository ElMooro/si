## 1. data proxy /yf-ohlc, symbols that were stale

**Status:** failure  
**Duration:** 79.3s  
**Finished:** 2026-12-15T21:14:17+00:00  

## Error

```
SystemExit: 1
```

## Data

| failures | wanted_last_day_at_least | worker_serves_tail |
|---|---|---|
|  | 2026-12-14 | True |
| ['main chart EURUSD ends None', 'main chart FX:EURUSD ends None', 'main chart COMEX:GC1! ends None'] |  |  |

## Log
- `21:12:59` EURUSD=X   {"n": 6097, "last": "2026-12-15", "close": 1.0773539543151855, "source": "warehouse+yahoo", "warehouse_key": "data/warm/tv-bars/universe/FX__EURUSD.json.gz", "tail_source": "yahoo", "tail_added": 52, "tail_from": "2026-10-03", "tail_match": {"shared_days": 30, "median_distance": 0}, "tail_policy": "Days after the bank's last bar come from Yahoo's daily bars for the same symbol, only when Yahoo matches the banked closes (median gap on the newest 30 shared days within 0.5% for a currency pair, 1% for a future or index). Banked bars are never changed."}
- `21:13:00` GC=F       {"n": 12180, "last": "2026-12-15", "close": 3727.5, "source": "warehouse+yahoo", "warehouse_key": "data/series-cache/2b/2b42ad9eac6efc97def30dd6c184303f2e1b8678.json", "tail_source": "yahoo", "tail_added": 2, "tail_from": "2026-12-12", "tail_match": {"shared_days": 30, "median_distance": 0.0045683188030549715}, "tail_policy": "Days after the bank's last bar come from Yahoo's daily bars for the same symbol, only when Yahoo matches the banked closes (median gap on the newest 30 shared days within 0.5% for a currency pair, 1% for a future or index). Banked bars are never changed."}
- `21:13:01` ^VIX       {"n": 9310, "last": "2026-12-15", "close": 25.290000915527344, "source": "warehouse+yahoo", "warehouse_key": "data/warm/tv-bars/universe/TVC__VIX.json.gz", "tail_source": "yahoo", "tail_added": 72, "tail_from": "2026-09-05", "tail_match": {"shared_days": 30, "median_distance": 0}, "tail_policy": "Days after the bank's last bar come from Yahoo's daily bars for the same symbol, only when Yahoo matches the banked closes (median gap on the newest 30 shared days within 0.5% for a currency pair, 1% for a future or index). Banked bars are never changed."}
## 2. symbols that were already current, unchanged

- `21:13:02` USDJPY=X   {"n": 12291, "last": "2026-12-15", "close": 161.77200317382812, "source": "warehouse+yahoo", "warehouse_key": "data/series-cache/0c/0c7a99ae985582a54b1104775c6779b5c13410c7.json", "tail_source": "yahoo", "tail_added": 2, "tail_from": "2026-12-12", "tail_match": {"shared_days": 30, "median_distance": 0.0017266195670295748}, "tail_policy": "Days after the bank's last bar come from Yahoo's daily bars for the same symbol, only when Yahoo matches the banked closes (median gap on the newest 30 shared days within 0.5% for a currency pair, 1% for a future or index). Banked bars are never changed."}
- `21:13:02` ⚠ USDJPY=X got a tail though it was current
- `21:13:03` AUDUSD=X   {"n": 12250, "last": "2026-12-15", "close": 0.6438320875167847, "source": "warehouse+yahoo", "warehouse_key": "data/series-cache/cb/cb3ef8714337916c6158f42ba73f6e7de5696b93.json", "tail_source": "yahoo", "tail_added": 2, "tail_from": "2026-12-14", "tail_match": {"shared_days": 30, "median_distance": 0.004522833886008715}, "tail_policy": "Days after the bank's last bar come from Yahoo's daily bars for the same symbol, only when Yahoo matches the banked closes (median gap on the newest 30 shared days within 0.5% for a currency pair, 1% for a future or index). Banked bars are never changed."}
- `21:13:03` ⚠ AUDUSD=X got a tail though it was current
- `21:13:04` DX-Y.NYB   {"n": 12111, "last": "2026-12-15", "close": 105.4, "source": "warehouse", "warehouse_key": "data/series-cache/7f/7f5329849a69051b9ecce0473c0b4ec9164e9b81.json"}
- `21:13:05` SPY        {"n": 8528, "last": "2026-12-15", "close": 688.69, "source": "warehouse", "warehouse_key": "data/warm/tv-bars/universe/US__SPY.json.gz"}
- `21:13:05` installing playwright
## 3. main chart (window.jhKlines)

- `21:13:35` main EURUSD       {"n": 0, "first": null, "last": null, "candles": false, "ms": 13398}
- `21:13:36` main EURUSD=X     {"n": 6066, "first": "2003-12-01", "last": "2026-12-15", "candles": true, "ms": 228}
- `21:13:36` main FX:EURUSD    {"n": 0, "first": null, "last": null, "candles": false, "ms": 656}
- `21:13:37` main GC=F         {"n": 12180, "first": "1980-01-02", "last": "2026-12-15", "candles": true, "ms": 911}
- `21:13:38` main COMEX:GC1!   {"n": 0, "first": null, "last": null, "candles": false, "ms": 668}
- `21:13:38` main TVC:GOLD     {"n": 12178, "first": "1980-01-02", "last": "2026-12-11", "candles": true, "ms": 439}
- `21:13:39` main VIX          {"n": 9187, "first": "1990-01-02", "last": "2026-12-15", "candles": true, "ms": 300}
- `21:13:39` main CL1!         {"n": 0, "first": null, "last": null, "candles": false, "ms": 466}
## 4. chart-pro

- `21:13:58` pro  FX:EURUSD    Candlestick 6066 bars 2003-12-01→2026-12-15 · opens ['2026-04-09', '2026-12-15']
- `21:14:01` pro  EURUSD       Candlestick 6066 bars 2003-12-01→2026-12-15 · opens ['2026-04-09', '2026-12-15']
- `21:14:04` pro  COMEX:GC1!   Candlestick 12180 bars 1980-01-02→2026-12-15 · opens ['2026-04-09', '2026-12-15']
- `21:14:06` pro  GC1!         Candlestick 12180 bars 1980-01-02→2026-12-15 · opens ['2026-04-09', '2026-12-15']
- `21:14:09` pro  TVC:GOLD     Candlestick 12178 bars 1980-01-02→2026-12-11 · opens ['2026-04-05', '2026-12-11']
- `21:14:12` pro  VIX          Candlestick 9187 bars 1990-01-02→2026-12-15 · opens ['2026-04-09', '2026-12-15']
- `21:14:17` pro  NYMEX:CL1!   Candlestick 6602 bars 2000-08-23→2026-12-15 · opens ['2026-04-09', '2026-12-15']
- `21:14:17` ✗ main chart EURUSD ends None; main chart FX:EURUSD ends None; main chart COMEX:GC1! ends None
