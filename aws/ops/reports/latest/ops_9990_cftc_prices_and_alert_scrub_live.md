# ops 9990 - futures prices from Yahoo, keys out of fleet alerts

**Status:** success  
**Duration:** 16.4s  
**Finished:** 2026-12-22T09:50:02+00:00  

## Data

| function_error | markets | positioning_score | smart_money | source | summary |
|---|---|---|---|---|---|
| None | 11 |  |  | Yahoo Finance (daily bars) |  |
|  |  | 24.1 | DISTRIBUTING |  | Market Positioning: 24.1/100 | Risk Appetite: 60.0/100 | Smart Money: DISTRIBUTING | Crisis: 20/100 (LOW) | Extremes: 7/29 | Reversals: 1 |

## Log
- `09:49:52` ✅ cftc-futures-positioning-agent code in place, 1330441 bytes, modified 2026-12-22T09:49:47.000+0000
- `09:49:58` ✅ justhodl-fleet-error-monitor code in place, 1330105 bytes, modified 2026-12-22T09:49:53.000+0000
## live proof: futures prices

- `09:50:00` ES ^GSPC close 7349.16015625 on 2026-12-21 (0.05)
- `09:50:00` NQ ^NDX close 27897.919921875 on 2026-12-21 (-0.07)
- `09:50:00` CL CL=F close 82.44999694824219 on 2026-12-22 (0.81)
- `09:50:00` GC GC=F close 3604.800048828125 on 2026-12-22 (-0.85)
- `09:50:00` SI SI=F close 41.435001373291016 on 2026-12-22 (-1.96)
- `09:50:00` NG NG=F close 3.611999988555908 on 2026-12-22 (3.38)
- `09:50:00` 6E EURUSD=X close 1.0715816020965576 on 2026-12-22 (0.08)
- `09:50:00` 6J JPY=X close 161.48699951171875 on 2026-12-22 (-0.1)
- `09:50:00` 6B GBPUSD=X close 1.2778409719467163 on 2026-12-22 (0.04)
- `09:50:00` BTC BTC-USD close 45301.73828125 on 2026-12-22 (0.71)
- `09:50:00` ETH ETH-USD close 1461.4599609375 on 2026-12-22 (-1.63)
- `09:50:00` log tail: 0 warnings/errors, raw key parameters 0
## live proof: signals route

- `09:50:02` ✅ futures prices back: 11 of 11 markets from Yahoo
