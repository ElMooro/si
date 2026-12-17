## 0. the site serves the new range row

**Status:** failure  
**Duration:** 368.3s  
**Finished:** 2026-12-17T21:57:05+00:00  

## Error

```
SystemExit: 1
```

## Data

| fails | live | page_errors |
|---|---|---|
|  | True |  |
|  |  | [] |
|  |  | [] |
| ['desktop SPY 10Y press: Page.click: Timeout 8000ms exceeded.', 'desktop SPY 20Y press: Page.click: Timeout 8000ms exceeded.', 'desktop SPY 30Y press: Page.click: Timeout 8000ms exceeded.', 'desktop COIN 10Y press: Page.click: Timeout 8000ms exceeded.', 'phone-390 SPY 10Y press: Page.tap: Timeout 8000ms exceeded.', 'phone-390 SPY 20Y press: Page.tap: Timeout 8000ms exceeded.', 'phone-390 SPY 30Y press: Page.tap: Timeout 8000ms exceeded.', 'phone-390 COIN 10Y press: Page.tap: Timeout 8000ms exceeded.'] |  |  |

## Log
- `21:55:28` installing playwright
## desktop

- `21:55:45` desktop SPY row: {"row": "Screen 1D 5D 1M 3M 6M YTD 1Y 5Y 10Y 20Y 30Y All", "qb": false, "foot": "none", "allTitle": "All history (8,527 bars), log when every close is positive. Shift+0", "on": "Screen", "span": 0.6, "first": 8367, "bars": 8527, "since": "1993-01-29", "overflow": 239}
- `21:56:15` desktop COIN row: {"row": "Screen 1D 5D 1M 3M 6M YTD 1Y 5Y 10Y 20Y 30Y All", "qb": false, "foot": "none", "allTitle": "All history (1,420 bars), log when every close is positive. Shift+0", "on": "Screen", "span": 0.8, "first": 1227, "bars": 1420, "since": "2021-04-14", "overflow": 239}
## phone-390

- `21:56:28` phone-390 SPY row: {"row": "Screen 1D 5D 1M 3M 6M YTD 1Y 5Y 10Y 20Y 30Y All", "qb": false, "foot": "none", "allTitle": "All history (8,527 bars), log when every close is positive. Shift+0", "on": "Screen", "span": 0.6, "first": 8367, "bars": 8527, "since": "1993-01-29", "overflow": 0}
- `21:56:57` phone-390 COIN row: {"row": "Screen 1D 5D 1M 3M 6M YTD 1Y 5Y 10Y 20Y 30Y All", "qb": false, "foot": "none", "allTitle": "All history (1,420 bars), log when every close is positive. Shift+0", "on": "Screen", "span": 0.6, "first": 1260, "bars": 1420, "since": "2021-04-14", "overflow": 0}
- `21:57:05` ✗ range row: desktop SPY 10Y press: Page.click: Timeout 8000ms exceeded.; desktop SPY 20Y press: Page.click: Timeout 8000ms exceeded.; desktop SPY 30Y press: Page.click: Timeout 8000ms exceeded.; desktop COIN 10Y press: Page.click: Timeout 8000ms exceeded.; phone-390 SPY 10Y press: Page.tap: Timeout 8000ms exceeded.; phone-390 SPY 20Y press: Page.tap: Timeout 8000ms exceeded.; phone-390 SPY 30Y press: Page.tap: Timeout 8000ms exceeded.; phone-390 COIN 10Y press: Page.tap: Timeout 8000ms exceeded.
