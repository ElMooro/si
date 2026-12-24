- `03:34:02` METRICS words: {"beta1y": ["The beta of the stock over 1 year relative to the market calculated using daily adjusted closing price of the stock (as adjusted for stock splits; dividends and", "ratio"], "dividendyieldforward": ["The forward dividend yield; calculated by annualising the last regular cash dividend payment; dividing by the stock price and multiplying by 100.", "percent"], "dividendyieldtrailing": ["The trailing dividend yield; calculated by summing regular and special cash dividend payments in the last year; dividing by the stock price and multiplying by 1", "percent"], "high52w": ["The highest price over the last 52 weeks as adjusted for stock splits and stock dividends; but not cash dividends or spinoffs.", "USD/share"], "ma200d": ["The 200 day moving average closing price as adjusted for stock splits and stock dividends; but not cash dividends or spinoffs. Not available if the stock has be", "USD/share"], "return1y": ["The total return over 1 year calculated using the closing price as adjusted for stock splits and stock dividends; but not cash dividends or spinoffs. Not availa", "percent"], "return5y": ["The total return over 5 years calculated using the closing price as adjusted for stock splits and stock dividends; but not cash dividends or spinoffs. Not avail", "percent"], "returnytd": ["The total return for the year to date calculated using the closing price as adjusted for stock splits and stock dividends; but not cash dividends or spinoffs.", "percent"]}
- `03:34:02` SF3 value ["Value", "The total USD value of the current line item. Reported in USD millions to 1 decimal place.", "USD millions"] | units ["Units", "The number of units in the current line item. Reported in thousands of units to 1 decimal place.", "unit thousands"] | SF3A shrvalue ["Value of Share units held (institutional)", "The total value of share units held. Reported in USD millions to 1 decimal place.", "USD millions"] | shrunits ["Number of Share Units held (institutional)", "The total number of share units held. Reported in thousands of units to 1 decimal place.", "unit thousands"]
**Status:** failure  
**Duration:** 2.2s  
**Finished:** 2026-12-24T03:34:02+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_16607_sharadar_units.py", line 35, in main
    t, rows[t][ix["y1"]] / (last[6] / old[6] - 1), rows[t][ix["y1"]] / (last[4] / old[4] - 1), top[2] / (top[1] * qp[7]), tr[3] / (tr[2] * qp[7]), q, tr[0], hold["n"], tr[1]))
                                                                                                                          ~~~~~~^~~~~~~~~~~~~~~~~
ZeroDivisionError: float division by zero

```

## Log
- `03:34:02` SF2 value ["Transaction Value", "The value of the transaction. Reported in USD millions to 1 decimal place.", "USD millions"] | DAILY marketcap ["Market Capitalization - Daily", "Represents the product of [SharesBas]; [Price] and [ShareFactor]. [SharesBas] is sourced from the most recent SEC form 10 filing.", "USD millions"] | event names ["11", "12", "13", "14", "15", "21"]
- `03:34:02` AAPL: board on a year / total return from prices 102.490, / price only 104.249; holder value / (shares x price) 0.001000; fund total value / (shares x price) 0.000997; quarter 2026-09-30 against 2026-09-30; holders 6201 against 6201
- `03:34:02` AAPL: board price equals the last close: True; its high at or above the price: True; yield between 0.001 and 0.05: False; five years over one year sensible: False
