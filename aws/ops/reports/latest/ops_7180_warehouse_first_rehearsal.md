# 7180 - warehouse first: which requests the warehouse answers and which still reach Massive (read-only), 2026-12-03T00:04+00:00

**Status:** failure  
**Duration:** 14.3s  
**Finished:** 2026-12-03T00:04:25+00:00  

## Log
- `00:04:10` ✅ the module on the runner is stand-in 1.5.0
## every kind of request, asked once in mode first

- `00:04:11`    a stock's daily bars         -> the warehouse (fmp-price-bank+forming-bar)                 rows 21     Massive asked: no
- `00:04:11`    a stock's previous close     -> the warehouse (whole-market day file)                      rows 1      Massive asked: no
- `00:04:11`    a stock's bars as traded     -> the warehouse (fmp-price-bank x splits)                    rows 1      Massive asked: no
- `00:04:11`    a stock's monthly bars       -> the warehouse (fmp-price-bank+forming-bar, days put togeth rows 144    Massive asked: no
- `00:04:11`    the whole market's day       -> Massive                                                    rows 12652  Massive asked: no   <-- NOT AS EXPECTED
- `00:04:11`    one stock's snapshot         -> the warehouse (forming-bar-file)                           rows 1      Massive asked: no
- `00:04:11`    a currency pair's bars       -> the warehouse (fmp-price-bank)                             rows 26     Massive asked: no
- `00:04:11`    a coin's bars                -> the warehouse (fmp-price-bank)                             rows 29     Massive asked: no
- `00:04:12`    an index's bars              -> the warehouse (fmp-price-bank)                             rows 20     Massive asked: no
- `00:04:12`    the coins' whole-market day  -> the warehouse (polygon-bank grouped-crypto)                rows 381    Massive asked: no
- `00:04:12`    the list of stocks           -> the warehouse (shelf tickers-stocks-active/latest)         rows 100    Massive asked: no
- `00:04:12`    a company's details          -> the warehouse (shelf ticker-details)                       rows 1      Massive asked: no
- `00:04:12`    a ticker's dividends         -> the warehouse (shelf dividends)                            rows 50     Massive asked: no
- `00:04:12`    a ticker's splits            -> the warehouse (shelf splits)                               rows 4      Massive asked: no
- `00:04:12`    related companies            -> the warehouse (polygon-bank related-companies)             rows 10     Massive asked: no
- `00:04:14`    the newest news              -> the warehouse (fmp news bank)                              rows 50     Massive asked: no
- `00:04:15`    one ticker's news            -> the warehouse (fmp news bank)                              rows 8      Massive asked: no
- `00:04:17`    five-minute bars             -> Massive                                                    rows 13     Massive asked: yes
- `00:04:18`    weekly bars                  -> Massive                                                    rows 5      Massive asked: yes
- `00:04:19`    an option chain              -> Massive                                                    rows 5      Massive asked: yes
- `00:04:21`    option contracts             -> Massive                                                    rows 5      Massive asked: yes
- `00:04:22`    ETF Global fund flows        -> Massive                                                    rows 1      Massive asked: yes
- `00:04:23`    the IPO calendar             -> Massive                                                    rows 1      Massive asked: yes
- `00:04:25`    a ticker nobody keeps        -> Massive                                                    rows 1      Massive asked: yes
- `00:04:25` answered by the warehouse, Massive not asked (16): a stock's daily bars, a stock's previous close, a stock's bars as traded, a stock's monthly bars, one stock's snapshot, a currency pair's bars, a coin's bars, an index's bars, the coins' whole-market day, the list of stocks, a company's details, a ticker's dividends, a ticker's splits, related companies, the newest news, one ticker's news
- `00:04:25` still reaching Massive (8) - what the cancellation would take away: the whole market's day, five-minute bars, weekly bars, an option chain, option contracts, ETF Global fund flows, the IPO calendar, a ticker nobody keeps
- `00:04:25` ✗ each kind went where it was expected to go (not as expected: ["the whole market's day"])
- `00:04:25` ✗ 1 checks failed
