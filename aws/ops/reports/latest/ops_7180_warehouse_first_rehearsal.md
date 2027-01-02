# 7180 - warehouse first: which requests the warehouse answers and which still reach Massive (read-only), 2026-12-03T01:49+00:00

**Status:** success  
**Duration:** 24.8s  
**Finished:** 2026-12-03T01:49:36+00:00  

## Log
- `01:49:11` ✅ the module on the runner is stand-in 1.6.0
## every kind of request, asked once in mode first

- `01:49:12`    a stock's daily bars         -> the warehouse (fmp-price-bank+forming-bar)                 rows 21     Massive asked: no
- `01:49:12`    a stock's previous close     -> the warehouse (whole-market day file)                      rows 1      Massive asked: no
- `01:49:12`    a stock's bars as traded     -> the warehouse (fmp-price-bank x splits)                    rows 1      Massive asked: no
- `01:49:13`    a stock's monthly bars       -> the warehouse (fmp-price-bank+forming-bar, days put togeth rows 144    Massive asked: no
- `01:49:13`    the whole market's day       -> the warehouse (the file as the bank keeps it)              rows 12652  Massive asked: no
- `01:49:13`    one stock's snapshot         -> the warehouse (forming-bar-file)                           rows 1      Massive asked: no
- `01:49:13`    a currency pair's bars       -> the warehouse (fmp-price-bank)                             rows 26     Massive asked: no
- `01:49:13`    a coin's bars                -> the warehouse (fmp-price-bank)                             rows 30     Massive asked: no
- `01:49:13`    an index's bars              -> the warehouse (fmp-price-bank)                             rows 20     Massive asked: no
- `01:49:13`    the coins' whole-market day  -> the warehouse (polygon-bank grouped-crypto)                rows 381    Massive asked: no
- `01:49:13`    the list of stocks           -> the warehouse (shelf tickers-stocks-active/latest)         rows 100    Massive asked: no
- `01:49:14`    a company's details          -> the warehouse (shelf ticker-details)                       rows 1      Massive asked: no
- `01:49:14`    a ticker's dividends         -> the warehouse (shelf dividends)                            rows 50     Massive asked: no
- `01:49:14`    a ticker's splits            -> the warehouse (shelf splits)                               rows 4      Massive asked: no
- `01:49:14`    related companies            -> the warehouse (polygon-bank related-companies)             rows 10     Massive asked: no
- `01:49:16`    the newest news              -> the warehouse (fmp news bank)                              rows 50     Massive asked: no
- `01:49:18`    one ticker's news            -> the warehouse (fmp news bank)                              rows 8      Massive asked: no
- `01:49:19`    five-minute bars             -> Massive                                                    rows 13     Massive asked: yes
- `01:49:21`    weekly bars                  -> Massive                                                    rows 5      Massive asked: yes
- `01:49:22`    an option chain              -> Massive                                                    rows 5      Massive asked: yes
- `01:49:24`    option contracts             -> Massive                                                    rows 5      Massive asked: yes
- `01:49:25`    ETF Global fund flows        -> Massive                                                    rows 1      Massive asked: yes
- `01:49:26`    the IPO calendar             -> Massive                                                    rows 1      Massive asked: yes
- `01:49:28`    a ticker nobody keeps        -> Massive                                                    rows 1      Massive asked: yes
## an evidence lane's request (told by its User-Agent) in mode first and in mode off: Massive's own answer, never the warehouse's

- `01:49:29`    mode first JustHodl-SourceEvidence/1.0        -> Massive's own bytes (Massive asked: yes, rows 21)
- `01:49:31`    mode first JustHodl-native-prices/1.0         -> Massive's own bytes (Massive asked: yes, rows 21)
- `01:49:32`    mode first JustHodl-ProspectiveResearch/1.0   -> Massive's own bytes (Massive asked: yes, rows 21)
- `01:49:32`    mode first an ordinary request          -> the warehouse
- `01:49:33`    mode off   JustHodl-SourceEvidence/1.0        -> Massive's own bytes (Massive asked: yes, rows 21)
- `01:49:35`    mode off   JustHodl-native-prices/1.0         -> Massive's own bytes (Massive asked: yes, rows 21)
- `01:49:36`    mode off   JustHodl-ProspectiveResearch/1.0   -> Massive's own bytes (Massive asked: yes, rows 21)
- `01:49:36`    mode off   an ordinary request          -> the warehouse
- `01:49:36` answered by the warehouse, Massive not asked (17): a stock's daily bars, a stock's previous close, a stock's bars as traded, a stock's monthly bars, the whole market's day, one stock's snapshot, a currency pair's bars, a coin's bars, an index's bars, the coins' whole-market day, the list of stocks, a company's details, a ticker's dividends, a ticker's splits, related companies, the newest news, one ticker's news
- `01:49:36` still reaching Massive (7) - what the cancellation would take away: five-minute bars, weekly bars, an option chain, option contracts, ETF Global fund flows, the IPO calendar, a ticker nobody keeps
- `01:49:36` ✅ each kind went where it was expected to go (not as expected: [])
- `01:49:36` ✅ clean
