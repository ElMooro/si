# The warehouse answering in Massive's place - fleet lane, options, coins and crosses (2026-12-01)

Khalid, 2026-12-01 16:27 CT: "Do all these: The path to yes - 1. Options bank from Cboe 2. One fleet-wide deploy so
those 96 engines fall back to FMP instead of Massive 3. The chart's proxy 4. Crypto and currencies from free exchange
sources 5. The smaller pieces 6. ETF flows when ETF Global approves."

## 1. Options: stopped at the source

| what | state |
|---|---|
| Cboe's delayed chains, asked by a client that says who it is | HTTP 403 from the runner (ops 7133) and from AWS (ops 7134: the older five-symbol engine `justhodl-cboe-options-chain` has been refused; `data/cboe-options-chain.json` holds 0 tickers) |
| Cboe's site terms (www.cboe.com/terms, read 2026-12-01) | personal non-commercial use; other copying, publication or display needs prior written consent; products and services built on the data are restricted |
| what would get through | a browser's Origin and Referer headers, i.e. posing as their own page - not done |
| built and waiting | `justhodl-options-bank` 1.0.0 (never deployed) and `aws/shared/options_bank_read.py`: a chain kept once a day, and Massive's option requests answered from it in Massive's envelope |

The choice is Khalid's: Cboe's written consent, a licensed options source, or a broker's API under its terms.
Massive's own knowledge base says showing its data in an app needs a Business subscription (an individual plan is a
personal licence).

## 2. The fleet lane (live, commit fc926d03)

`aws/shared/massive_standin.py`, installed by `polygon_bankfirst.install()` (2.0.0) in its 95 importers. One door on
`urllib.request.OpenerDirector.open` for every request to api.polygon.io / api.massive.com.

| mode | what happens |
|---|---|
| auto (default) | Massive is asked. Only on HTTP 401 / 402 / 403 is the request answered from the bucket, in Massive's envelope |
| off | Massive is never asked; no answer in the bucket = the HTTP 403 a closed account gives |
| live | the module does nothing |

The mode is one object, `data/warm/polygon-full/_switch.json` `{"massive": "off"}`, read at most every five minutes
(env `MASSIVE_STANDIN_MODE` overrides). None is written: the fleet runs in auto.

| request | answered from |
|---|---|
| daily bars and previous close of a stock or fund | the FMP price bank + today's forming bar |
| C: pairs, I: indexes | the FMP price bank (index map SPX, NDX, VIX, DJI, RUT, COMP, TNX, DXY) |
| X: coins, three crosses | `data/warm/exchange-bars/` (section 3) |
| the whole-market daily file | the warehouse's file of that session |
| stock snapshot, gainers, losers | today's forming bars against the session before |
| option chain, contract list, a contract's bar | the options bank (none kept yet) |

Measured (read-only ops 7134, 7135, 7136): the FMP price bank equals the Massive bank on 38 names (close within 0.1% on
99.8% of 500 days, volume ratio 1.000); 30 names request for request, every bar on Massive's own stamp, close within
0.1% on a median 100%. Bars carry no vw and no n. Massive stamps a stock's daily bar at New York's midnight, an
index's at Chicago's, a pair's and a coin's at 00:00 UTC; its previous close turns at New York's midnight.

Not covered: 34 engines that ask Massive without the shim. Their entry files are byte-pinned by other lanes' ledgers,
so the install block was not left in; they stay on Massive until those edits are registered.

## 3. Coins and crosses

`justhodl-exchange-bars` 1.0.0: once a day (00:20 UTC) FMP's finished days of BTC, ETH, SOL, XRP, DOGE, LINK, PEPE and
AUDJPY, EURJPY, NZDJPY (AVAX and ADA are the price bank's), in the price bank's own shape. Dry run ops 7137: closes
within 0.5% of Massive's own bars on 98-100% of 75 days. The source is FMP, already paid for, rather than a coin
exchange whose market-data terms would have to be read first.

## Still on Massive

The chart's proxy (/quotes, /ohlc), the 34 engines without the shim, bars finer than a day, tickers and details,
splits and dividends, news, short interest and short volume, the whole-market coin file, ETF Global's files (approval
pending), option chains (no permitted source).
