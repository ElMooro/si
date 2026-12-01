# Audit — every outside data source, and the paid ones (2026-12-01)

Khalid, 2026-12-01: "audit my system and see what data sources its pulling from and the paid ones. I know massive is
the biggest bill". Read-only: ops 7132 (code map, key names, one light request per paid candidate), ops 7122.

## Scale

940 engines. Their code names 216 outside domains. Most of the system runs on free public sources.

| Free backbone | Engines naming it |
|---|---|
| FRED (St. Louis Fed) | 174 |
| SEC | 51 |
| ECB / Eurostat | 40 |
| Yahoo (unofficial) | 28 |
| New York Fed | 25 |
| Treasury, TreasuryDirect | 20 + 7 |
| CoinGecko | 20 |
| Federal Reserve Board | 18 |
| OFR | 17 |
| FINRA | 12 |
| BIS, IMF, CFTC, World Bank, BLS, EIA, Cboe, issuers' own files | 5-9 each |

## Sources that need a paid plan or a key

| Provider | Engines | Found | Read |
|---|---|---|---|
| Massive / Polygon | 133 | alive; plan = stocks 15-minute delayed, options, futures basic, ETF Global | being replaced; cancel when the lanes are done |
| FMP | 228 (+ the warehouse) | alive; 150 GB a month plan | keep: it is what replaces Massive |
| Finviz Elite | 4 pull it, about 35 read their output | token works | keep for now; could move to FMP screens later |
| TradingView (account session) | 3 | session on file | keep: chart bank, bond war room, notes |
| CoinMarketCap | 10 | key works; 15,000 credits a month; 22 used on Dec 1 | barely used; CoinGecko (free) already serves 20 engines |
| CryptoQuant | 2 | key works | on-chain metrics for two engines |
| Trading Economics | 4 | key on file since 2026-07-31; not tested | to be checked against FRED and national sources |
| EODHD | 1 | account call answers: "monthly", 20 requests a day | cancel if charged |
| NewsAPI | 7 | key works | free developer tier or paid: not visible |
| Intrinio | 1 mention | key on file since 2026-08-14 | cancel if charged |
| Quiver | 2 | no key in the store: the engines cannot be getting data | cancel if charged, or retire the engines |
| Nasdaq Data Link | 2 | key on file; test not conclusive | free key normally |
| Alpha Vantage | 8 | free key, 25 calls a day against 274 runs a week | no cost; the engines are starved |
| Finnhub / Tiingo / Coinglass | 3 / 2 / 1 | Tiingo works; no key found for the others | free tiers |
| Language models: Anthropic, Z.ai, Perplexity | 52 / 5 / 12 | keys on file; not called by the audit | a bill, not a data source |

What the system cannot show: which of these are charged to a card and how much.

## AWS Data Exchange, free listings

Requested by Khalid, waiting for the providers' approval (0 entitled data sets at 19:15 UTC): ETF Global's three
(flows, constituents, profiles) and S3 Partners' short interest and long interest. Not worth requesting: mirrors of
public data the system already reads at the source, and samples.
