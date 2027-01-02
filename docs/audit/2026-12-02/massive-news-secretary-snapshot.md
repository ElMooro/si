# News, the secretary engine, the portfolio snapshot's previous close - 2026-12-02 (evening UTC)

Khalid, 2026-12-02 13:54 CT: "Work on these next: 1. News ... 2. Portfolio snapshot's closing prices and the daily
report's research archive ... 3. The secretary engine".

## 1. News (stand-in 1.3.0, fleet deploy #4, pushed 20:25 UTC)

Measured first (ops 7175, read-only):

| | Massive's news | FMP's news as the FMP bank keeps it |
|---|---|---|
| publishers | three: Zacks, The Motley Fool, GlobeNewswire (2,000 of its newest 2,000) | every publisher FMP carries |
| a day | about 450 on a weekday | `news-stock-latest/<day>.json.gz`: median 3,000 rows; press releases 1,000 |
| an article | tickers (median 2), keywords, insights with a sentiment | one ticker a row, a snippet, no keywords, no sentiment |
| clock | UTC | New York's (some publishers stamped two hours late) |
| freshness | minutes | one file a day, written 23:27 UTC |

Four engines ask Massive for news: narrative-density-tracker (30 days, 200 a page, up to 30 pages), deal-scanner (one
leg among FMP's own), financial-secretary and stock-analyzer (the newest few, or one ticker's).

The answer (`_news` in `aws/shared/massive_standin.py`): the bank's two feeds a day at a time, cut to the three
publishers Massive carries (by the article's host), FMP's rows of one article joined into its tickers, an article tied
to no ticker left out (Massive gives none), New York's stamp turned to UTC, newest first, paged by cursor. How far
back is read depends on the request alone: 7 days, 14 for one ticker, to the from-date (at most 35). No day file newer
than three days: no answer. Not carried: insights, keywords, author.

Rehearsal ops 7176 (read-only, clean on its second run; the first failed on the op's own window): in the stretch both
cover, 161 of Massive's 188 articles are in ours (86%); our newest article was 20.7 hours older than Massive's; the
tracker's walk gives 6,000 articles over ten days in 9 seconds; one ticker's news answered for AAPL, NVDA, KO, PLTR,
HIMS (3 against Massive's 8), an unknown ticker an empty answer.

FMP's terms: FMP's own guidance treats a public website that shows FMP-sourced values as public data display, to be
covered by a Data Display and Licensing Agreement, and its Terms of Service require written approval for public
display. That holds for everything FMP feeds on the site, not for news alone; which plan the account holds is
Khalid's to say.

## 2. The secretary engine (same deploy)

`financial-secretary` asks snapshots, daily bars and news with urllib; its `lambda_function.py` AND its `config.json`
are held byte for byte by the crypto-sentiment ledger. It gets the door (`source/massive_door.py`), and the one config
edit is recorded in `tests/fixtures/massive-door/transition.json` and reversed exactly for the older gates by
`tests/massive_door_preservation.py`, called first in `tests/research_network_preservation.py`. Its IPO-calendar
address is built and never used; its financial-statements call is gone on Massive's side (404).

## 3. The portfolio snapshot's previous close

`fetch_polygon_latest` files what Massive sends as evidence (`previous-close-source.v1`, `endpoint_origin`). A
stand-in must not be filed under Massive's name, so this engine has no door of the general kind. Its own entry
module, `source/previous_close_door.py`, asks Massive first through the engine's own function; only after a refusal
(HTTP 401 / 402 / 403) it reads this ticker's row of the newest whole-market day file before New York's today and
files it with `endpoint_origin: s3://<bucket>`, `endpoint_path: /data/warm/polygon-full/grouped/<Y>/<day>.json.gz`,
`origin_kind: WAREHOUSE_AFTER_PROVIDER_REFUSAL` and the provider's HTTP status. The document goes through the engine's
own `parse_previous_close`. Not filed: a ticker the file lacks, a file over five days old, a bar the engine's rules
refuse, a ticker with a split taking effect after the session.

The engine's file is not edited (six lanes hold it by before/after gates). Its release gate
(`scripts/validate_snapshot_candidate.py`) still sees `function_name` and `release_validation` unchanged and
`Ran 210 tests`; the door's tests are in `tests/deployment/test_previous_close_door.py`.

Rehearsal ops 7177: the first version read a ticker's own price-bank file and was wrong - seven of sixteen large names
were a session behind in the afternoon (MSFT 487.20 against Massive's 475.46), and Massive stamps a previous close at
04:00 New York, not at midnight. The whole-market file gives Massive's own bar on 16 of 16 (volume within 8%: Massive
revises a day's volume after the night the file is written), forty closes in 4 seconds.

**The same two faults are in the fleet's stand-in** (`/prev` and the newest rows of a daily range come from the
ticker's own price-bank file): to be mended in 1.4.0 - `/prev` from the whole-market file, the stamp at 04:00 New
York, a daily range's missing newest sessions filled from the day files. It only shows once Massive refuses.

## 4. The daily report's research archive

Left as it is, and honest: its requests carry an Authorization header and are never answered by the stand-in; after
Massive ends it records `HTTP_403` for each stock, while the report's own numbers come through the door. Filing the
warehouse there needs a third provider in `daily_market_store.py`'s own validator (`polygon` and `coingecko` today)
and in `scripts/replay_daily_research.py` - a change in that lane, not a wrapper.

Suites: deployment 1,447; node 5,474. Next free op: 7178.
