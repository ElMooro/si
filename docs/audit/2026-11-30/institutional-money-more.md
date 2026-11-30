# Institutional money desk, the second build - 2026-11-30 (15:25 to 19:30 UTC)

Khalid, 2026-11-30 10:25 ET: "build these: Holdings from more issuers (Vanguard, Schwab, WisdomTree, VanEck, State
Street's workbooks, First Trust, Global X, ARK). i want to cover as many issuers as possible and i want you to cover
all asset classes not just stocks and i want you to focus on the dollar flow in and out. Per-stock mutual-fund
ownership from SEC N-PORT. FINRA's dark-pool file. A feed of 13D/13G stakes and insider Form 4s. A stock that changed
its identifier (Exxon Mobil) shows only 3 of 15 quarters of history."

The first build of the same day is in `institutional-money.md`. Nothing of it was renamed, moved or removed: the
desk's first three tabs stand where they stood, and three tabs were added beside them.

## What was already there (ops 7092 and 7093, read-only)

- The SEC bank (`justhodl-sec-datasets`) held N-PORT's quarterly archives (the newest `2026q3_nport.zip`, 462 MB,
  reports for May to July 2026) and twenty N-CEN archives. Nothing read them stock by stock.
- The FINRA bank's own weekly off-exchange file stopped in 2023. FINRA's OTC transparency service answers without a
  credential (weekly files by tier and by kind); none was used and none was asked for.
- The insider engine publishes `data/insider-trades-full.json` (3,745 open-market trades, 30 days). No engine kept
  Schedule 13D / 13G as structured filings.
- Issuers' holdings: `justhodl-etf-bank` kept iShares' workbooks (150 a run); the other 5,000 funds' lines came from
  FMP's holdings file, which says a line's ticker, shares and worth and nothing of what the line is.
- `justhodl-institutions` read a ticker's history quarter by quarter under one identifier: a company that changed
  its identifier (Exxon Mobil, Arista) kept only the quarters filed under the new one.

## What was added

| Engine | Runs (UTC) | Reads | Writes |
|---|---|---|---|
| `justhodl-dark-pool-weekly` 1.0.0 | 03:17 daily | FINRA OTC transparency, weekly files by tier and kind, kept under `data/warm/dark-pool-weekly/weeks/`; the warehouse's whole-market daily files for all volume | `data/dark-pool-weekly.json`, `/stocks.json`, `/t/<T>.json` |
| `justhodl-stakes-harvest` 1.0.0 | 10:41 daily | EDGAR's form index and each Schedule 13D / 13G's own structured document | `data/warm/stakes-harvest/months/<month>.json.gz`, `manifest.json` |
| `justhodl-ownership-feed` 1.0.0 | 21:37 daily | the stakes bank, the insider engine's document, FMP's profile file (company number to ticker, market value) | `data/ownership-feed.json`, `/feed.json`, `/stocks.json`, `/t/<T>.json` |
| `justhodl-fund-owners` 1.0.0 | 23:52 daily (rebuilds when the SEC bank has a new archive) | the two newest N-PORT archives, six N-CEN archives, FMP's profile file, the 13F security master | `data/fund-owners.json`, `/stocks.json`, `/funds.json`, `/t/<T>.json` |
| `justhodl-etf-issuers` 1.0.0 | 11:26 daily | ten issuers' own holdings files: State Street, Vanguard, First Trust, Global X, ARK, VanEck, KraneShares, ProShares, YieldMax, Innovator | `data/warm/etf-issuers/holdings/<T>.json.gz`, `manifest.json` |
| `justhodl-etf-universe` 1.1.0 | 12:12 daily (was 1.0.4) | both holdings banks (the newer publication of a fund wins) | every line's asset class; `lookthrough.classes`; a fund's `mix` |
| `justhodl-institutions` 1.2.0 | 23:22 daily (was 1.1.0) | every quarter on file under either identifier | a ticker's whole quarter history |

Page: `institutional-money.html` gains three tabs beside the first three - "Mutual funds & ETFs · N-PORT", "Dark
pools · FINRA", "Stakes & insiders · 13D / 13G / Form 4" (`jh-institutional-money-more.js`) - and a stock's own
sheet gains its fund holders, its dark-pool weeks and its stakes and insiders. The look-through tab gains "Every
asset class"; a fund's sheet says what its lines are.

No CUSIP, ISIN, SEDOL or series number is written under `data/`: the fund engine keeps CUSIPs in a scratch database
in the function's own disk and joins them to tickers there; the issuer readers drop identifier columns and
identifier-shaped words; the SEC archives stay under `sec-datasets/`.

## Measured

**Exxon Mobil's history (ops 7094).** XOM and ANET stand in 14 of 14 quarters on file (2023-03-31 to 2026-06-30).

**Dark pools (ops 7095 dry run, 7101 first light).** FINRA answered 432 weekly files (2,069,892 rows) in 266 s with
no credential. 14,754 stocks; 51 weeks of totals. All listed stocks trade about $0.9tn to $1.0tn a week in dark
pools, 19% to 20% of all dollars traded, and about 48% of dollars trade off the exchanges. NVDA, week of 2026-11-09:
$54.2bn in dark pools, 13.77% of its dollar volume. The file carries no side: dollars traded, not bought or sold.

**Stakes (ops 7096, 7097, 7102).** 14,179 Schedule 13D / 13G filings since 2026-07-01, none left to read.

**The feed (ops 7099 three dry runs, 7105 first light).** 45 days: 5,527 stake filings (131 new 13D, 1,634 new 13G,
the rest amendments) and 3,647 insider trades (707 buys worth $0.75bn, 2,940 sales worth $7.2bn) on 3,220 stocks.
Each amendment is held against the same filer's filing before it: raised 565, cut 447, unchanged 170, below 5%
1,591; for 1,104 the filing before is older than the bank. 428 filings are on funds and 76 trades are in listed
funds: in the feed, off the boards.

**Registered funds (ops 7098, six dry runs).** 13,900 funds with $45.3tn of net assets, 13,375 of them in both
archives; 8,060 US-listed stocks. Three months of each fund's own report: sold to investors $3,678bn, redeemed
$3,373bn, new money $304bn, distributions reinvested $185bn (not new money). ETFs took in $436bn, funds with an ETF
share class $88bn, mutual and other funds lost $220bn; index funds +$329bn, active funds -$102bn; bond funds +$229bn,
stock funds +$27bn. What funds hold: US stocks $24.3tn, foreign stocks $7.1tn, other funds $4.2tn, corporate bonds
$2.8tn, Treasuries $2.3tn, agency $1.3tn, municipal bonds $1.2tn. Apple: 2,108 funds hold $1.05tn, 24.4% of its
shares. Bought most, net: AMD $16.5bn, NVDA $15.8bn, SNDK $11.9bn, GOOGL $11.9bn; sold most: MSFT $14.9bn,
MU $9.9bn, META $6.5bn.

**More issuers (ops 7100 probe, 7103 dry runs).** All ten read. 63,577 lines in 251 funds in the dry run: 48,157
other bonds, 10,573 stocks, 1,906 Treasuries, 1,102 agency and mortgage, 977 options, 662 cash, 95 funds, 41 swaps,
13 futures, 51 not named (private companies held by ARK and KraneShares). First light (ops 7106): 1,273 funds' holdings
kept from the ten issuers (First Trust 331, State Street 185, Innovator 179, ProShares 160, Global X 116, Vanguard
114, VanEck 92, YieldMax 62, KraneShares 26, ARK 8) in 303 s. Not read: GLD and GLDM (the ledger's ticker carried a
trademark sign; fixed after first light), MMK, BITS, COMD, OUNZ (not holdings of securities), VXUS (Vanguard's service
answers an error for it) and BNDW (a fund of funds).

**The universe with both banks (ops 7077, 7107).** 1,654 funds now carry their issuer's own holdings (381 from the
first bank, 1,273 from the second); 4,193 are still read from FMP's file and 115 have none. 72 Vanguard files are
scaled to the ETF's own share class (VOO 0.61 of the whole fund, VTI 0.37, BND 0.42). What US-listed ETFs hold, line
by line: US stocks $10.10tn, foreign stocks $2.74tn, corporate and other bonds $1.08tn, Treasuries $0.93tn, agency
and mortgage $0.27tn, municipal bonds $0.23tn, cash $0.21tn, derivatives $0.17tn, other funds $0.14tn, not told
$0.67tn (4.1%). Five days of flows by what the lines are: US stocks +$47.6bn, Treasuries +$7.7bn, foreign stocks
+$6.1bn, municipal bonds +$1.3bn, corporate and other bonds -$0.8bn.

## What the dry runs found, and what was done

| Found | Done |
|---|---|
| NVDA's dark-pool share read 0.66%: FINRA's shares as traded over the warehouse's split-restated volume | a share of volume is dollars over dollars |
| A stock that split looked bought by every fund either side of it (KLA, ten for one: $125bn) | a split is read from the holders: one plain ratio from at least eight funds of three families, the price moving the other way by a band that follows the ratio; thirty agreeing funds are enough late in the window (CrowdStrike, four for one) |
| A reverse split with a spin-off does not move the price by its ratio (Honeywell) | a changed identifier between the two archives stands in for the price test |
| Index funds a quarter heavier in a company that sold new shares read as a split | ratios under one and a half are never a split, and the price must move |
| Devon paid for Coterra in its own shares: every fund holding both held 1.7 times the Devon it had, $9.4bn "bought" | where every holder's shares move together with no split, the common ratio is taken out and the stock is listed apart ("Share count changed for every holder", 22 stocks) |
| A spun-off company's holders read as buyers (Honeywell Aerospace), a bought company's as sellers | a stock no fund held before is a new listing, one no fund holds now is gone: neither is buying or selling |
| December's reinvested distributions read as new money | new money is shares sold less shares redeemed; reinvestment is shown apart |
| BlackRock's 5.1% of TSMC worth $469bn (ordinary shares at the ADR's price) | a stake is worth its percent of the company's market value |
| A manager's own funds holding its own ETF filled the raised and cut boards | stakes in funds are in the feed, off the boards |
| One sale filed by a fund, its general partner and the partner's owner counted three times | a trade reported by several related filers is counted once ("X and 2 more") |
| The largest "insider buy" of the month was a large holder adding to an ETF series trust | trades in listed funds are in the feed, off the insider boards |
| A third of a world fund's lines were called Other | a line listed abroad is a stock; a note named by its coupon and date is a bond; a money market fund, a currency held as such and "Other/Cash" are cash; an autocall is counted with the swaps |
| Vanguard's file is the whole fund, every share class (BND: $400bn against the ETF's own assets) | the universe scales such a file to the ETF's own assets; a line's weight is the same in every class |
| A bond fund holds many lines under one name | lines that share a name are not compared between two publications |
| ARK leaves a renamed fund's old file up (ARKW's file is dated 2026-10-06) | every name the fund may go by is asked and the newest file kept; where the issuer's file is older than FMP's, the universe takes the newer |

## Runs started by hand (each engine's first light, 2026-11-30)

| Engine | Started (UTC) | Took | Op |
|---|---|---|---|
| `justhodl-dark-pool-weekly` | 17:25:44 | 88 s | 7101 |
| `justhodl-stakes-harvest` | 17:28:16 | 1 s | 7102 |
| `justhodl-ownership-feed` | 17:53:38 | 42 s | 7105 |
| `justhodl-etf-issuers` | 18:17:23 | 303 s | 7106 |
| `justhodl-fund-owners` | 18:11:15 | 151 s | 7104 |
| `justhodl-etf-universe` 1.1.0 | 18:35:56 | 171 s | 7107 |

No engine was run by hand a second time. `justhodl-fund-owners` 1.0.1 (a flow held against assets before or after
it, whichever is larger: a fund that began the quarter with almost nothing read "+144,886% of its assets" on one
board) was deployed at 18:50 UTC and rebuilds at the engine's own 23:52 UTC run: its version is part of the build's
fingerprint. The issuers bank's ticker fix (GLD, GLDM) applies from its own run at 11:26 UTC on 2026-12-01.

`justhodl-institutions` was not run by hand: ops 7094 rejoined the older quarters in the warehouse from the runner,
and the engine's own run at 23:22 UTC rebuilds every ticker's file. The first fills of the dark-pool weeks (ops 7101)
and of the stakes bank (ops 7097) were written from the runner, not by a function.

## Checked on the live site (ops 7109, a real browser; 7081; 7108; 7082)

- First run of ops 7109 (18:16 UTC): 3 of 31 checks failed - every fund, every listed stock and the whole feed came up
  as cards of eight rows to open again. The pictures were looked at and showed more: half-width cards of two names and
  no number; the fund-flow picture labelled "sold" and "bought" where it draws redeemed and sold to investors; a value
  change coloured as money in or out; "Reports for Apr 2026" from one fund's report.
- Fixed and run again (18:40 UTC): 0 failed, 13 pictures looked at. Six tabs, the first three where they were; totals
  equal the documents ($3.68T sold to investors, $3.37T redeemed, new money +$304B; dark pools $1.04T in the newest
  whole week; 130 new activist stakes, insiders bought $751M and sold $7.20B); a board opened to all 100 and sorted
  both ways; every fund (13,900), every listed stock (14,754) and the whole feed (5,527 filings, 3,647 trades) fetched
  by a click; NVDA's sheet kept what it had and gained its registered funds and its dark-pool weeks; ten asset classes
  on the look-through tab; 390 px wide nothing runs off the screen.
- ops 7081 (18:41 UTC): the first three tabs as before, 0 failed. ops 7108 (18:43 UTC): the five engines hold the
  repo's code, each ran once by hand, schedules on, no retry, no error. ops 7082 (18:44 UTC): the first build's
  engines, the universe's four runs by hand listed.
- Suites: node 5,458 pass; deployment 1,370 pass; engine manifest 938 engines.

## Ops

7092 / 7093 / 7100 the audit and the probes (read-only) · 7094 the older quarters rejoined (APPLY, re-runnable) ·
7095 / 7096 / 7098 / 7099 / 7103 / 7077 dry runs (in memory, nothing written) · 7097 the stakes backfill (APPLY,
re-runnable) · 7101 / 7102 / 7104 / 7105 / 7106 first lights and 7107 the universe's one run of 1.1.0 (APPLY, each
once, never a follow-up check) · 7108 the five engines' own runs (read-only) · 7109 the three tabs in a real browser
(read-only) · 7081 / 7082 the first build's live proof and own-runs check, still the checks for its tabs and engines.

## Open

- Schwab and WisdomTree refuse a reader that is not a browser (403). Their funds' lines come from FMP's holdings file
  and, each quarter, from their N-PORT reports.
- Vanguard publishes month-ends, and its 116 funds do not fit one run: the largest are read first and each fund is
  asked again every six days.
- N-PORT is public sixty days after a fund's quarter: the newest archive holds reports for May to July 2026.
- Related filers each report the same shares on a Schedule 13G: a stock's holders above 5% can add to more than 100%
  (seven stocks do).
- An amendment whose earlier filing is older than the bank (2026-07-01) says "amended", not raised or cut.
- FINRA publishes the largest stocks two weeks late and the rest four weeks late.
- From the first build, unchanged: the four things found broken or stale in its audit, each on Khalid's word; ETF
  Global's "ETF Daily Fund Flows" on AWS Data Exchange is his to subscribe to.
