# Institutional money: every 13F filer, ETF flows and holdings

Khalid, 2026-11-29 22:04 ET: "add these to my system from as many sources as possible: etf flows and holding and
institutional money and actions buying and selling is extremely important to me and i want to implement it to the
fullest".

This record holds what was already in the system, what was added, what each piece measured against an independent
figure, and what is still open. It is also lane 6 of the Massive substitution (ETF Global leaves with Massive),
moved to the front.

## What was already there (ops 7073, read-only, 2026-11-30 03:10 UTC)

- ETF Global through Massive, banked: flows for 5,831 funds, month files of every fund's day, constituents for 5,677
  funds, profiles for 5,892 (issuer, asset class, category, focus, region, leverage, management).
- The SEC's Form 13F data sets, banked raw and read by nothing: 18 windows from 2023 to the one ending 2026-08-31
  (the June quarter: 10,807 filers, 3.83 million rows).
- FMP's whole-market fund holdings file, banked daily.
- A 13F desk for 18 managers (13f.html), a money-flow desk over ETF Global, the Leaders desk's fund flows.
- Broken or stale, left as found and offered: `justhodl-etf-issuer-holdings` (fails 76 of 76), `dark-pool.json`
  (stale since 2026-10-16), the activist feed, the flow look-through boards (empty).

## What was added

| Piece | What it is | Runs (UTC) |
|---|---|---|
| `justhodl-institutions` 1.1.0 | Every 13F filer and every security: who holds it, who bought, who sold, two quarters compared, 14 quarters of holders. Publishes `data/institutions.json`, the whole tables, a document a ticker (15,579) and a manager (3,000). | 23:22 |
| `justhodl-13f-harvest` 1.0.0 | A bank: the 13F filings made since the SEC's newest data set, read from EDGAR as filed into the data sets' own tables, so a quarter is read when it is filed. | 09:23 |
| `justhodl-etf-bank` 1.0.0 | A bank: fund issuers' own daily shares outstanding, NAV, net assets and holdings (iShares, State Street, Invesco, ProShares, Direxion) and FMP's shares for every US fund. | 11:40 |
| `justhodl-etf-universe` 1.0.0 | Every US-listed fund's flows (1, 5, 20, 60 days) and holdings, the funds that hold each stock, and look-through: what funds' flows make them buy and sell. | 12:12 |
| `institutional-money.html` | One desk over the two published stores, with a ticker box. | — |
| chart.html | One button, "I$ Institutional money", right before 13F. | — |

Each engine runs once a day on its own schedule, starts nothing, and retries nothing by itself.

## Measured

- **Institutions, June against March 2026:** 8,857 managers (8,455 in both quarters), 99.73% of dollars named by
  ticker; held $74.97tn; bought $5.97tn, sold $5.24tn; new listings $0.87tn and delistings $0.13tn counted apart;
  43 splits read. Shares held agree with FMP's reading of the same filings within 1.0% on ten names (largest gap
  2.5%); holders are 6% lower (FMP counts option holders and late filings). Berkshire: $299.3bn in 29 positions,
  FMP's figure exactly.
- **Issuers' shares against ETF Global's** (ops 7082, trading-day neighbours): within 0.5% or a split apart on 99.8%
  of iShares fund-days, 100% of Invesco's and Direxion's, 97.6% of ProShares'. Issuers' own figures cover $8.16tn in
  1,296 funds.
- **The fund universe, as of 2026-11-27:** 7,392 funds, $18.70tn; 368 read from their issuers' own figures ($4.89tn),
  5,564 from ETF Global, 1,460 estimated from FMP's shares; 8,287 securities held by a fund; window sums equal ETF
  Global's own rows summed (16,123 of 16,123); classes add up to the whole; 90 round trips netted, 12 splits taken
  out; no identifier in 15,683 published documents.
- **The harvest:** EDGAR's form index lists 9,804 holdings reports from 8,892 filers filed since 2026-09-01. The
  backfill (ops 7084, on the runner, 05:39-06:01 UTC) read all of them as filed: 4,230,229 rows, a 104 MB file, the
  September quarter from 8,875 managers, at eight requests a second, never refused.
- **The September quarter, read before the engine's own run** (ops 7075 dry run, 06:06 UTC): 2026-09-30 against
  2026-06-30; 8,875 managers (8,502 in both), 99.86% of dollars named; held $74.21tn; bought $5.37tn, sold $4.95tn.
  Shares agree with FMP's reading within 0.4% on ten names (largest 0.6%); Berkshire $304.2bn in 30 positions, FMP's
  figure exactly. The engine publishes it at its own 23:22 UTC run.
- **The desk on the live site** (ops 7081, 06:08 UTC, a real browser, 32 checks, 0 failed): totals equal the
  documents; a board opened to all 100 names, sorted both ways, searched, saved as a file; every security (15,579)
  and every fund (7,392) fetched by a click; a stock's, a manager's and a fund's sheet; nothing off screen at 390 px;
  on the chart a real click on "I$ Institutional money" opened the desk, the chart's own symbol was offered, and
  "open on the chart" changed the chart.

## Runs started by hand (each engine's first light, 2026-11-30)

| Engine | Started (UTC) | Took |
|---|---|---|
| `justhodl-institutions` | 04:22:53 | 319 s |
| `justhodl-etf-bank` | 04:54:22 | 392 s |
| `justhodl-etf-universe` | 05:21:33 | 177 s |
| `justhodl-13f-harvest` | 06:06:49 | 2 s (nothing new after the backfill) |

The older 13F quarters and the harvest's backfill were read on the GitHub runner with the engines' own code; those
are not function runs. Each engine's next run is its own, on its schedule.

## Ops

7073 audit · 7074 source probe · 7075 institutions dry run · 7076 ETF bank dry run · 7077 ETF universe dry run ·
7078 / 7079 / 7080 first lights · 7081 the desk in a real browser · 7082 the engines' own runs (read-only) ·
7083 harvest dry run · 7084 harvest backfill (on the runner) · 7085 harvest first light.

## Corrected the same morning (2026-11-30, 12:45 to 15:10 UTC)

The first own runs of the harvest, the ETF bank and the ETF universe were checked at 12:46 UTC (ops 7082, read-only):
each ran once on its schedule, no error. Reading what they had published turned up three faults of this build. The
flows had been checked against ETF Global to the dollar; the assets, the list of funds and the holders had not.

| What was published | What it was | Now |
|---|---|---|
| 7,392 funds, $18.70tn of assets | 44 share classes of BlackRock's mutual funds from iShares' catalogue ($0.49tn, the S&P 500 index fund six times over); 1,529 tickers only FMP's file knew that no longer trade, at FMP's market value ($2.29tn: matured notes at $100bn each, old tickers, bonds marked as funds); gold twice (a trademark sign after the ticker) | 5,962 funds, $15.76tn |
| "As of 2026-11-30" at 12:12 UTC | one issuer's early Monday file moved the day for everyone | the newest day a tenth of the funds have reached: 2026-11-27 |
| AAR Corp 96% owned by funds; Roper, Trinity, CNH Industrial, Equinix likewise | a fund's line counted for a US stock whenever the ticker matched: Airbus in Paris, Roche in Zurich, Terna in Milan, a currency forward, bond funds' par amounts | a line counts only when it is that stock; the most-owned board is led by 45% |
| A money fund led "what funds must sell" | a share class's ticker among the stocks | the look-through boards are of stocks |

Every flow figure is unchanged ($11.30bn in a day, $63.59bn in five, $215.26bn in twenty): the tickers taken out
carried no flow. The 13F side (managers, holdings, bought and sold) is untouched.

Engines: `justhodl-etf-universe` 1.0.0 -> 1.0.4, `justhodl-etf-bank` 1.0.0 -> 1.0.3. In the bank: only what a catalogue
calls an ETF; a workbook that refused waits its lap (the 37 refusals were the mutual funds); the metal trusts' share
history is read; each line is kept with the exchange it trades on, and every workbook is due again, the largest first.

Until the bank has read the international funds again (from its own run at 11:40 UTC on 2026-12-01, about three days
for all 484), a line that an older file places abroad is not counted, so American depositary shares held by iShares'
international funds (Taiwan Semiconductor in SOXX, Nu in EWZ) are missing from those stocks' holders.

Known and left: in FMP's holdings file a foreign company can still share a US ticker (First Abu Dhabi Bank in VXUS
under FRBA); only par amounts are told apart there. FMP's price for SNDK is an old company's, so that stock's share of
shares outstanding reads low. The 48 share classes' and the dead tickers' own documents (`data/etf-universe/f/<T>.json`)
stay in the bucket, linked from no table.

### Runs started by hand for the corrections (each disclosed)

| Engine | Started (UTC) | Took | Published |
|---|---|---|---|
| `justhodl-etf-universe` 1.0.2 | 13:26:08 | 86 s | share classes out |
| `justhodl-etf-universe` 1.0.3 | 13:59:25 | 68 s | tickers that no longer trade out, gold once |
| `justhodl-etf-universe` 1.0.4 | 15:01:16 | 86 s | a line counts only when it is that stock |

The bank was not run by hand: its corrections begin with its own run at 11:40 UTC.

Ops: 7089 / 7090 / 7091 the three corrected runs (APPLY, each bound to one version, never a follow-up check) ·
7076 / 7077 the dry runs before each deploy · 7082 the own-runs check, which lists the disclosed runs.

## Open

- A name that changed its identifier (Exxon Mobil) shows a short quarter history: the older quarters were read
  before the two identifiers were joined.

- More issuers' holdings (State Street's workbooks, First Trust, Global X, ARK); SEC N-PORT per-stock fund ownership;
  FINRA's ATS (dark pool) file; an actions feed (13D / 13G, Form 4).
- The four things found broken or stale in the audit, each on Khalid's word.
- Khalid's steps: ETF Global's free "ETF Daily Fund Flows" on AWS Data Exchange (a subscription and its terms are his
  to accept), so the 5,452 funds still read from ETF Global keep daily flows after Massive.
