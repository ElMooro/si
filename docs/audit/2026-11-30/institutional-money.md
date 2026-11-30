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
- **The harvest's dry run:** EDGAR's form index lists 9,804 holdings reports from 8,892 filers filed since
  2026-09-01; 72 read as filed in 29 s, the largest first (BlackRock 50,911 rows, Berkshire's September quarter 89
  rows and $304.2bn); the institutions engine's own reader takes them as a window.

## Runs started by hand (each engine's first light, 2026-11-30)

| Engine | Started (UTC) | Took |
|---|---|---|
| `justhodl-institutions` | 04:22:53 | 319 s |
| `justhodl-etf-bank` | 04:54:22 | 392 s |
| `justhodl-etf-universe` | 05:21:33 | 177 s |

The older 13F quarters and the harvest's backfill were read on the GitHub runner with the engines' own code; those
are not function runs.

## Ops

7073 audit · 7074 source probe · 7075 institutions dry run · 7076 ETF bank dry run · 7077 ETF universe dry run ·
7078 / 7079 / 7080 first lights · 7081 the desk in a real browser · 7082 the engines' own runs (read-only) ·
7083 harvest dry run · 7084 harvest backfill (on the runner) · 7085 harvest first light.

## Open

- More issuers' holdings (State Street's workbooks, First Trust, Global X, ARK); SEC N-PORT per-stock fund ownership;
  FINRA's ATS (dark pool) file; an actions feed (13D / 13G, Form 4).
- The four things found broken or stale in the audit, each on Khalid's word.
- Khalid's steps: ETF Global's free "ETF Daily Fund Flows" on AWS Data Exchange (a subscription and its terms are his
  to accept), so the 5,564 funds still read from ETF Global keep daily flows after Massive.
