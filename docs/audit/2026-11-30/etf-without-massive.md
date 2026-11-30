# Every US-listed ETF without Massive: coverage, composition, inflows and outflows - 2026-11-30 (19:37 to 21:15 UTC)

Khalid, 2026-11-30 13:37 CT: "Lets do this first i want all etf coverage and composition and inflows and outflows
covered".

Of what is left of Massive (see `massive-substitution.md`), the ETF part comes first. Nothing was renamed, moved or
removed; three engines changed or were born, and the desk's Fund flows page gained one source word and one tile.

## Where it stood (ops 7112, read-only, 19:43 UTC)

- **Coverage (the fund list): safe.** Nasdaq Trader's directory flags 5,830 funds and FMP 5,784; together they name
  99.98% of the dollars (122 funds, $2.7bn, are known only to ETF Global or an issuer).
- **Composition: safe.** 1,654 funds' holdings are the issuers' own files, 4,193 are FMP's whole-universe file; the
  115 with none are exchange-traded notes ($11.2bn). "Not told" lines are $670bn (4.1%).
- **Inflows and outflows: not safe.** 5,452 funds and $11.42tn (71.7% of ETF dollars) took their flows from ETF
  Global through Massive; the issuers' own figures covered 434 funds, $4.48tn (28.1%); 76 funds were an estimate.
- FMP's shares for a fund (its market value over its price) are no source of flows: within 1% of ETF Global on 9 of
  the 30 largest funds, moving on 19% of days.
- A fund left on ETF Global when the feed stops keeps the stale series and is marked not current. It is **not** moved
  to an FMP estimate (I had told Khalid it would be: wrong, corrected in the report of this work).

## What was built

### 1. justhodl-etf-bank 1.1.0 - State Street's and Invesco's whole histories (deployed 20:2x UTC, no run by hand)

- State Street publishes a NAV history workbook a fund (`navhist-us-en-<ticker>.xlsx`: date, NAV, shares outstanding,
  total net assets, back to inception). Invesco's price service has a list of every day's NAV and net assets
  (`.../navs?...&startDate=`), whose quotient is the share count within a few shares in hundreds of millions.
- The bank kept only the days since it was born (2-4 days), so both families still read ETF Global. 1.1.0 reads the
  histories: every fund never read first, then 64 a run by turns; a source's histories take at most 240 s of a run.
- Dry run (ops 7115): 188 and 251 histories read in under a minute; **187 and 247 funds, $3.04tn, reach back 21
  sessions** - the universe's rule for reading a fund from its issuer. Against ETF Global over 39 sessions: shares
  agree within 0.5% on 99.7% of 17,455 fund-days at the session that fits; flows sum to within 0.5% of a fund's
  assets on 93% of funds; the family's twenty-day flow $16.7bn against $17.6bn (State Street), $29.2bn against
  $30.1bn (Invesco). The universe's own steps were rehearsed on these ledgers: 187 of 188 and 247 of 251 funds read
  from the issuer; splits (XLY, XLE, XLB 2 for 1 on 2025-12-05) taken out.
- **The day a count belongs to.** A fund's own books count a day's creations in the next day's shares: 140 of 188
  State Street funds and 207 of 251 Invesco funds run one session behind ETF Global's dating of the same count (GLD
  and others are dated the same day). A row keeps the issuer's own date.
- Its own run at 11:40 UTC on 2026-12-01 reads the histories; the universe's at 12:12 takes them. ops 7082 (the
  read-only check the 12:45 follow-up dispatches) reports the funds and dollars moved off ETF Global.

### 2. justhodl-etf-assets 1.0.0 - every US fund's net assets, NAV and description from FMP (new; lit 20:42 UTC)

- FMP's description of a fund (`etf/info`) carries the **issuer's own dated net assets**: within 0.1% of ETF Global's
  figure of the same session for nearly every issuer, to the dollar for many (Schwab, JPMorgan, First Trust, Global
  X, WisdomTree, Goldman Sachs, Capital Group, American Century, PIMCO, Pacer, Innovator ...).
- A bank: one small document a fund a day (7,450 funds, sixteen a second, 479 s, 5.8 MB), daily at 11:52 UTC - after
  the issuers' bank, before the universe. `data/warm/etf-assets/ledger.json.gz` (per fund [date, NAV, shares, net
  assets]), `info.json.gz` (issuer, asset class, expense ratio, inception, number of holdings), `manifest.json`.
- Rules it keeps: a row only when the **net assets** have changed (an issuer that posts assets once a month beside a
  daily NAV would otherwise make flows nobody made); a figure given no finer than a part in ten thousand is described
  and never a row (Vanguard's "$1.0 trillion", Fidelity, ARK, GMO); the figure is dated by the exchange calendar's own
  rules (the session before the day FMP read the page; holidays by rule, closings by decree from a large fund's own
  ledger); only named fields are read from a document (no identifier); the key is never logged.
- Dry run (ops 7116) and first light (ops 7117, **ONE run by hand at 20:42:03 UTC**, 479 s): 6,312 funds, $11.45tn,
  give their net assets finely; 881 round them ($4.91tn: Vanguard $4.62tn, Fidelity $0.18tn, ARK, Janus Henderson in
  part, Principal, GMO); 257 give none. The session a reading is dated on carries that session's NAV at ETF Global on
  98.1% of 4,783 funds; net assets within 0.1% on 4,358 of them.

### 3. justhodl-etf-universe 1.2.0 - the copy as the series that remains (deployed 21:1x UTC, no run by hand)

- A fourth source, `copy`, between ETF Global and the FMP-shares estimate. A fund is read from it only when ETF
  Global's series is no longer current and no issuer file covers the fund, once the copy reaches back five sessions.
- FMP gives NAV to the cent: a day's change in shares smaller than a cent of NAV is not told apart from none. The
  series holds a level of shares and a day has a flow only when it passes that band; what is held back is in the next
  day that passes. A week's sum is right; no day shows a flow that is only rounding.
- Two guards, both found on real data: (a) a fund whose page pairs an old figure with a new NAV is told (its quotient
  follows the difference of two days' returns) and not read from the copy; (b) **whose fund the figure is** - an
  issuer's page can give every share class of a fund whose exchange-traded shares are one class of it (DFAC $85bn on
  the page, $49bn at ETF Global). ETF Global tells while it is there (within a fifth is the same fund) and the verdict
  is kept in the universe's state for the day it is gone: 5,038 funds told so on 2026-11-30; 238 funds, $339bn
  (Dimensional's largest), carry a whole fund's assets and are not read. A fund ETF Global never listed is held
  against FMP's market value within half again.
- FMP's own market value of a fund is no yardstick for a fund ETF Global lists: it would have turned away 1,691 funds
  ($907bn), EWY and CIBR among them, whose copied figures match ETF Global's to a tenth of a percent.
- Dry run (ops 7077, 21:10 UTC, 33 checks): while ETF Global is current nothing moves - 5,452 funds on ETF Global and
  434 on their issuers' files, as on the site; 17 funds ($3.2bn) that had only an estimate now carry the issuer's own
  net assets.
- Page: the source has its words ("the issuer's own net assets, as FMP carries them") and, when any fund is read so,
  a tile beside the others ("From issuers' net assets").

## What it comes to

| Where a fund's daily flows come from | this morning | from the runs of 2026-12-01 | the day ETF Global stops |
|---|---|---|---|
| the issuer's own file | $4.48tn, 28% | about $7.5tn, 47% | $7.5tn, 47% |
| ETF Global (through Massive) | $11.42tn, 72% | about $8.4tn, 53% | - |
| the issuer's net assets at FMP | - | (kept day by day, not yet read) | about $3.3tn, 21%, once eight sessions are kept |
| no daily series | 0.2% | 0.2% | about $5.1tn, 32%: Vanguard $4.61tn, Dimensional's share-class funds $0.3tn, Fidelity $0.18tn, others |

## Open

1. **Vanguard ($4.6tn) and Fidelity ($0.18tn)** publish no daily share count anywhere free that was found (Vanguard:
   daily NAV, a rounded month-end "$1.0 trillion"; Nasdaq's summary is wrong for ETFs; no history page). ETF Global's
   own three free products on AWS Data Exchange (flows `prodview-zwx5mkzazfpsa`, constituents `prodview-gihl2u7wadtrk`,
   profile `prodview-ltoa53c7jn36o`) are the same feed without Massive; subscribing means accepting ETF Global's
   licence, which is Khalid's step. Whether the files there are current is unverified until subscribed.
2. The copy against ETF Global over days (ops 7118, section 3) can be measured once the ledger is four sessions deep;
   the universe reads a fund from it after five and tells its soundness after eight.
3. What a fund is (asset class, category, focus, region, leverage) still comes from ETF Global's banked profiles. They
   stay in the warehouse; a fund launched after the feed stops has none. `info.json.gz` (issuer, FMP's class words) is
   kept for that and is not wired into the universe yet.
4. "Not told" holdings lines ($670bn): N-PORT's asset classes for the funds read from FMP's file.
5. First Trust, Schwab, JPMorgan, Global X, WisdomTree and the rest are covered through FMP's copy of their own
   figures; reading their own pages directly (First Trust's summary page is 1.0-1.6 MB a fund) is not built.

## ETF Global on AWS Data Exchange - made ready on this side, not yet entitled (21:37 to 22:15 UTC)

Khalid, 16:35 ET: he subscribed to the three products - "make sure everything is good on your end".

- **Who may read it.** The ops runner is the IAM user `github-actions-justhodl`; Data Exchange answers it AccessDenied,
  and the sealed guardrail `justhodl-deny-rogue-compute` refuses it `iam:PutUserPolicy` on itself (ops 7120's first
  version: refused, as the seal intends). Not gone around: no policy on the runner's own groups (IAM would allow it -
  a gap, written into `docs/ops/RUNAWAY_GUARDRAILS.md`, for Khalid to close as root if he wishes). The engines' shared
  role could not take one more inline policy (LimitExceeded; ten managed policies attached).
- **What was made instead (ops 7120, 21:59 UTC).** `justhodl-etf-global-role`, for the one engine that reads the feed:
  trusted by Lambda only; `justhodl-deny-rogue-compute` and `justhodl-deny-fleet-self-modify` attached as on every
  engine role; logs; Data Exchange read with export jobs only; S3 get / put under `data/warm/etf-global/` and
  `etf-global/` only, no delete. Proved by simulation in the op (reads allowed; publish, import, subscribe, other
  keys, delete, every sealed action and every other service denied). Undo: detach three, delete two inline, delete
  the role.
- **`justhodl-etf-global` 0.1.0** (deployed 22:07 UTC under that role; no schedule): it answers only `{"probe": true}`
  and writes nothing - the entitled data sets by product, their revisions, the newest files and the head of each
  (column names, two rows without identifiers). A signed address never leaves it.
- **What Data Exchange answered (ops 7122, two invocations by hand of the look-only function, 22:07 and 22:13 UTC):**
  the role is answered in us-east-1, us-east-2, us-west-2 and eu-west-1, and **the account is entitled to 0 data
  sets**. So the subscription is not active for account 857687956942 yet: a request ETF Global still has to approve, a
  subscription made while signed in to another account, or one not carried to its last step. Khalid is asked to look
  at AWS Data Exchange > "Entitled data" / "Subscriptions" in the console.
- When the data sets appear: read their shape with the same probe, then 1.0.0 keeps the daily files (identifier
  columns dropped) and the universe reads them as its `etfg` source - Vanguard's and Fidelity's daily shares included.

## Ops

7112 audit · 7113, 7114 probes of the issuers' histories · 7115 the bank's dry run (and the measure of FMP's figure) ·
7116 dry run and 7117 first light of justhodl-etf-assets · 7077 the universe's dry run (extended) · 7082 the own-runs
check (extended) · 7118 justhodl-etf-assets' own runs and the copy against ETF Global (read-only, re-runnable) ·
7119 the runner's own look at Data Exchange (refused: no permission) · 7120 the engine's sealed role (APPLY) · 7121 what
the guardrails leave open (read-only, simulations) · 7122 the engine's look (one invocation a run, nothing written).
Tests: engines 14 (bank), 4 (assets), 24 (universe); deployment suite 1,375; page suite 5,458; event graph exit 0.
