# Plumbing stress: what the system lacked, and what was added (2026-12-06)

Khalid, 2026-12-06 11:45 CT: "What other data can we add to my system that would detect plumbing stress? Scan my system
and add all the data that my system dont have that would detect plumbing stress".

## The scan (ops 7255, 7256, 7257, 7258 - all read only, re-runnable)

- 85 plumbing-related engines; 72 wrote a document in the last three days. The provider banks hold the New York Fed's
  markets data (rates with percentiles, repo and reverse-repo operations, securities lending, swap-line operations),
  its research files (haircuts, dealer fails, the survey repo rate), the OFR's short-term funding monitor (442 series)
  and hedge fund monitor (497), the Fed's data download (H.4.1, H.8, CP, SCOOS, SLOOS, Z.1 ...), FiscalData (33
  endpoints), BoE, BoJ, FDIC, CMDI. The warehouse serves 86 of 104 Federal Reserve plumbing series probed, current.
- **Not held at all:** the New York Fed's Reserve Demand Elasticity; the Federal Reserve's daylight overdrafts.
- **Held, read by no engine:** the OFR hedge fund monitor's Form PF, Treasury-futures and dealer-survey series - and
  495 of its 497 series were up to three months behind the source (only the sponsored-repo pair was refreshed daily);
  the Fed data download and FiscalData banks have no reader either.
- **Broken:** justhodl-treasury-noise publishes `ok: false, "no CMT data"` (its schedule is off). Not edited: the curve
  gauge below is computed beside it.
- **Stale:** data/ici-flows.json (generated 2026-11-21); the FINRA bank's source files (2026-08-25).
- **Cannot be added from a free official source:** the cross-currency basis (the dollar-funding engines mark it
  unavailable; the BoJ bank has no forward or swap series); uncleared bilateral repo (the OFR collects it and does not
  publish it); prices of every Treasury security (Treasury's FedInvest answered our honest client's form request with
  403; the page itself answers; not chased); Cleveland Fed's systemic risk indicator links only its pre-2017 workbook.

## What was built

| Piece | What it does |
|---|---|
| `justhodl-plumbing-sources` 1.0.0 (13:25 UTC daily) | Bank. Four requests a day: the New York Fed's RDE workbook, the Board's three daylight-overdraft files. Writes `data/warm/plumbing-sources/` only when figures changed; a file that does not read as expected, or a tenth shorter, is refused. |
| `justhodl-ofr-stfm` (`ofr_refresh.HF_DATASETS`) | The daily refresh now covers the hedge fund monitor's four datasets (ficc, tff, scoos, fpf), not the sponsored-repo pair alone. |
| `justhodl-plumbing-gauges` 1.0.0 (13:50 UTC daily) | Reads the warehouse only and writes `data/plumbing-gauges.json`: thirteen gauges, each its whole record with a grade for every reading, its named stresses and every stretch above normal. No provider asked; no score made of them. |
| `jh-plumbing-gauges.js` on `plumbing.html` | The block "More plumbing gauges", right under the composite: four groups of tiles, one gauge open with its chart. |

The thirteen: reserve demand elasticity (2010-), daylight overdrafts peak and average (1994-), Treasury curve's
distance from a smooth curve (1996-), leveraged funds' short Treasury futures and their four-week change (2013-),
hedge funds' leverage, repo borrowing against net assets, financing due within a day, relative-value funds' leverage,
the ten largest funds' share of repo borrowing (2013-), dealers tightening terms and hedge funds' use of leverage from
the SCOOS (2011-).

Grading (gauge_math): `times` - against the usual value of the year before, with a five-year-high rule and extreme
kept for a five-year high; `record` - top quarter / top tenth or new high of the whole record (slow build-ups);
`floor` - fixed steps in the gauge's unit; `band` - the New York Fed's own bands around zero.

## First readings (first light 2026-12-06 18:40 UTC, ops 7260)

Five of thirteen above normal: daylight overdrafts peak HIGH ($9.41bn, 1.53x normal), hedge funds' leverage HIGH (2.52x,
top tenth of its record), reserve scarcity ELEVATED (-0.33; two thirds of the New York Fed's estimates below zero since
May 2026 - it read like this from August 2018, a year before the September 2019 repo spike), curve dislocation ELEVATED
(10.3 bp, 1.82x normal), hedge funds' repo borrowing ELEVATED (61% of net assets). Known dates read as published:
overdrafts' most ever $275.6bn in the two weeks to 8 October 2008; reserve scarcity extreme through September 2019;
the basis trade fell 17% in the four weeks to 31 March 2020; dealers tightening +78% in the June 2020 survey.

## Runs by hand (disclosed)

ops 7260, once, 18:39-18:41 UTC: justhodl-ofr-stfm (41 s; 495 hedge-fund-monitor series written), justhodl-plumbing-sources
(4 s; four requests), justhodl-plumbing-gauges (23 s). ops 7260 is never re-run as a check; ops 7259 (dry run) and
ops 7261 (live browser proof) are the re-runnable ones. ops 7260 also declared the two schedules in the bucket's schedule
manifest (previous copy under backups/schedule-manifest/20261206T183946Z/) and brought the bucket's engine list level
with the repository's.

## Taking it back

Switch off the two Scheduler entries (justhodl-plumbing-sources-daily, justhodl-plumbing-gauges-daily) and remove the
`<section id="plumbing-gauges">` line and the script tag from plumbing.html; nothing else on the page reads the
document. `HF_DATASETS = ("ficc",)` restores the OFR bank's narrower refresh. Nothing is deleted.

## Licences read

New York Fed Terms of Use: content may be used, copied and distributed for personal or business purposes with its
attribution line (carried in the bank's document and on the page). Federal Reserve Board and OFR: US-government works.

## The same day, later: twenty-three gauges, and their charts at the top of the page

Khalid, 14:29 ET: "now put a chart for every single metric at the top of the page dating back as far as that metric
goes and also put a chart that combines all of them and improve the visual that sum up all of them. also i think you
should add DXY, and ice bank of america semi worst from fred , also btp bund". 14:36 ET: "also add united states repo
rate, overnight spike signal stress and 4 week treasury secondary market a huge spide signal stress , german 10 year
minus italian 10 year, Claims on euro-area residents in foreign currency".

Reading taken: the block moves to the top of plumbing.html (above the glance and the composite); every gauge gets a
chart of its whole record; one chart combines all of them month by month; today's summary becomes four counts and a
strip of one cell a gauge. "German 10 year minus Italian 10 year" is the BTP-Bund gauge read the other way up: one
gauge, named for both.

Ten gauges added (justhodl-plumbing-gauges 1.1.0, contract plumbing-gauges.v2), every one from series the warehouse
already kept - no new provider, nothing paid:

| gauge | series | record from | graded |
|---|---|---|---|
| US repo rate spike | repo board's overnight Treasury repo rate less the middle of the Fed's target | 20 Feb 1998 | +15 / +30 / +100 bp |
| 4-week bill spike | DTB4WK less the target (DFEDTAR, then the middle of DFEDTARL-DFEDTARU) | 31 Jul 2001 | either way: +15/+30/+60 or -75/-125/-175 bp |
| Dollar index (DXY) | rebuilt from the six H.10 rates with the index's own weights | 4 Jan 1999 | thirteen-week rise of 5 / 8 / 12% |
| IG, high-yield, CCC, euro high-yield, EM corporate yield to worst | ICE BofA ...SYTW from FRED | 1996-1998 | times its normal of the year before |
| BTP-Bund | repo board's banked daily history to 1 Oct 2026, then Italy's yield less the Bundesbank's | 1 Mar 1991 | times normal, at least 50 bp above it |
| Eurosystem FX claims | AUX_FX_EA of the dollar-shortage document (ECB weekly statement) | 1 Jan 1999 | times normal, at least 5 bn above it |

At first light (ops 7267, 20:23 UTC): 9 of 23 above normal - overdrafts peak and hedge funds' leverage HIGH; reserve
scarcity, curve dislocation, the four-week bill (+23.5 bp over the target), the dollar (+5.6% in thirteen weeks), IG
and CCC yields to worst, hedge funds' repo borrowing ELEVATED. October 2008 in the combined view: 12 of the 13 gauges
that had a record stood above normal, six of them extreme; the repo rate was the one that did not spike.

Proof: ops 7266 (dry run from the checkout), ops 7267 (APPLY ONCE - one run of justhodl-plumbing-gauges by hand, 46 s,
disclosed; never re-run), ops 7268 (live browser proof, re-runnable). The document is 2.4 MB, 390 KB over the wire.
The previous document is kept under backups/plumbing-gauges/20261206T202338Z/ in the private bucket.

Worth knowing: the dollar index lags by the Fed's own publication (a week or two); yields to worst carry the level of
rates as well as credit, so they also rise when the Fed raises rates; the repo-rate gauge reads a spike only - in
late 2008 repo rates fell far below the target and the gauge reads normal; on a phone this page's section numbers
differ from the desktop's (the numbering reads blocks by size) - that was so before today, and the block is pinned
to 1.11 at every width.
