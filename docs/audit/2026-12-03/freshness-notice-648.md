# The freshness notice "648 new stale key(s)" - 2026-12-03

Khalid sent the morning e-mail from `justhodl-fleet-freshness-monitor` (07:59 UTC): "Freshness: 648 stale", five
documents marked "Content is not valid JSON". Everything below was read with read-only ops; the fix was run whole
against the real bucket before its deploy, with every write and notice caught in memory.

## 1. What the notice was (ops 7198, 7199)

| | |
|---|---|
| "648 new" | The monitor runs once a day and remembered what it had announced for 4 hours, so every standing row was "new" every morning: 640 on 12-02, 641 on 12-01, between 634 and 731 for two weeks (the high days are Mondays). |
| Really changed since the day before | 14 documents turned stale, 6 recovered. None written by an engine that carries the Massive stand-in. |
| "Not valid JSON" (5) | Sound documents stored packed (gzip): the three money-flow map files, industry-case, the World Bank state file. The monitor read the packed bytes as text. |
| The flat limit | 26 h x 1.5 = 39 h for every document. 154 engines pause longer than a day between runs (99 run on weekdays, 44 weekly, 7 monthly or longer). |
| Limits set by hand | 17 documents were held to 2-14 hours, set when engines ran every 30 minutes. |
| No date of its own | 272 documents carry no timestamp field; 37 were too large (over 3 MB) to be read whole. All counted as "stale". |

Against each engine's real schedule (EventBridge rules and Scheduler, read live), the 648 were: 222 inside their own
engine's schedule, 200 with no known writer, 148 overdue or absent with a live schedule, 78 belonging to engines
with no schedule or a switched-off one.

## 2. What is really wrong (ops 7200, 7201) - none of it new, none from the Massive rewiring

Engines whose every run fails (CloudWatch counts; each failed run is retried twice, so three runs a day):

| Engine | Main document last written | Why |
|---|---|---|
| justhodl-share-flows | 68 days | its input (capital structure / SEC acquisition) is older than 48 hours: refuses |
| justhodl-estimate-revisions | 54 days | "Original received calendar required" |
| justhodl-research-backtest | 52 days | a required input is too old; fails after 855 s, three times a day |
| justhodl-dark-pool | 47 days | "One or more planned sources failed" |
| justhodl-causality-scanner | 43 days | runs into its 600 s limit at 1.9 GB, three times a day |
| justhodl-feed-catalog | 15 days | fails every run (18 of 18 in three days) |
| justhodl-signal-genealogy | 36 days | fails every run (18 of 18) |
| justhodl-positioning-analog | 39 days | fails every run (18 of 18) |
| justhodl-cryptoquant | 8 days (since 11-25) | CryptoQuant answers HTTP 403 on 47 of 54 measures: the plan no longer allows them |
| justhodl-signal-fabric | 3 days (since 12-02) | "Complete Fabric output exceeds bound": its output outgrew its own size bound |

Engines that run without failing and publish nothing: justhodl-crypto-funding (85 days: a missing `import math`, 0 of 10
coins every run; not revived - OKX's API agreement allows personal use and bars showing its data to others, and the
engine asks under a browser's name), justhodl-sec-10kq (17 days: "publication refused"), justhodl-china-liquidity
(21 days: "Undeclared provider request"), justhodl-catalyst-clusters (67 days: no input positions),
justhodl-position-sizer and justhodl-ticket-ai-rationale (64-66 days; private figures, counts only).
Some days only: justhodl-port-cargo ("Whole provider acquisition failed" - the provider), justhodl-families-feed
(11-30 to 12-02, clean again 12-03).

Also found: the Telegram copy of the notice fails to deliver (only the e-mail arrives); the bucket's engine list
(`data/engine-manifest.json`) was from 2026-10-17 and did not know 117 documents.

## 3. What was changed

- `justhodl-fleet-freshness-monitor` 3.1.0: packed documents are unpacked; documents up to 16 MB are read whole;
  a document may reach its limit, or 15 hours after the next scheduled run of the engine that writes it, whichever
  is later (never tighter); the notice names what became overdue since the run before, says how that engine's own
  runs ended over three days, gives the open total, and once a week lists what is still open, failing engines
  first. Time limit 600 s. States and fields of the published report are unchanged. 25 engine tests.
- `justhodl-engine-registry` 1.1.0: a Scheduler entry carries its expression and time zone (390 entries).
- ops 7204 (APPLY, once): the bucket's engine list is the repository's (945 engines, 1,564 documents).

Dry run on the real bucket (ops 7203): fresh 935 -> 1,072; "not valid" 5 -> 0; findings 394 of 1,628 tracked, 153 of
them written by an engine with a live schedule; the notice would have read "Freshness: 7 new, 394 open, 77 cleared"
followed by the failing engines (signal-fabric, cryptoquant, feed-catalog, signal-genealogy, positioning-analog,
causality-scanner).

## 4. Left open

- The ten failing engines and the silent ones above: repair or retire, one at a time.
- Write-only-when-changed engines leave no trace of a clean run: a heartbeat per engine would let the monitor tell
  an unchanged source from a skipped write.
- An upload of the engine list outside run-ops.yml.
- The error monitor's 15-minute window (it runs once a day too).
