# Spend governor - the enforced monthly AWS cap

`justhodl-spend-governor` (ops 6519-6524, 2026-10-16) enforces the AWS Budget
**JustHodl-Monthly-Hard-Cap-600** ($600 since 2026-12-30). The budget amount is the single source of truth: change the amount in
the AWS Budgets console and the governor follows it on its next tick.

AWS has no native hard cap. Budget Actions can only attach IAM/SCP policies or stop EC2/RDS: they cannot stop
scheduled or event-driven Lambda invocations (the bulk of this account's spend), and they fire after the
money is spent. Billing data also lags up to a day, and storage, site traffic and alarms keep billing when
everything is stopped. So the governor acts on lines computed **below** the cap.

## How it decides

```
reserve   = residual/day x days_left + baseline/day x 0.5 day (what no meter sees) + $10 + support_month_usd (v1.8.0)
freeze_at = cap - reserve                (never below 50% of the cap)
brake_at  = freeze_at - max($15, 1 day of baseline), never more than the rest of the month can cost, at least $3
```

* **MTD** = max(Budget ActualSpend, Cost Explorer month-to-date + what this hour's meters saw and the bill has not: v1.8.0). Cost
  Explorer is read every 6 h ($0.01 a request), usage types once a day.
* **baseline** = median of the last 14 complete days (a multi-day spike cannot drag it).
* **residual** = median (v1.8.0; the minimum before) over the last 7 days of the usage types that keep billing when everything is stopped
  (storage, data transfer for the site, hosted zones, alarms, keys, secrets).

| Stage | Trigger | What it does |
|---|---|---|
| NORMAL | MTD below brake_at | nothing; a daily email when the month is on pace to exceed the cap |
| BRAKE | MTD >= brake_at | pauses engines in three steps (v1.9.0, `pause_order.json`: background work, ordinary engines, then charts, picks and daily pages) + `brake_always` (justhodl-ai, student-rsi, factory-grader); suspends SageMaker async endpoints to zero; deletes real-time endpoints (config kept); stops SageMaker jobs, notebooks, Studio apps; stops EC2, RDS; pauses App Runner; scales ECS to 0 |
| FREEZE | MTD >= freeze_at | reserved concurrency 0 on every non-exempt function, event source mappings disabled, everything in BRAKE |
| FUSE | any time | a single function burning >= $20/day over the last hour, still invoking in the last 20 min, with the fleet far above normal, at two consecutive checks 0.8-3 h apart, is throttled |
| FAST FUSE (v1.1.0) | a sustained-runaway alarm goes to ALARM | within seconds: every function burning >= $20/day over the alarm's 15 minutes, carrying >= 10% of the fleet's burn, and at that rate in each 5-minute bucket (a burst that ended never qualifies) is throttled - top 5 per alarm, held as FUSE |

BRAKE/FREEZE hold until **the 1st of the month (UTC)**, **a budget raise**, or **an operator release** -
never because the moving lines drift. FUSE holds survive the 1st and are only lifted by an operator, because
a new month does not fix a runaway.

Every change is written to a ledger with its BEFORE value and restored exactly. If something a human set
during a freeze differs from what the governor left (e.g. concurrency changed), the human change wins and is
left alone. While FROZEN the hourly tick re-applies drift (a new deploy, RDS auto-restart).

Exempt by default: `justhodl-spend-governor`, `justhodl-guardrail-notify`, `justhodl-supabase-keepalive`
(Supabase pauses after 7 idle days and login breaks), `justhodl-dr-snapshot`.

## Where things live

| What | Where |
|---|---|
| Engine | `aws/lambdas/justhodl-spend-governor/` (role `justhodl-spend-governor-role`, reserved concurrency 1) |
| Triggers | Scheduler `justhodl-spend-governor-tick` `cron(7 * * * ? *)`; SNS `justhodl-spend-governor` (AWS Budgets notices -> tick; CloudWatch alarms `justhodl-runaway-*`, `justhodl-event-breaker-open`, `justhodl-s3-live-bucket-size` -> fast fuse) |
| Runaway alarms (ops 6541) | `justhodl-runaway-concurrency` (account avg > 100 for 3x5 min), `justhodl-runaway-invocations` (> 8,000 per 5 min, 3x), `justhodl-runaway-duration` (> 20M ms per 5 min, 3x) - normal Sep 15-Oct 11 never held above 17.7 / 5,303 / 4.8M for 15 min; the Oct 12 storm held 760 / 35,302 / 227M |
| State | `s3://justhodl-ops-private-857687956942/spend-governor/state.json` (private, versioned) |
| Control | `s3://justhodl-ops-private-857687956942/spend-governor/control.json` - `mode` (monitor/enforce), `cap_overrides` per month, `exempt_functions`, `exempt_prefixes`, `brake_always`, `thresholds` |
| Audit | `spend-governor/events/<YYYYMMDDTHHMMSS.ffffffZ>-<kind>.json` (every escalation, restore, fuse trip, cap, anomaly, hold; microsecond stamp since v1.4.2 so same-second events never collide). Relayed hourly into GitHub issues by `.github/workflows/governor-alerts.yml` |
| Alerts | SNS `justhodl-fleet-alerts` (email + Telegram) and the Budget's own emails at 50/80/90/100% and forecast 100% |
| Dead-man alarms | `justhodl-spend-governor-heartbeat` (no tick for 3 h), `justhodl-spend-governor-errors` |
| Kill-switch canary | `justhodl-spend-governor-canary` - the only function `{"action":"selftest"}` may throttle |

## Operating it

Raise or lower the cap: AWS console -> Billing -> Budgets -> JustHodl-Monthly-Hard-Cap-600 -> edit amount.

Direct invokes (from an ops script, or the AWS CLI with account credentials):

```bash
# status (read-only)
aws lambda invoke --function-name justhodl-spend-governor --cli-binary-format raw-in-base64-out \
  --payload '{"action":"status"}' /dev/stdout
# what a FREEZE would touch (read-only)
aws lambda invoke --function-name justhodl-spend-governor --cli-binary-format raw-in-base64-out \
  --payload '{"action":"plan","stage":"FREEZE"}' /dev/stdout
# release everything the cap holds and stay released for 24 h
aws lambda invoke --function-name justhodl-spend-governor --cli-binary-format raw-in-base64-out \
  --payload '{"action":"restore","suppress_hours":24}' /dev/stdout
# run the fast fuse now, exactly as a runaway alarm would (it only throttles sustained burners)
aws lambda invoke --function-name justhodl-spend-governor --cli-binary-format raw-in-base64-out \
  --payload '{"action":"fast_fuse"}' /dev/stdout
# release one runaway-fuse hold after the cause is fixed
aws lambda invoke --function-name justhodl-spend-governor --cli-binary-format raw-in-base64-out \
  --payload '{"action":"restore","include_fuse":true,"only_ids":["justhodl-xyz"]}' /dev/stdout
```

To keep an engine running through a freeze, add it to `exempt_functions` in `control.json`
(a one-off release during a FREEZE is re-applied by the next tick).

## Do not

* Do not complete the `JustHodl-Budget-Exceeded-Deny` Budget Action that another lane started on 2026-10-16
  (it failed AccessDenied; the policy exists unattached). Attached to `lambda-execution-role` it would deny
  S3 writes while EventBridge keeps invoking every engine: the fleet would run, fail and bill. The governor
  supersedes it.
* Do not set reserved concurrency on `justhodl-spend-governor` other than 1, and do not put it on a hitched
  EventBridge rule.

## History

* 2026-10-12..16: miss-calibrator <-> event-coordinator loop, ~$450/day Lambda + S3 0.9 -> 145 TB of
  noncurrent audit copies; Oct 12-16 cost $2,369 vs ~$21/day normal. Fixed by ops 6520/6521 (see
  docs/EVENT_BUS.md; forensics in ops 6530/6531 reports).
* v1.0.3 (2026-10-17): a failed lever keeps the service's error message in the ledger (`error_msg`), and the
  SageMaker async scale-down is decided on the endpoint's current state (ops 6525 left
  `smasync:endpoint/jh-owned-coder-async/variant/owned` failed with a bare ValidationException). The message
  was "User is missing the following permissions: cloudwatch:PutMetricAlarm, cloudwatch:DeleteAlarms" -
  Application Auto Scaling checks the CALLER for the scaling policy's alarms; ops 6542 granted them.
* S3 egress (~$4.70/day of the normal ~$21/day; ops 6543, 2026-10-17): website data traffic, not engines. Oct 10: ~15 GB/day of internet GETs (Cloudflare 10.9, direct-to-S3 browsers 3.4, the Actions runner 1.1); top files data/backlog.json, earnings-quality, estimate-revisions, share-flows, best-setups. On Oct 15 one Mac browser on Apple's relay network pulled data/best-setups.json straight from S3 at ~10.7 GB/day. Access logs deliver fine: EventTime-partitioned names carry no hour, so sample whole days.
* v1.1.0 (2026-10-17): fast fuse - runaway alarms reach the governor through SNS and sustained burners are
  throttled in seconds (`docs/ops/RUNAWAY_GUARDRAILS.md`). v1.1.1: every tick checks that the runaway alarms
  still exist, are enabled and still notify the governor; problems are e-mailed once a day.
* **$600 from 2026-12-30** (v1.9.1 below; v1.9.2 of 2027-01-01 changed no limit), $400 from 2026-12-25 to then (v1.9.0). October 2026 ran with `cap_overrides["2026-10"] = $3,500`; $600 from 2026-11-01 (budget
  `JustHodl-Monthly-Hard-Cap-600`, ops 6555; the -500 budget is retired by ops 6556).
* v1.2.0 (2026-10-20, Khalid: "never goes past $600 ... every engine once every 24 hours"):
  - **Diffuse-storm fuse.** The Oct 12-16 loop was one hot pair, but a storm spread over many functions each
    under `runaway_fn_usd_day` ($20/day) was invisible to both fuses. When the fleet burns >= `diffuse_fleet_usd_day`
    ($75/day, ~18x normal) and >= 3x its baseline, the hottest functions covering 60% of the burn (each >= $2/day,
    at most 30) are throttled: two strikes in the hourly path (now checked every 2 h, `fuse_interval_h`), and in
    the fast path when every 5-minute bucket of the alarm window stayed hot. Alerts say "diffuse storm".
  - **Cadence sentinel.** Once a day the governor lists every enabled scheduled rule and Scheduler schedule and
    checks it with `cadence_core` (the same rules as `tests/deployment/test_cadence_floor.py`). Anything that can
    fire more than once on a day is retimed to a daily expression (enforce mode, `cadence_enforce`), recorded under
    `state.cadence.fixed`, and e-mailed. Undo one: `{"action":"cadence_restore","names":["<name>"]}` and add
    `"<kind>:<name>"` to `control.json cadence_exempt`. The governor's own hourly tick is exempt by construction.
    Manual run: `{"action":"cadence_check"}`. Rights: ops 6555 (events/scheduler list+retime, PassRole to the
    Scheduler role only).
  - **Egress alert.** The last complete day's data-transfer-out above `egress_alert_usd_day` ($5 = ~55 GB) is
    e-mailed once a day (the October site leak was ~118 GB/day, invisible under the Lambda storm).
  - The once-a-day rollout itself: ops 6552-6554 (341 triggers retimed/disabled, 8,081 -> 759 scheduled
    firings a day, plan in `config/cadence-plan.json`, backups in `backups/cadence-floor/`).
* v1.3.0 (2026-10-20, Khalid: "any engine or events that cause $50 in a month shuts down automatically and
  inform me and won't turn on again unless I manually turn it on and address the issue"):
  - **Meter.** Every hourly tick (not while frozen) reads each function's Invocations since the last read, then
    Duration for the ones that ran, and adds duration x memory x list price + requests to `state.meter.mtd`;
    the first read of each day re-reads the whole month so late metric points cannot drift it. ~$0.01 a read
    (~$8/month). The fuse reuses the same read, so its own hourly metric reads are gone.
  - **Engine cap (kill switch).** A function whose month-to-date Lambda cost reaches `engine_cap_usd_month`
    ($50; per-function overrides in `control.json` `"engine_caps": {"justhodl-x": 120}`, 0 = uncapped) is held
    at concurrency 0 under ledger stage **CAP**. CAP outranks BRAKE / FREEZE / FUSE (an entry already held is
    upgraded, `capped_from` kept) and **no automatic path lifts it**: not the 1st of the month, not a budget
    raise, not `{"action":"restore"}` (even with `include_fuse`), not a stage change; a hand change of the
    concurrency is re-held on the next tick. Khalid is e-mailed "ENGINE SHUT DOWN: <engine>" with the amount
    and the exact release command. Release, after the cause is fixed:
    `{"action":"release_cap","function":"<name>","confirm":"<name>","reason":"..."}` - restores the exact
    previous concurrency and the counter starts again from zero for that engine (`mtd_at_release`).
    `{"action":"caps"}` lists held engines, overrides, releases and the month-to-date top 25;
    `{"action":"meter"}` forces a read; `{"action":"cap_selftest"}` round-trips the switch on the canary.
* v1.4.0 (2026-10-20, Khalid: "put a system in place to detect anomalies and fix them automatically"):
  - **Anomaly sentinel.** The meter keeps a per-day record (invocations, cost) per function for 14 days. Every
    metered window each engine is compared with the median of its own days: more than 3x a normal day's
    invocations (floor 200) or cost (floor $1) in one window, or any window >= $5, is anomalous; a new engine
    with under 3 days of history gets 3x more room. Two anomalous windows in a row (one if >= $5) hold the engine
    at concurrency 0 under ledger stage **ANOM** with a 6-hour cooldown and an e-mail; after the cooldown it is
    released by itself (e-mailed again). The third hold in a month becomes a **CAP** hold (manual release). Error
    storms (>= 10 errors and >= 50% of runs failing in a window) are e-mailed once a day, not held.
    `{"action":"release_anomaly","function":F}` ends a cooldown early; `{"action":"anomaly_selftest"}` proves the
    path on the canary. Tunables: `thresholds.anom_*` in control.json.
  - What it does NOT see: S3 request / storage charges an engine causes (the Oct 12-16 S3 balloon is bounded
    by the lifecycle rule Khalid disabled on Oct 19 and watched by the bucket-size alarm -> fast fuse), and
    the exempt control plane (the governor itself, guardrail-notify, supabase-keepalive, dr-snapshot).
* 2026-10-16 22:53 UTC: Khalid chose to FREEZE the rest of October (ops 6525, `{"action":"force","stage":"FREEZE"}`):
  914 Lambdas + the owned SageMaker async endpoint held; the 2026-11-01 00:07 UTC tick restores them.
* 2026-10-19: ops 6545 proved the freeze live (922 of 926 Lambdas at 0, only the 4 exempt ran in 24 h; 19 lane
  changes during the freeze were re-held by drift, the slowest after 28 min). On Khalid's instruction the 11
  scheduled GitHub workflows that touch AWS were disabled too; `.github/workflows/freeze-resume.yml` re-enables
  them 2026-11-01 (00:23, retries 03:23/06:23 UTC) only once this governor reports a stage other than FREEZE,
  then disables itself. One-command check from Git Bash: `scripts/justhodl-engines-off-check.sh`.
* Normal run-rate before the loop was ~$24/day (~$730/month) - above $500. Cuts shipped 2026-10-16:
  justhodl-ai caches Cost Explorer 6 h (~$1.6/day), fleet-error-monitor hourly v1.2.0 (~$5.5/day).
  If the run-rate still exceeds ~$16/day the governor will BRAKE late in the month.

## v1.5.0 (2026-10-20) - storage fuse: brakes for the bucket itself

Khalid: ~500 GB on data.html must never be erased; anomalies must not run the bill up.  Lambda storms stop within
~2 h (fuses, $50 cap); old copies are capped at 10 per file by the bucket-wide lifecycle rule (ops 6571); what is
left is a writer creating millions of new objects.  Once a day (first tick at or after 05:00 UTC, when the free daily
S3 metrics of the previous day are in; retried hourly until they are), `storage_fuse.py` assesses the live bucket:

| Level | Condition (growth over the last complete day) | Action |
|---|---|---|
| warn | >= `storage_warn_gb` (150) or `storage_warn_pct` (20%) or `storage_objects_warn` (500k objects) | event `storage-growth` (an issue for Khalid); nothing held |
| trip | >= `storage_trip_gb` (500) / `storage_trip_pct` (50%) / `storage_objects_trip` (2 M), or a warn day right after a warn day | the engine that wrote that day's files (v1.7.0: from the access log; by Lambda cost until v1.6.1 and as the fallback) held under CAP (manual `release_cap`); event `storage-fuse` |
| second | a trip the day after a trip | bucket versioning SUSPENDED (no new old copies; every existing object and version untouched), up to three more engines that wrote at least 20% of the day held; event `storage-fuse-versioning`; `{"action":"storage_restore","confirm":"versioning"}` re-enables |
| spend | yesterday's S3 service cost (Cost Explorer by SERVICE, one $0.01 call a day) >= `s3_usd_day_alert` ($10) | event `s3-spend` |

Current objects are never touched by anything here or by the lifecycle rules.  Monitor mode reports and holds
nothing.  Actions: `storage_check` (dry by default: evaluate and report, record nothing), `storage_selftest`
(six scenarios through the pure logic + the live read path), `storage_restore`.  Rights: ops 6572 (ListMetrics;
Get/PutBucketVersioning on the live bucket only).  State: `state.storage` {day, days (30), warn_days, trip_days,
versioning, s3_usd, last}.  The weekly ~140 GB Monday write (census 2026-10-20) sits under the warn line by design.

## v1.5.2 (2026-10-23) - the storage fuse waits for a complete day

The daily S3 metrics for one day land type by type over several hours. The first tick after 05:00 UTC on Oct 21 and Oct 22
read the previous day as one storage type (173.7 GB) and no object count against a ~1,040 GB bucket, assessed it as
-864 GB / -83% and recorded it; the complete point replaced it a day later. A real +500 GB day would have read as -364 GB,
so the fuse was blind on exactly the day it assesses. Now a day is assessed only when its object count is in and it carries
as many storage types as the fullest other day in the 6-day window (`storage_fuse.partial_reason`); otherwise the tick
answers `partial point for <day> (... missing) - waiting for the complete day` and retries hourly like a missing point.
`{"action":"storage_selftest"}` lists `live.partial`. Nothing else changed: levels, holds and versioning as in v1.5.0.

## v1.5.1 (2026-10-20) - per-service daily spend lines

The same daily Cost Explorer call (by SERVICE) now checks every service against a line: S3 `s3_usd_day_alert` ($10),
`svc_alert_sagemaker` ($2), `svc_alert_cloudwatch` ($4), `svc_alert_dynamodb` ($2), `svc_alert_ec2` ($1),
`svc_alert_lambda` ($15), `svc_alert_transfer` ($3), anything else `svc_alert_other` ($5); tax and credits are skipped.
Any breach -> one notice a day + event `service-spend` (an issue for Khalid). State: `state.storage.svc_usd` (14 days).
This is the slow second check (a day late) behind the hourly Lambda fuses; it is the one that sees SageMaker, EC2,
DynamoDB, CloudWatch or a brand-new service start to bill - the classes the sealed IAM denies (ops 6578/6579) are
meant to make impossible in the first place.


## v1.5.3 (2026-11-01) - the budget figure is checked against the month at rollover

At 2026-11-01 00:07 UTC the first tick of the month did exactly what it should - closed October, restored the 904
functions Khalid had frozen on Oct 16 - and then re-froze all 904 of them (issue #131: "MTD $1176.94 >= freeze line
$559.55 (cap $600.00)"). The $1,176.94 was **October's** total: AWS Budgets rolls a monthly period over hours after
midnight UTC (the Budget's `LastUpdatedTime` still read 2026-10-31 21:36 at 11:19 UTC on Nov 1), so `describe_budget`
answered last month's `ActualSpend` while Cost Explorer already showed $0.00 for November. `decide()` then held the
FREEZE "until the 1st, a cap raise, or an operator release" - and the 1st had just passed, so nothing automatic could
lift it; `freeze-resume.yml` (00:48 and 10:39 UTC) saw FREEZE and left the six GitHub jobs disabled.

Now (`governor_core.budget_actual_is_last_months`): in the first `budget_rollover_days` (2) of a month, a budget actual
more than `budget_rollover_lag_days` (3) days of baseline (floor $5/day) above what Cost Explorer has seen for the month
is ignored - MTD comes from Cost Explorer alone, `thresholds.sources.budget_actual_ignored` says so, and the tick log
carries the figure. Budgets and Cost Explorer read the same billing data with the same lag, so a genuine first-day
spend never opens that gap; the hourly meter, both fuses and the $50 engine caps are untouched. The deploy also carries
v1.5.2 (the storage fuse waits for a complete day), which never reached the account: its 2026-10-23 deploy failed the
existing-schedule guard because `config.json` declared the tick as `cron(7 6 * * ? *)` while the live schedule is
`cron(7 * * * ? *)` (hourly, exempt control plane in `config/cadence-floor.json`); `config.json` now matches the live
binding.

The Nov 1 freeze itself is not released by this version (a FREEZE is only ever lifted by the 1st, a cap raise or an
operator): `{"action":"restore","suppress_hours":24}`, then `freeze-resume.yml` (`mode=resume`) for the GitHub jobs.

**Released 2026-11-02 15:44 UTC (ops 6709).** Khalid's report that chart.html's ETF RESEARCH strip read "USD Unavailable"
for SPY traced back to this freeze (ops 6708: the windows were in the data but valid only until 2026-11-02 00:00 UTC, the
engines behind them held at concurrency 0). Guards before the release: the freeze was #131's (escalate-freeze 00:07:37,
MTD $1,176.94), nothing escalated / restored / forced since, MTD $30.70 below the BRAKE line $492.80, budget actual
$30.702 = Cost Explorer $30.7023 (Budgets had rolled over at 2026-11-01 15:59 UTC), v1.5.3 in enforce. The release was
`{"action":"restore","suppress_hours":0}` - no suppression was needed once the budget agreed with Cost Explorer: 904
restored, 0 failed, stage NORMAL. Read-back of all 914 functions: concurrency 0 only on the five CAP holds and
`justhodl-signal-registry-ingest` (the parked keep/delete item). `freeze-resume.yml` `mode=resume` then re-enabled the six
GitHub jobs and disabled itself. Issues #131, #133, #134 closed with the evidence. The fleet was dark for 39.6 h; every
engine catches up on its own daily slot.

## v1.6.0 / v1.6.1 (2026-11-03) - the trigger cap's shutdown lever

Khalid (2026-11-02): engines past the fleet-wide trigger cap are shut down and only he turns them back on.
`aws/shared/chain_guard.py` v2 refuses the start and writes one breach record per (day, source, target, rule) into the
DynamoDB table `justhodl-event-breaker`, then asks `{"action":"trigger_breach","breach_id":...}`.  The governor reads
the record (the evidence), holds every engine it names under stage CAP with `operator_hold` and the breach id
(`hold_under_cap`, the same lever as the operator hold), records a `trigger-breach` event (GitHub issue "TRIGGER CAP:
engines SHUT DOWN (manual release)" through governor-alerts.yml, plus e-mail) and marks the record applied; every tick
sweeps records still pending (the engine's direct call found the governor busy).  Nothing automatic lifts the hold -
not the 1st, not a restore, not a cap raise; `release_cap` does, one engine at a time.  Monitor mode records and holds
nothing.  The governor's role got `dynamodb Get/Put/Update/Scan/Query` on the table (ops 6717).

v1.6.1: the record's mark aliases every attribute name - `result` and `status` are DynamoDB reserved words, and the
live proof (ops 6718) caught a ValidationException after the hold had already landed; the alert is now recorded before
the mark so it reaches Khalid whatever else fails.  Proof on the real account (ops 6718, canary
`justhodl-spend-governor-canary`): admit at the depth cap -> breach record -> hold (reserved 0, ledger CAP) -> event
record -> issue #140 -> `release_cap` restored the canary exactly; a second breach the same day is not re-reported.

## v1.7.0 to v1.7.2 (2026-12-24) - the storage fuse holds the engine that wrote the files

Khalid, 2026-12-24 ("Yes, change it"): hold the engine that filled the bucket, not the one that costs the most.  On
2026-12-22 the bucket grew by about 570 thousand rows; the search index builder had written most of them, while the old
rule would have stopped the symbol directory, the dearest engine of the day.  **Unchanged:** every warn and trip line, how
many engines are held (1 on a trip, up to 3 on a second strike), the versioning step, manual `release_cap`, the exempt list.

How the writer is found (`storage_writers.py`), once, on a warn, trip or second-strike day:

1. The live bucket's own access log of that day is listed (500-700 thousand small files) and 3,000 of them are read, the
   largest counting most (priority sampling: unbiased, and a burst that sits in a few big files is not missed).
2. Per writer: successful uploads and copies plus delete markers.  A few files of each leading writer are looked at, and
   rewrites of files already at their 10 old copies are not counted, since they add nothing.
3. The day is judged by files or by size, whichever went further past its report line.
4. An engine is held only if it wrote at least 20% of what was added (`storage_writer_min_share`), never an exempt one,
   never one already held.

| What is found | What happens |
|---|---|
| an engine wrote it | that engine is held under CAP (manual release) |
| a GitHub workflow, another AWS identity, or many small writers | they are named in the event and the notice; no engine is held in their place; a second day still suspends versioning |
| the day cannot be measured (no log, no rights, no time) | **fallback:** the rule until v1.6.1, the dearest engine by Lambda cost, so a runaway is still stopped; the event says why |

v1.7.1: v1.7.0 answered right from the ops runner but ran out of time inside the governor (512 MB is a third of a CPU; ops
17106), so it fell back to the cost rule.  The list is now read with a pattern instead of the SDK's XML parser, and when
the clock still cuts it short the whole parts (each a random sixteenth of the day) are used.  v1.7.2: the lines of a batch delete, which carry no quoted address, are
counted too.

A warn day now names the writer too, a day before anything could be held.  `{"action":"storage_writers","day":"YYYY-MM-DD"}`
answers for any day, beside the old rule's answer, and holds nothing; `storage_selftest` reports `writers_log: readable`
while the log can be read.  About $0.01 a use.  Rights (ops 17106, read-only): ListBucket/GetObject on the log bucket's
`live/` prefix, GetBucketLogging and ListBucketVersions on the live bucket.

**Undo:** revert the v1.7.0 to v1.7.2 commits and deploy `justhodl-spend-governor`; then drop the statements `StorageWritersLog` and
`StorageWritersLive` from the role's `justhodl-spend-governor` policy (the policy as it was:
private bucket, `spend-governor/backups/role-policy-before-17106-*.json`).  To keep the code and only change how large a part an engine must
have written: `control.json` `thresholds.storage_writer_min_share`.

## v1.8.0 (2026-12-24) - the hour the bill cannot see, and a second guard outside AWS

Khalid, 2026-12-24: "make sure you strengthen its security and operations so no anomaly would ever drive my monthly spending above the
$600 max budget". Until v1.7.2 the brakes saw Lambda time within minutes but everything else a day late. Now:

| Way past the cap | What stops it | How fast |
|---|---|---|
| Engine burning Lambda time | fast fuse, hourly sentinel, $50 engine cap (unchanged) | 15 min to 1 h |
| Engine in a write or read loop on the bucket | `s3_live.py`: every tick samples the access-log files that arrived since the last look, prices them (archive copy included) and holds the writer as an anomaly (6 h; third time in a month under CAP): $5 an hour twice, or $10 at once | 1 to 3 h |
| Engine flooding the logs | alarm `justhodl-logs-ingestion-2gb-hour` now also reaches the governor, which holds the engine that wrote them | 15 to 30 min |
| Downloads from the bucket | the backstop (below): 30 GB an hour twice, or 100 GB at once: one address behind 60% of it is refused, otherwise public reads close; 6 h, third time in a month until opened by hand | seen in 1 to 2 h; closed at the next GitHub run |
| Spend not billed yet | metered dollars above the day's bill count toward the month at once (`unbilled_extra`), so BRAKE and FREEZE come the same hour | 1 h |
| The governor itself failing | the backstop asks it to run, else runs its code from outside on the same state | 2 to 3 h |
| Database read or written in a loop | the backstop reads its meters: $10 an hour twice or $25 at once freezes the fleet (restore by hand) | 1 to 2 h |
| Flood on an old API front door | every stage has a speed limit of its own (ops 17217: 20 a second, or five times its busiest) and the engines behind it their ceilings | at once |
| Engines in another region | the backstop sets them to zero and reports | 1 h |

**The backstop**: `scripts/spend_backstop.py`, in two places. The engine `justhodl-spend-backstop` (inside AWS, :37 every hour) looks at downloads and
the database; the GitHub workflow *Spend backstop* (outside AWS) checks the governor and the other regions, and takes the engine's checks over when it
has not looked for 2.2 hours. The workflow is timed hourly, but GitHub starts such jobs only every 4 to 8 hours (measured 2026-12-24), so it is asked four
times an hour and also follows every ops, deploy and site run. The engine's role may not change who reads the bucket: on a flood it e-mails at once and asks the
GitHub run to close; a database storm it stops itself. State and every value before a change:
`spend-governor/backstop.json` and `backstop-flow.json`. Run it by hand from GitHub Actions with `look` (reads only) or `open` (undoes a download closure now).

The hourly meter now asks CloudWatch only for engines that reported in the last 3 hours and compares the sum with the account's own total;
if 2% is missing it asks for every engine. The daily re-read from the 1st still covers all of them.

Checks that hold nothing: `{"action":"s3_watch"}` (reads the log now), `{"action":"logs_check"}`, `{"action":"storm_selftest"}` (a made-up write storm on
the canary: held, released, no trace). Thresholds in control.json: `s3_writer_usd_h`, `s3_writer_usd_hard`, `logs_fuse_gb`, `support_month_usd`.

Way back: `git revert` of this commit and a deploy of justhodl-spend-governor; disable the *Spend backstop* workflow in GitHub Actions; take the
governor's topic off the log-ingestion alarm. The limits of ops 17204 (ceilings on public engine addresses, 200 unreserved copies, old buckets
closed, support fee kept free) go back with `ops_17204_limits_on.py --undo`, the speed limits with `ops_17217_front_doors.py --undo`; the values before are in the private bucket.

Cheaper, same results: 97 plain Python engines run on arm64 (config.json `architectures`; back with `ops_17211_cheaper_processors.py --undo` and a
revert of 48154a18), the EIA and Polygon banks at half the memory (peak use under a third of it).

Proof: ops 17205 (2026-12-24): engine cap, run storm and write storm held and released on the canary, download fuse closed and opened on an
unused bucket. Ops 17210: ten engine backups and forty archived files equal to the originals.

### Later the same day - old access, old files (Khalid, 2026-12-24 16:00 UTC: "Do all three")

* **Old research files** (ops 17221): 241,373 files (345 GB) of 60 days and older in 17 folders move to the storage class that gets cheaper by itself
  when a file is not read; $2.41 once, about $3 a month less after 30 days, up to $5.94 after 90. Same address, same speed, nothing deleted. Undo:
  `ops_17221_old_research_files.py --undo` (the rules before: `backups/lifecycle/before-ops-17221.json` in the private bucket).
* **Old access** (ops 17222): 29 roles that nothing used hold no rights any more (the roles themselves stay), two old users without a key or password hold
  none either, and the old liquidity engine's role holds only what the engine uses. Undo: `ops_17222_old_access.py --undo`.
* **Our two regions only** (ops 17223): the engines' roles and the release sign-in may make or run nothing outside us-east-1 and us-west-2; reading,
  listing and stopping engines stay possible everywhere, so the backstop still sees every region. An engine that ever needs a third region: add it to
  `HOMES` in that script and run it again. Undo: `ops_17223_our_regions_only.py --undo`.

## v1.9.0 (2026-12-25) - $400, and engines paused in an order

Khalid, 2026-12-25: "Cut the justhodl aws cost and lock spending under $400".

* **The limit** is the AWS Budget `JustHodl-Monthly-Hard-Cap-400` (same subscribers as the -600 one before it); December also carries `cap_overrides["2026-12"]`. The
  daily alert is $20. Ops 17244 set both, after working out that the new lines alone paused nothing that day.
* **Three steps instead of one brake.** Between the brake line and the freeze line lie three lines; each pauses one group of `source/pause_order.json`: 1 background work
  (banks, walkers, censuses, back tests), 2 every engine nobody listed, 3 charts, prices, picks and daily pages. A step holds until the 1st, a higher limit or
  `{"action":"restore"}`. `{"action":"plan","stage":"BRAKE","step":1}` names who a step would pause. Pages keep showing what was last published.
* **Closer lines.** The brake gap is one normal day (at least $15) and shrinks to what the rest of the month can still cost, never under $3; half a day of spend that no meter sees
  is kept free (`lag_days` 0.5: Lambda and the bucket are metered hourly).
* **Quicker fuses.** One look over $2.50 holds an engine at once ($5 before; no engine's normal day passes $0.45); an engine that runs all day is measured against one normal day a look, not three;
  one look over $5 keeps it off until `release_cap` (`anom_perm_usd`), because three 6-hour holds could cost three times that. Bucket writers: $2 an hour twice or $4 at once. Fleet storm:
  $40 a day. Backstop: 60 GB at once; database $5 an hour twice or $12 at once.
* **Proof**: `tests/run_tests.py` runs whole made-up months hour by hour through the real handler, with the bill 18 hours late and the support fee booked last: the rest of December as it is
  ($367, nothing paused), every engine at 5.5 times its cost, $60 an hour from one engine on the 28th and on the last day, a slow leak, $15 a day that no fuse sees, January as it is and at four times.
  Every one ends under $400.
* **What no brake can stop**: storage, the support plan and the small fixed services (about $3 a day). They are kept free under the limit (`reserve`).

Way back: raise the budget's amount (the governor reads it every hour), or put `control-before-17244.json` back over `control.json` and revert this commit.

## v1.9.1 (2026-12-30) - $600 again

Khalid, 2026-12-30: "Raise it to $600", so that the features he asked for are not paused. It holds for every month until he says otherwise.

* **The limit** is the AWS Budget `JustHodl-Monthly-Hard-Cap-600`, a copy of the -400 one with the same five notices and subscribers (ops 18612); the -400 one is gone. No `cap_overrides`.
* **Nothing else moved.** The three pause steps, the freeze line and what is kept free under the limit follow the limit by the same formula. The $50 a month per engine, the hourly
  holds, both storm fuses, the bucket, log and storage fuses, the backstop and the six engines held by hand stay as they were in v1.9.0.
* **The daily notice stays at $20.** It is an e-mail, not a brake, and $600 over a month of 31 days is $19.35 a day.
* **Proof**: the made-up months of `tests/run_tests.py` run at both limits; each one ends under its own.

Way back: ops 18612 with the two names swapped, or edit the budget's amount (the governor reads it every hour).

## v1.9.2 (2027-01-01) - the anomaly baselines survive the month rollover

At 03:07 UTC on New Year's Day the governor held `justhodl-symdir` (2,359 invocations in the window) and `justhodl-edgar-insiders` (1,869) for six hours as anomalies
(#236), both with `baseline_days: 0` and the 600-invocation floor as their limit. Neither engine had changed: `meter()` cleared its whole record when the month key
changed, the per-day record (the last 14 complete days, what `anomaly_baselines` reads) with it, so the first windows of every month measured each engine against
the floor instead of 3x its own median day. symdir does a few thousand lookups an hour; it had been held this way once in December too (its `holds` count of 1).

* The per-day record now stays through the rollover (`meter()` carries `daily` over); month-to-date, the rates and the read counter still restart at zero.
* The month's anomaly record (`anomalies.holds`, the third-hold-becomes-CAP count) still restarts with the month, as before. The 6 h cooldown released both engines
  by itself at 09:07 (`anomaly-release` record); January's record counts one hold each for them.
* Proof: `tests/run_tests.py::test_anomaly_baselines_survive_the_month_rollover` (three days of record, a rollover, the baseline still has its days, an ordinary
  engine on the 1st is not a suspect). Nothing else moved; no control.json, cap or threshold changed.

## v1.9.3 (2027-01-01) - a lost record of normal days is read back

v1.9.2 kept the record of normal days from its own start on, but the month change of that night had already erased December's, and nothing put it back. So every engine was still measured
against the floor for an unknown engine (600 runs, $3 a look) for the rest of Jan 1, and `justhodl-symdir` was held a second time at 16:07 UTC for 654 runs that cost 3 cents ("0 days of history").

* **Every hourly look checks that the last 14 whole days are on record.** A missing one is read again from CloudWatch for every engine (runs and seconds by day), at most once a day, about two
  cents for all fourteen; a day that is there is never touched. Event `normal-days-read-back`. If CloudWatch can't be read, the floor still guards, as before.
* **A hold that was the guard's own mistake can be taken off the month's count**: `{"action":"release_anomaly","function":F,"false_alarm":"<why>","holds":n}`. It ends the hold if it still
  stands, lowers the count that makes the third hold permanent, and writes `anomaly-false-alarm` with the reason. By hand only; never for an engine under CAP.
* **No line moved**: three normal days of runs or one look over $2.50 still holds, $5 in a look still stays off, $50 a month still ends it.
* Proof in `tests/run_tests.py`: January 1 as it was (1,000 runs an hour and an empty record) holds nothing for five hours; 90,000 runs in an hour and a dear hour are held as before.

## A high download figure is read twice (2026-12-31)

At 04:37 UTC on Dec 31 the backstop mailed "81 GB left AWS in 1.0 hours". All 49,139 log files of that hour were read afterwards (ops 18613): it was 2.1 GB. The hourly look reads 400 log
files of one sixteenth of the log; the line of one 145 MB download of the Windows installer lay in a file of a few hundred bytes, was drawn, and stood for some 35 x 16 like it. The run from
GitHub looked again 90 seconds later, found an ordinary hour and closed nothing.

* A first figure of 30 GB an hour or more is now read again over all sixteen parts with 6,000 files (`s3_live.measure(whole=True)`), and that one counts. If that reading cannot be
  made, the first stands. The lines themselves (30 GB twice, 60 GB at once) did not move.
* When the engine has raised the alarm and the run outside finds an ordinary hour, it says so (`download-flood-over`), so an alarm no longer stands without an end.
* `{"action": "whole"}` on `justhodl-spend-backstop` makes the long reading by hand (reads only). The engine has 1,024 MB for it.
