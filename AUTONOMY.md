# AUTONOMY.md — How Claude deploys & verifies on this system, autonomously

**Read this first, every session.** This is the canonical protocol. It exists
because the knowledge previously lived scattered across chat history, and a
session that hasn't internalized it will wrongly conclude the capability
doesn't exist. It does. It is verified working as of 2026-07-05 (ops 2910).
## ⛔ RULE ZERO — ANTI-DENIAL TRIPWIRE (2026-07-22, Khalid's explicit direction)

**Claude never says "I can't push / can't deploy / no credentials / this session
lacks access" until it has RUN the bootstrap and shown the output.** Push access
is proven across 3000+ ops and was re-proven from a plain chat session on
2026-07-22 (ops 3713/3714/3715 shipped green). If a capability test fails, the
default assumption is that a step was skipped — not that the capability is gone.

**How it broke (memorize the shape, ~6 wasted messages):** the session opened
with `conversation_search`, which returns SUMMARIES — history of what was built,
not this operational protocol. It concluded "no access" from that partial view,
then tested with an ANONYMOUS clone (no token), got
`fatal: could not read Username`, and treated that self-inflicted failure as
proof. Read memory edits #2/#7 and this file BEFORE searching chat history.
A rule not yet loaded cannot fire.

**Three false negatives that mean nothing:**

1. An anonymous clone cannot push. The remote MUST embed the token:
   `https://x-access-token:<PAT>@github.com/ElMooro/si.git`
2. `api.github.com` → 403 does NOT mean GitHub is unreachable. git-over-HTTPS
   to `github.com` returns 200; clone and push both work.
3. `lambda.us-east-1.amazonaws.com` → 403 from the sandbox is EXPECTED and
   IRRELEVANT. AWS is never called from the sandbox — only from inside ops
   scripts running on the GitHub Actions runner.

**Prove it, don't assert it:** `git push --dry-run origin main` → expect
`Everything up-to-date`. If a credential genuinely 401s, say exactly that in one
line with the command output and ask for a fresh PAT. Never generalize one dead
credential into "I have no access."

## The loop, precisely

The claude.ai web sandbox has git + allowlisted egress to github.com /
api.github.com / raw.githubusercontent.com. It does NOT have egress to
`*.amazonaws.com` or to GitHub's Actions log blobs (Azure). Therefore:

1. **Bootstrap** (start of every session):
   `mkdir -p ~/work && cd ~/work && { cd si && git pull -q; } || git clone -q https://x-access-token:<PAT>@github.com/ElMooro/si.git si`
   The PAT ("Claude-Deploy") is NOT written in this file (public repo).
   Recover it from conversation history; rotation to a fine-grained
   single-repo token is a standing KHALID action item.

2. **Deploy Lambdas**: edit `aws/lambdas/<fn>/source/lambda_function.py` +
   `config.json`, commit, `git push origin main` → `deploy-lambdas.yml`
   zips source + `aws/shared/*.py`, creates/updates the function, applies
   `config.json` (timeout/memory/env/inherit_env), sets EventBridge
   schedule from `.schedule`, patches Function URLs back. New/targeted:
   `workflow_dispatch` with `function=<name>` (or `MISSING` / `ALL`).
   Tag chore commits `[skip-deploy]` so they don't trigger it.

   ⚠️⚠️ **`[skip-deploy]` ALSO SUPPRESSES pages.yml — cost 6 ops on 2026-07-23.**
   Page edits written from inside an ops script land via the runner's
   `ops: auto-commit ... [skip-deploy]` commit, so `*.html` changes are
   committed but NEVER PUBLISHED. capture-gap.html sat correct in the repo
   (27KB) while the edge served a stale 23,027-byte copy with 0/9 new
   markers — invisible to Khalid across six ops. **RULE: any change to a
   root `*.html` / `*.js` must be committed as a NORMAL push (no
   `[skip-deploy]`), ideally from the sandbox, never left to the runner
   auto-commit.** Then VERIFY FROM THE EDGE with a marker string unique to
   the NEW version — repo state is not proof of live.

   ⚠️⚠️ **CHECK YOUR WORK (Khalid, 2026-09-15).** Marker-string on the edge
   proves the *file* is live, not that the *control works*. For any UI claim
   ("type AAPL and click GO", a search result, a desk icon): drive it in a
   real browser/Playwright against https://justhodl.ai, wait for the chart
   or panel to change, and only then say it is fixed. Do this before the
   reply, not after Khalid asks "did you fix it?"

   ⚠️ Nav manifest is served at **`/nav-manifest.json` (ROOT)**, not
   `/data/nav-manifest.json` (that path 403s). The repo copy is CI-regenerated
   without commit-back and is therefore ALWAYS stale — only the SERVED copy
   is authoritative when checking sidebar reachability.

3. **Anything needing in-account AWS (boto3), incl. verification**:
   write `aws/ops/pending/ops_<NNNN>_<slug>.py` and push. run-ops.yml
   AUTO-TRIGGERS on that push (no dispatch needed), executes with the
   deploy IAM creds + secrets env (ANTHROPIC/TELEGRAM/BLS/BEA/CENSUS/
   GH_API_TOKEN...), tees stdout to `aws/ops/reports/_lastrun.log`,
   auto-moves the script to `aws/ops/ran/`, and COMMITS everything back
   to main. `git pull` then read the report — that is the autonomous
   verify channel. Blocked Actions-log blobs are irrelevant: the log is
   in the repo.

4. **Pages** (justhodl.ai): push root `*.html` / `*.js` → pages.yml.
   Workers: `cloudflare/workers/**` → deploy-workers.yml.

## House conventions for ops scripts

- Numbered: `ops_<NNNN>_<slug>.py`, next after the last in
  `aws/ops/ran/` + memory ("Last ops=NNNN").
- Use `from ops_report import report` (ContextManager) and
  `from _lambda_deploy_helpers import deploy_lambda` — the helper is
  idempotent (create-or-update, conflict retries, EB rule + permission +
  smoke test). Do NOT hand-roll deploys.
- `sys.exit(0)` at end; no module-level `return` (AST-checked historically).
- run-ops now git-fetch + `reset --hard origin/main` BEFORE executing and
  stamps `executing-against: <SHA>` as the first line of `_lastrun.log`
  (hardened ops 2911) — stale-checkout is pipeline-impossible, and detection
  is anchored to the push event's own before/after SHAs. Per-script HEAD
  prints are no longer required (still fine as belt-and-braces).
- Write a JSON report to `aws/ops/reports/<NNNN>.json`.
- Long-running Lambda work: invoke as `InvocationType="Event"` + poll S3;
  never long sync-invokes.

## Known traps (all hit at least once — don't re-learn them)

- **Event loops cost $2,300 in 4.4 days (2026-10-12..16, docs/ops/POSTMORTEM_2026-10_EVENT_LOOP.md)**:
  never route an event back to the engine that emits it, and never "fix" a dedupe key without asking what the
  old key was accidentally containing. miss-calibrator emitted near_miss.extreme x3 per run, the coordinator
  ran miss-calibrator on near_miss.extreme (wired 2026-05-31); a 60-s content-hash dedupe killed every Monday
  run's chain within seconds for 4.5 months; 42bedb1c (Oct 7) keyed dedupe on the EventBridge event id and
  the next Monday run went exponential (x3 per lap) and pinned all 764 unreserved Lambda slots. AWS's
  recursive-loop detection does not follow EventBridge. A read-modify-write append to one S3 object in a
  VERSIONED bucket stores the whole object again on every append (0.9 -> 145 TB). The old guard alarms DID fire
  at 09:18 (3 min in) - they only reached a dead Telegram bot and nothing acted. Now: deploy gate
  (scripts/event_graph.py), coordinator circuit breaker, sustained-runaway alarms -> governor fast fuse
  (~20 min), bucket-wide noncurrent bound. Runbook docs/ops/RUNAWAY_GUARDRAILS.md.

- **Canary #9 (rail carloads by commodity) is BLOCKED — do not re-probe**
  (ops 3752/3753, 2026-07-23). Evidence: FRED carries only the two AGGREGATE
  indices already in freight-pulse (RAILFRTCARLOADSD11 / RAILFRTINTERMODALD11)
  plus PPI *price* series — no commodity volumes. AAR's rail-traffic page
  returns a 296KB HTML marketing shell, no CSV. STB-1145-{BNSF,CPKC,CSXT,GTC,
  NS,UP}.csv are SERVICE metrics (train speed, dwell, manifest %) with zero
  commodity words in header or body. STB 49 CFR 1247 CARS_LOAD_TERM splits by
  CAR TYPE ("PLAIN 40FT BOX"), not commodity, and is ANNUAL. The weekly
  commodity table exists but AAR sells it. Building this from reachable data
  would require FABRICATING the split — do not. Revisit only if Khalid buys an
  AAR/Railinc feed.

- **justhodl.ai 526 incident (ops 4906, 2026-08-19)**: GitHub Pages' LE cert for the custom domain EXPIRED (13:57:23 UTC) after ACME renewals rotted in bad_authz — GH-Pages cert provisioning is unreliable behind Cloudflare orange-cloud (which /data/* Workers REQUIRE). Steady state = CF SSL mode **Full** (non-strict; cf-emergency.yml dispatch mode=full|strict). Recovery playbook: Pages API GET /repos/ElMooro/si/pages shows https_certificate.state; reset = PUT cname null -> wait -> PUT cname back. https_enforced re-enable only after state=approved. Queue: sentinel canary on https_certificate.expires_at.\n- **BEFORE writing ANY ECB or FRED puller, read docs/AI_DATA_RETRIEVAL_PLAYBOOK.md** (ops 4900) — every burned lesson, exact headers, pacing, storage layout, copy-paste examples. Also embedded at the bottom of data.html and mirrored to data/warm/playbooks/ (deny-Delete).
- **ECB SDMX (ops 4893)**: the STRUCTURE endpoint 406s `Accept: application/xml` — send NO Accept header (server default SDMX-ML wins) or the vnd.sdmx.structure+xml;version=2.1 type. The DATA endpoint never negotiates when `?format=csvdata` is in the query (the ciss-stress pattern; series enumeration = `{flow}?format=csvdata&lastNObservations=1`). Never diagnose "ECB blocked" from the catalog path alone.
- **Chain-busy engines can't be event-kicked** (ops 4912): a healthy self-chain holds its lease back-to-back; the lease-free window is ~seconds, so kick_when_free at 20s granularity misses forever. Pass control via a STATE FLAG the engine reads on its next natural run, not via racing the lease.
- **Board 'retries N' is cumulative retried_ok, NOT a failures count** (ops 4911: eurostat '4032' phantom — real ledger was 6). Always histogram the state file before declaring a gap.
- **Slow-drip streams livelock 900s Lambdas** (ops 4908 autopsy): urllib timeout is per-socket-op, so a dripping mega-download runs past the function wall, the invoke dies Status:timeout, self-chain never fires, and the SAME window eats every run. Cure = per-window wall-clock deadline inside the read loop -> abort as 'slow' -> auto-split down (year->months), terminal flag after retries. Applies to any streaming engine.
- **Giant SDMX flows beat every RAM cap** (ops 4895: 31 ECB flows >450MB raw; bare pulls truncate the RECENT tail, not the old data). House answer = the ecb-deep pattern: startPeriod/endPeriod windows streamed to /tmp (10GB ephemeral), gzip file-to-file, permanent parts + manifest with inception parsed from the real TIME_PERIOD column (regex year-scans false-positive on integer OBS_VALUEs). Reuse for any agency's giants.
- **deploy_lambda() inside an ops that shares a push with lambda source changes CLOBBERS the shared-inclusive artifact** (ops 4893 rev-B/C, self-caught 4894): the helper zips ONLY source/, never aws/shared/**, so fns importing shared modules (even fail-soft, e.g. raw_snapshot) silently degrade. Remediation pattern: workflow_dispatch deploy-lambdas.yml function=<fn> (API 204), then an ops that zip-settles BY CONTENT (namelist must hold the shared file) before invoking.
- **ops_report API is `rep.kv(**kw)`, NOT `rep.row(...)`** — the module docstring still shows r.row and cost ops 4893 two revs. Methods: heading/section/log/ok/warn/fail/kv.
- **Empty scheduled invokes**: EventBridge targets created by the workflow
  carry NO `Input`. Handlers that require a payload (e.g. `{"tickers":[...]}`)
  silently no-op daily. Fix: `put_targets` with `Input`, or give handlers a
  default watchlist. (Fixed for investor-lenses / technical-overlays in 2910.)
- **inherit_env source**: `inherit_env: true` pulls the standard bundle from
  a source function. That source MUST actually hold the keys —
  confluence-meta does (FMP/FRED/POLYGON); buyback-scanner did not (CMC only).
  Default switched to confluence-meta on 2026-07-05.
- **FMP entitlement**: this account's key works on `/stable/` endpoints with
  `?symbol=`; legacy `/api/v3/` path-style returns 403.
- **Classic EventBridge rule cap (~300) is saturated** — new engines schedule
  via EventBridge Scheduler (see deploy-lambdas.yml `.eventbridge_scheduler`).
- **Rapid multi-push sequences**: run-ops is now immune (event-SHA detection
  + pre-exec sync, ops 2911). deploy-lambdas still diffs the triggering event —
  keep one push per logical change there; `workflow_dispatch function=<name>`
  is the deterministic override.
- **New function `State='Pending'`** (ops 3735): on FIRST creation a function
  can report `LastUpdateStatus='Successful'` while `State='Pending'`. Settle
  loops that check only LastUpdateStatus pass at 0s and the invoke throws
  `ResourceConflictException`. Always require `State == "Active"` too.
- **Sync gate on a many-call engine drops the runner** (ops 3730): a
  RequestResponse invoke of an engine making ~1,200 HTTP calls died with
  `ConnectionClosedError` at 272s. Thread the fetches AND gate with
  `InvocationType='Event'` + S3 `head_object` freshness. 272s -> 48s.
- **Page audits read the Cloudflare edge, not the repo** (ops 3740): the served
  page was the PRE-EDIT copy (12,563 B) while the repo held the fix (11,550 B),
  so a correct page "failed" its own field-coverage audit. Bust with
  `?v=<epoch+attempt>` + `Cache-Control/Pragma: no-cache`, and require a NEW
  marker string to be present before trusting the fetch. **The marker MUST be
  unique to the NEW version** (ops 3746): a sentinel that already existed in the
  prior page (`awaiting_base_rate`) let the audit accept the stale copy as
  current and fail on the very key the new copy renders. Pick a string only the
  patched page contains.
- **Declarative `schedule` may not materialise on first create** (ops 3735):
  config.json alone created the function but no rule appeared. Ops should
  ensure via EventBridge Scheduler (role `justhodl-scheduler-role`, FTW OFF)
  and then verify, treating ConflictException as success.
- **XLSX in Lambda has no pandas/openpyxl** (ops 3737): parse with
  `zipfile` + regex. Map sheet NAME -> path through
  `xl/_rels/workbook.xml.rels` (rId -> Target) — worksheet FILENAME order is
  NOT workbook order, and trusting it reads the wrong tab confidently. Header
  rows are often not row 0 (CAISO's is index 3). Verify magnitudes against a
  probed ground truth: a CAISO parse returning 1,009 MW instead of 120,495 MW
  passed every shape check and was caught only by a magnitude gate.

## Session-start checklist

0. Read memory edits #2 (MASTER BOOTSTRAP) and #7 (SESSION-START CARD) and
   this file **before** searching chat history. Summaries describe what was
   built; they do not carry the operational protocol.
1. Bootstrap (above), then `git push --dry-run origin main` to PROVE write
   access before making any claim about capability.
2. `conversation_search` for the last task / "Last ops=NNNN";
   `git log --oneline -5` for drift. Verify the next free ops number against
   `aws/ops/pending/` + `aws/ops/ran/` — never trust a remembered pointer
   (2026-07-22: memory said 3707, pending actually held 195 files up to 3712).
3. Read `SYSTEM_CATALOG.md` + this file before building anything.
4. Audit deployed state before building (does it already exist?).
5. Ship via the loop; verify via an ops report; never ask Khalid to run
   local commands or read consoles.

*Everything lives on AWS/GitHub/justhodl.ai — reachable from any browser on
any machine; nothing is ever installed locally.*

## Dual-store contract (added 2026-07-08 at Khalid's direction)

This protocol is stored in TWO places, deliberately redundant:

1. **Claude memory, edit #2 — the "⛔ MASTER BOOTSTRAP" card.** PROTECTED:
   never deleted, replaced, trimmed, or compressed without Khalid's explicit
   approval. It is the authoritative in-memory copy and additionally carries
   the credentials index (this file, being in a public repo, does not).
   Every chat reads it FIRST, before anything else.
2. **This file (AUTONOMY.md)** — the git-versioned mirror. Even if memory
   were ever lost, `git clone` + this file restores the full protocol; the
   memory card can then be rebuilt from it (minus credentials, recovered per
   the index below).

If either copy is lost or drifts, restore it from the other.

## Credentials index (locations only — no secrets in this public file)

- **Deploy PAT ("Claude-Deploy", classic, repo+workflow, no expiry):** in the
  protected memory card; also recoverable from conversation history and from
  this repo's git history (~5 occurrences). Rotation to a fine-grained token
  remains a standing KHALID action item.
- **Data-provider API keys** (AlphaVantage / NewsAPI / CMC / FMP / BEA / BLS /
  Census / EIA / FRED fallback): in the "Keys:" memory edit; live copies in
  Lambda env vars (runtime source of truth) and SSM.
- **Gov-data, Z.ai, admin tokens:** AWS SSM under `/justhodl/*` (92 params).
- **GitHub Actions secrets** (ANTHROPIC / TELEGRAM / PAGES_PAT / gov keys):
  injected into run-ops.yml env; added via sealed-box PUT to
  `actions/secrets/{NAME}`.
- Khalid's standing instruction: use these autonomously, without asking.

## Flow hardening (2026-07-08)

- **STATE.md** (repo root): auto-regenerated by run-ops after every run --
  next free ops number, pending queue, last 8 verdicts. `cat STATE.md`
  replaces the multi-call session-start recon.
- **Preflight**: `python aws/ops/_preflight.py <changed files>` BEFORE any
  push. Hard-fails on the classes that have each burned a real round trip:
  >256-char Lambda descriptions, missing sys.exit(1), CRLF, duplicate ops
  numbers, compile errors. Warns on classic put_rule / bare sync invoke /
  root-key S3 writes.
- **run-ops concurrency group** (`run-ops-serial`): duplicate triggers now
  QUEUE instead of racing AWS mutations and the commit-back (the loser-
  reports-failure dup-race is structurally gone).
- **CLAUDE.md** (repo root): thin pointer so Claude Code auto-loads this
  protocol natively if/when sessions move there.

## Fleet-state knowledge base (2026-07-08)

Deep fleet/engine state lives in **docs/memory-archive/** (verbatim archive
of migrated memory edits + README contract). Grep it before building
anything — it is a primary audit-first source alongside the repo, STATE.md
and past chats. Memory edits are now mostly one-line pointers into it.

## Trap: never deploy via ops-helper for shared-importing functions (2026-07-08)

`deploy_lambda()` in `_lambda_deploy_helpers.py` zips ONLY the function's
own `source/` dir -- it does NOT bundle `aws/shared/*.py`. Any function
that imports shared modules (`claude_compat`, `anthropic_shim`,
`llm_router`, `_fred_shim`, `equity_enrich`, etc. -- i.e. nearly all of
them) will crash on cold start if deployed this way, with no import error
visible from the sandbox (invoke just times out / never writes fresh
output).

`deploy-lambdas.yml`, by contrast, DOES bundle `aws/shared/**/*.py` into
every function's zip, and it auto-triggers on any push touching
`aws/lambdas/<fn>/{source/**,config.json}` -- which any lambda-source
commit already does.

**Rule: if an ops script's commit ALSO touches lambda source/config, do
NOT additionally call `deploy_lambda()` inside that ops script.**
`deploy-lambdas.yml` already has it covered on the same push. Calling the
ops-helper deploy too doesn't just waste time -- it can CLOBBER the
correct bundled deploy with a broken unbundled one if it runs after
(observed live: 2026-07-08, justhodl-nobrainer-rationale, ops 3009 -- a
verified-good deploy-lambdas.yml deploy was overwritten by the ops
script's own deploy_lambda() call seconds later, reintroducing the exact
ImportError crash the push was meant to fix). Ops scripts that push lambda
changes should be VERIFY-ONLY: invoke + poll + assert, nothing else.

## Trap: LastModified is not "deployed" (2026-07-09)

`update_function_code` flips `LastModified` immediately, but invokes can
still execute the OLD package until `LastUpdateStatus == "Successful"`.
Any verify script that waits on code freshness MUST check
`LastUpdateStatus`/`State` too (plus a short settle sleep), or it can
invoke pre-fix code at age 0.0 — observed live ops 3019.

## ENGINE CONTRACT (Khalid directive, 2026-07-13 — permanent)

Every TradingView note and watchlist panel MUST materialize in the
engine layer. This is a standing product contract, not a preference:

- **Panels: any size activates — 1 indicator is enough.** Coverage
  1.00 with a single member is a valid, active engine (composite
  mode). Only genuine data absence (zero fetchable members anywhere)
  may leave a panel dormant, and always with a named reason. No design
  gate — member count, coverage, breadth-history length — may ever
  block activation again.
- **Notes: every note feeds ≥1 consumer** (ticker stance → rankers /
  best-setups / equity-research; rules → playbook engine; macro →
  themes/fusion; everything → brain). Notes referencing fetchable
  symbols not covered by any panel are candidates for note-born
  engines.
- **New notes and watchlists auto-materialize on the next fleet run**
  — no manual steps, ever.

## PAGE CONTRACT + POST-DEPLOY BUG HUNT (Khalid directive, 2026-07-22 — permanent)

**Every engine gets a dedicated, sidebar-reachable page, and that page must
surface EVERYTHING the engine publishes.** An engine whose data no human can
see is half-built.

This is a PROVEN recurring defect class on this platform — the engine ships
fields the page silently ignores:

- `sectors.html` — feed carried 11 fields per ETF; page rendered 6 text chips.
- `capital-flow.html` — 13F reader looked for `changes_summary{}` the producer
  never wrote → new/add/trim/exit counts silently ZERO, universe showed 378
  names when the truth was 2,118.
- `deal-scanner` v3 — sized deals bucketed into a bare "no disclosed size"
  table, losing $/%-of-rev/%-of-mcap cards the engine had computed all along.
- `readthrough` (ops 3714/3715) — reader tuple lacked `all_results`, so the
  whole forward-orders sidecar joined ZERO rows while looking healthy.

**Therefore, after EVERY engine deploy, run a field-coverage audit before
calling it done:**

1. Dump the engine's output keys (top-level AND per-row) from the live S3
   artifact — not from the source, from the ARTIFACT.
2. Grep the page for each key. Any key with no render path is a gap: either
   surface it or record in the ops report why it is deliberately unrendered.
3. Confirm the page is in `nav-manifest.json` under a sensible category, and
   verify against the SERVED manifest — the repo copy is regenerated by CI
   without commit-back and is therefore always stale.
4. Re-read the artifact after the first SCHEDULED run, not just the manual
   invoke. Day-two data is where ledger/history/delta fields first appear, and
   where "self-building" engines reveal whether they actually accrete.
5. Check `degraded` / `notes` / `missing` fields on every artifact. They are
   the engine telling you what it could not do — treat a non-empty `degraded`
   as an open bug, not as decoration.

**And keep improving without being asked.** When touching any engine: look for
the next upgrade, pressure-test Khalid's framing rather than implementing it
literally, and build the version a top global-macro or quant fund would run —
cross-confirmed, guarded against thin coverage, honest about what it cannot
see. Propose the elevated version, explain the reasoning briefly, then build it.

## "IMPROVE A PAGE" DOCTRINE (Khalid directive, 2026-07-13 — permanent)

"Improve" = ADDITIVE ONLY: add sections/features around what exists;
never touch, replace, restructure, or remove existing content.
"Rebuild" happens only when Khalid explicitly says rebuild.


## G0_KEY_CONTRACT — gate the FIELD, not just the key
Open every ops with a gate that greps the PRODUCER source and asserts the key
exists before any gate consumes it. **Extended 2026-07-23 (capture-gap arc):
gating the CONTAINER key or the PRODUCING CODE is NOT ENOUGH.** Two silent
zero-value bugs in one arc:
 (a) backlog join consumed `rpo_growth_yoy`/`accelerating`; the producer writes
     `rpo_yoy` / `demand_accelerating` / `deferred_accelerating` → joined=0.
 (b) `evaluate()` computed AND returned `ev_sales`/`pe` correctly, but the
     consumer `cap_rows` is assembled from a HAND-WRITTEN FIELD LIST that never
     copied them → every derived catch-up number silently None.
**Gate that the field SURVIVES EVERY INTERMEDIATE STRUCTURE and is populated in
the LIVE artifact — a missing field must fail loudly, never default to 0/None
and frame the engine for a plumbing typo.**


## PROBE-THEN-WIRE (established 2026-07-23, ops 3777-3780)
A fourth instance of the same bug class in one arc — ops 3777 consumed
`best-setups.json` via `setups`/`all_setups`; the real key is **`top_setups`**.
It did NOT ship, because the ops forecast the join from the LIVE artifacts
BEFORE splicing and refused at `current_setups=0`.

**The pattern, now house standard for any cross-engine wiring:**
1. **Probe ops** — dump the live artifact's top-level keys, find every
   list-of-dicts, identify the ticker field, compute the TRUE overlap against
   the producer. Write NO code. (ops 3778)
2. **Wire ops** — build against those verified names only; gate a non-zero
   join FORECAST before splicing, and a non-zero join on the LIVE OUTPUT after
   invoking. (ops 3779: 47/50 · ops 3780: 24/25)

Also grep the in-code VARIABLE, not just the output key: `top_setups` is
`setups[:50]` and `top_tickers` is its own list — an overlay must mutate the
variable that becomes the key, before it is sliced.

## BRAIN IS CONSTITUTIONAL (Khalid directive 2026-07-26, PROTECTED)
data/brain.json defines how the system thinks. ALL decisions, analysis, macro/liquidity/risk definitions, stock and asset-class picking must be based on and traceable to Khalid's brain notes — cite note IDs in engine code and output. Macro/risk/liquidity engines implement his frameworks (liquidity rules; dollar view first; credit spreads = visible liquidity; macro gates sizing before selection) and are graded by EVENT-STUDY / regime P&L, never daily IC. Reference implementation: justhodl-risk-gate (ops 3912).

## Traps banked — ops 4914–4920 (justhodl-floor-audit birth)

1. **Edge polls need a real User-Agent.** `urllib.request.urlopen(url)`
   sends `Python-urllib/3.x`; behind Cloudflare that returns nothing and
   the poll silently reports PENDING forever. Five ops reported
   `edge=PENDING` on a page that had been live the whole time. Always
   `Request(url, headers={"User-Agent": "..."})` — the ops 4907 pattern.
2. **XBRL tags are not all in us-gaap.** Company-owned crypto fair value
   often sits in the filer's own namespace (BTBT). Scan cross-namespace
   by name pattern, block custody/liability patterns explicitly, and
   pick by **recency first** — a stale parent tag will otherwise shadow
   fresh `*Current` / `*Noncurrent` splits.
3. **Filter dei share series to cover forms.** An S-1 placeholder row of
   100 shares produced a market cap of ~$2k and a coverage ratio of
   3,040,406× that headlined a CRITICAL board.
4. **Structural classifiers must exempt the curated watchlist.** A rule
   that catches ETF wrappers by shape (coverage ≈ 1.0, nearly all
   crypto) also catches a real treasury company at fair value — it
   quarantined BMNR, a name we deliberately track.
5. **Take the verdict only after every input leg exists.** v1.0 computed
   the verdict before the backlog leg was joined, so committed-revenue
   coverage could never reach the ladder no matter what it said.
6. **Implausible-but-passing is a gate failure.** Structural gates
   (schema, non-null, ≥60% OK) all passed while ETFs and placeholder
   share rows led the alert board. Gate magnitudes and plausibility
   bands, not just shapes.

## floor-audit v2 arc — ops 4921–4926 (whole market, and a call)

State: **justhodl-floor-audit v2.1.1 LIVE**, `/floor.html` v2.1.1 at the
edge, daily 21:35 UTC, 2048MB/900s. 2,858 filers screened across all six
cap tiers (45 mega, 528 large, 748 mid, 812 small, 534 micro, 191 nano);
168 deep-audited; calls: 7 BUY, 19 ACCUMULATE, 53 WATCH, 16 PASS,
50 AVOID, 18 NO_CALL. Next ops **4927**.

Architecture worth reusing: **screen wide, audit deep**. XBRL `frames`
returns one tag for EVERY filer in a single call and Polygon
grouped-daily returns every last close — ~11 calls cover the whole
market (incl. IFRS foreign private issuers). The expensive per-filer
forensic pass then runs only on names that could plausibly have a
floor, under a wall-clock budget that publishes a partial board rather
than missing the run.

Traps banked (each cost an ops number):

7. **The current quarter's frame is nearly empty.** `frames` for
   CY<now>Q<n>I holds only companies that have already filed — 8 of
   them. Never accept the first non-empty frame; merge newest-first
   across quarters until the union is dense (newest filing still wins
   per company).
8. **`deploy_lambda` smoke-tests SYNCHRONOUSLY** and the kwarg is
   `smoke`, not `smoke_test`. A minutes-long engine read-times-out the
   boto client and kills the op while the Lambda runs on happily. Long
   engines: `smoke=False, create_function_url=False`, then gate on S3
   freshness.
9. **Assert every string replace.** A record-dict patch targeted
   `"asset_quality"` where the record actually said
   `"asset_quality_score"`; the new fields landed in `why_block` only,
   and both the ops gate and the page read blank — which surfaced as
   the gate refusing CUBI, a bank trading millions a day, as
   "untradable". Absent is not thin. The harness now carries a
   source-level record-contract check over all nine consumer fields.
10. **A retail-facing call needs vetoes before scores.** Discount to a
    floor that is burning (runway), being issued away (dilution) or
    unverifiable (no debt tag binds) is a countdown, not a bargain.
    UPXI is the live proof: 180% coverage, AVOID, 4.9 months of
    runway. Also gate tradability — no buy call under $250k/day ADV —
    and require a real floor (>=35% coverage) before calling a
    premium-to-NAV REDUCE, or an operating company that happens to
    hold coins gets framed as a wrapper.

## ⚠️⚠️ TRAP — "THE PAGE LOOKS RIGHT" (ops 4936, 2026-08-20, 13F desk)

Khalid flagged the 13F desk as stale. **The quarter was correct** (Q2-2026,
deadline 8/14). The desk had been wrong for months in ways every existing
gate passed, because the arrays were FULL — only the VALUES were wrong.

Four defects, all invisible to container-length checks:

1. **SILENT ROSTER DROP.** A fund with no discoverable 13F-HR hit a bare
   `continue` and entered neither `successful` nor `failed`, so
   `funds_total 18 != funds_parsed 17 + funds_failed 0`. The missing fund
   was ELLIOTT (CIK 0001286922 files no 13F-HR — the live entity
   re-registered). **A skip must always be recorded as a failure that
   names itself.** Never `continue` out of a roster loop.

2. **ROW COUNT MASQUERADING AS FUND COUNT.** `n_funds_holding += 1` sat
   inside the per-position loop. Citadel/Millennium file dozens of lots
   per ETF trust, so BSML read "166 funds" on an 18-fund roster (NZUS 131,
   IBIA 94). **Invariant gate that catches it: no ticker may be held by
   more funds than exist.** Count DISTINCT keys via a set, always.

3. **RESOLVER FALLBACK WITH NO ASSET-CLASS FILTER.** One-word substring
   match, no exchange check. CPAY resolved to FOUR different companies on
   one page (F N B / PG&E / SLM / ODP); ICLN resolved to QQQ and
   manufactured a phantom −$23.80B "most sold" row; MOBUSD/VEEUSD are
   CRYPTO PAIRS and cannot appear in a 13F at all. Fix = US-exchange
   allowlist + reject base+quote symbols + require TWO significant words.
   **An unresolved ticker is honest; a wrong one is a lie that ranks.**

4. **NON-DETERMINISTIC HEADLINE.** `as_of_quarter = successful[0]`, but
   that list is in `as_completed()` finish order. A stale filer finishing
   first would stamp the whole page with its quarter. Use the MODE across
   the roster, and publish `stale_funds[]` so lag is DECLARED not hidden.

**GENERALISED RULE (extends the ops-4817 field-level G0):** a container
that is the right shape and full length proves nothing. Gate on a value's
RELATION TO A KNOWN INVARIANT — holders <= roster size, ticker->name is
1:1, total == parsed + failed. Those three caught everything here.

Also: bump `PARSER_VERSION` whenever parse semantics change, or the
per-accession cache replays pre-fix rows and the fix is invisible.

**A false-positive gate is still a RED.** G3 first fired on ticker `USD`
— ProShares Ultra Semiconductors, a legitimate NYSE Arca holding. The
GATE was wrong, not the engine. Fix the gate, never widen it to "pass".

## ⚠️⚠️ TRAP — THE THREE-RUNG DEPLOY LADDER (ops 4940–4942, 2026-08-21)

`run-ops.yml` and `deploy-lambdas.yml` fire on the SAME push and run
CONCURRENTLY. Three separate ops burned attempts on three different
rungs of the same ladder. Verify all three, in order:

  1. **repo has it** — read the source file. ops 4940's G0 did only this
     and passed while the ops invoked pre-deploy code (`sec-13f` rebuilt
     the index on the OLD roster at 20:54:20; deploy finished 20:55:34).
  2. **artifact has it** — download `get_function()["Code"]["Location"]`,
     unzip, grep for a marker. Do NOT use `LastModified` timestamps:
     that heuristic failed lambdas that were correctly NOT redeployed
     (deploy-lambdas only touches CHANGED sources), then failed one that
     WAS deployed because the follow-up push carried `[skip-deploy]`.
  3. **function is READY** — `State=Active` AND
     `LastUpdateStatus=Successful`. `UpdateFunctionCode` swaps the zip
     and returns immediately; the function stays `InProgress` for a few
     seconds and **invokes in that window still run the PREVIOUS code**.
     ops 4942 confirmed the marker was in the zip at 15:03:31, invoked,
     and got a payload built by the old code.

Take the marker from the LAST-EDITED region of the file, not the first —
otherwise a half-applied artifact passes.

## ⚠️ TRAP — A CACHE OUTLIVES THE FIX (ops 4941)

`parse_one_fund` caches each position WITH its resolved ticker under
`PARSER_VERSION`. v5 was set in 4936, BEFORE the 4937/4938 collision
purge — so the cache froze the poisoned answers and three consecutive
GREEN ops never reached the per-fund cards. `ICLN` kept rendering as
"INVESCO QQQ TR" ($26.6B) and the phantom −$23.80B most-sold row
survived every fix.

  **Changing how a value is DERIVED requires bumping the key of every
  cache that STORES it.** A resolver fix is inert while the cache still
  holds its old answers.

## ⚠️ GATES — FOUR WAYS I GOT THEM WRONG IN ONE ARC

1. **A gate that cannot fail.** 4936 asserted "one ticker → one name"
   over `aggregate_by_ticker`, which is KEYED by ticker and holds one
   name by construction. Before trusting a gate, name the data that
   would turn it RED. If you cannot, it is decoration.
2. **A gate reading a different layer than the page.** Same check, but
   the page renders `by_fund[*].top_positions`. Gate the layer that
   ships.
3. **A gate whose tokeniser is wrong.** Stopwords applied to raw tokens
   left `"INC."` and `"VERISIGN,"` punctuated, so `VERISIGN, INC.` vs
   `VERISIGN` read as a mismatch. Fix the tokeniser, never loosen the
   threshold.
4. **A gate conflating absent with rejected.** NFE had no market cap
   fetched at all; demanding a rejection REASON for it failed a healthy
   run. "Never had one" and "had a bad one, discarded it" are different
   states and must be asserted differently.

Corollary from 4942: **a flag the renderer ignores is not a fix.** 4937b
published `mcap_suspect[]` but still wrote the bad `market_cap` and
`cap_tier`, so Vossloh ($1.08M cap vs $775M held) kept badging MICRO-CAP.
If a value is not fit to publish, do not publish it — annotating it
elsewhere just moves the lie one field over.

## Traps banked — ops 6743–6750 (justhodl-leaders birth, 2026-11-05)

1. **A ticker is not a security.** The Polygon EOD bank (`data/warm/polygon-full/eod/<T>.json.gz`) keys bars by
   ticker, and tickers change hands and names: `BNY` was a muni fund until BK took it on 2026-05-21 (+1,524% "1Y"),
   `B` Barnes → Barrick, `FISV` ← `FI`, `VMRK` ← `EQR`. A reader of that bank must cut each series to its own
   continuous history and put the previous symbol's bars back in front only where a record names it AND the tape hands
   over (`leaders_tape.own_history / predecessor / stitch / separation_cut`; records: `polygon-bank/ticker-events/`,
   `fmp/symbol-change/latest`). `justhodl-strength` does not do this yet - same exposure for renamed S&P 500 names.
2. **A provider that ignores an unknown filter returns the whole dataset.** The ETF Global endpoints filter on
   `composite_ticker`; `ticker=` was silently ignored, so every fund's banked file held the first pages of ALL funds
   for ten days and nothing failed. A per-entity bank needs an identity gate: bank a payload under an entity's name
   only when every row names that entity (`entity_field` in `polygon-bank-spec.json`, verdict `mismatch`).
3. **A crash that matches a split ratio is not a split, and a crash beside a listing is not a spin-off.** CORT −50.4%
   on 6.9x the shares traded matched "2-for-1" until the volume had to stay within x2.5 of the split's own ratio; Fiserv's −44% sat
   two sessions after Qnity's listing date with a matching value until the new listing's FIRST BAR had to print on the
   collapse session. Name the real row that would turn each inference red before trusting it.
4. **`scripts/gen_engine_manifest.py` reads a function that calls itself as an "analysis bound"** and marks the
   engine's output `ownership_status: incomplete` (unresolved write). Split the function instead of recursing. The
   generator takes ~4 minutes: run it in the background, last, after every Lambda source edit, then
   `scripts/build_page_data_contracts.py` (it embeds the manifest's hash).
5. **The local sandbox sets `NODE_OPTIONS`;** the offline bake boundary (`scripts/run_offline_bake.py`) only allows
   its Node parser child when that variable is unset, so `tests/test_offline_pages.py` fails locally and passes on
   the runner. Run the Pages gates with `env -u NODE_OPTIONS` rather than skipping the test.
6. **chart.html's bars are off-screen until the pointer reaches an edge** (`jh-chart-autohide.js`). A browser proof of
   a toolbar button moves the mouse to y ≤ 6, waits for `#jh-ah-top.show`, then clicks - `page.click` alone times out.
7. **`vs` is measured on the sessions both the instrument and SPY printed.** A thin fund that missed a session reads a
   slightly different SPY leg than the benchmark's own return (CUT, CARZ), so "excess = return − benchmark return" is
   an invariant only for instruments that traded every session; gate the bulk, list the exceptions.

## Traps banked — ops 6986–6989 (justhodl-sec-datasets birth, 2026-11-27)

1. **A filer's "identifier" is not always one.** In SEC Form N-PORT 723 "CUSIPs" of one quarter carried three or more
   maturities; one tied 9,421 unrelated loans of 46 funds into a $38bn "security". Before grouping by an identifier,
   name what one identifier must have in common (a bond: one maturity; a stock: a position or two a fund) and tie the
   rows that break it by description instead (`sec_derive._nport`: `badc`, `bade`).
2. **A month-end has two dates.** A quarter of money funds date October "30", the rest "31". A reader that keeps the
   commonest *date* drops a quarter of the industry and still looks plausible. Group by year and month.
3. **Look for identifiers in text, never in numbers.** A nine-digit dollar value equalled a CUSIP made of digits and
   failed the leak check. Walk the document's strings.
4. **`gen_engine_manifest.py` cannot follow a key built in another module** (`sec_sets.raw_key(...)` gave
   `ownership_status: incomplete`, "dynamic or unresolved key"). Build an S3 key in `lambda_function.py` from a
   literal pattern and the env default.
5. **An Event invoke retries twice by itself.** A new engine's first-light op sets
   `put_function_event_invoke_config(MaximumRetryAttempts=0)` first, so a run that fails waits for its next day.
6. **Raw files that carry identifiers live outside `data/`** (`sec-datasets/raw/`): the site answers 404 and the
   bucket 403 to a stranger, and the birth op proves both. Everything under `data/` is identifier-free.


## Traps banked — ops 6990–6991 (Credit Before Equity, held by funds, 2026-11-27)

1. **One issuer, three spellings.** Funds that file under market names abbreviate and cut at 24 characters
   ("GENERAL MOTORS FINL CO", "HILTON DOMESTIC OPERATIN", "CCO HLDGS LLC/CAP CORP"). Tying by the board's own names
   alone reached 70.9% of the value; spelling out a fixed list of abbreviations, taking the first of two co-issuers and
   accepting a name cut *inside a word* reached 82.8% (`cbe_funds.Ties`). Every such tie is listed for reading
   (`ties_by_rule`), a name two companies answer to is tied to neither, and a whole name is never treated as a longer
   one cut short ("APLD COMPUTECO" is not "APLD COMPUTECO 2").
2. **An abbreviation has more than one reading.** "CANADIAN NATL RAILWAY" is National, "CANADIAN NATL RESOURCES" is
   Natural. The spelling list would have tied the second to nothing only by luck; names like it go in `_MARKET`, which
   is looked up before the list.
3. **A dealer's name in the reference field is not a company's credit.** Fifteen funds report $986m of protection sold
   on "GOLDMAN SACHS & CO", and "MORGAN STANLEY & COMPANY LLC" swaps end in 2057. A reference name funds also write as
   a counterparty is listed, marked, and enters no company's figures; the parents' own names are not dealers' names.
4. **Read the bank's decision, not its inventory.** The SEC bank publishes which quarter is whole
   (`data/sec-fund-holdings.json`: `tables`, `source.file`); its manifest of files also lists quarters it set aside.
   A reader of another engine's work reads the document that engine publishes.
5. **Add a layer beside a figure-for-figure suite, not inside it.** The board's `build()` is rebuilt to the last figure
   by its tests, so the fund layer is joined by the handler afterwards: columns after the board's own, a key of its own,
   a document of its own. The suite did not need a new expected document, and a missing SEC table cannot take the board down.
6. **A browser check that reads a saved file reads bytes.** Python's `read_text()` turns `\r\n` into `\n`; a CSV split
   on `\r\n` then has "0 rows". (Caught in the local rehearsal of ops 6991.)
7. **The site build stamps every script's `?v=` with a hash of its content** (`scripts/stamp_assets.py`). A live proof
   that waits for the checkout's own tag waits forever; wait for the element the change adds.
8. **A name can take an identifier's shape after it is published-ready upstream.** The SEC bank scrubs names as filed;
   writing one in capitals, or cutting it at sixty characters, made two of 89,337 look like a CUSIP. Whatever reshapes
   a name scrubs it again (`cbe_funds.clean`), and the read-back op walks every published string.
9. **A sheet that is drawn again when a document arrives takes the element a proof just found with it.** The company
   sheet opens at once and is redrawn as each of its three documents arrives (its bonds, its history, what funds hold).
   `locator.scroll_into_view_if_needed()` finds the element once and does not look again: when a redraw falls inside its
   wait the run stops with "Element is not attached to the DOM". It passed at go-live and stopped on the first own-run
   check (2026-11-27 23:27 UTC) with every figure right. A proof waits for the sheet to settle - none of the three
   "Loading ..." notes left (`SETTLED` in ops 6991) - before it acts inside it. Reproduce a race by holding the
   documents back in the page (`add_init_script` around `fetch`) and releasing them at the step in question.

## Traps banked — ops 6992–6993 (a section's own button on the chart, 2026-11-27)

1. **A big block with no heading wears a loose number.** `jh-sections.js` numbers every large child of a section and,
   finding no heading that belongs to the block, floats the badge over it — three hung over Held by funds, one inside
   a table's scroll box. A section's content goes in blocks that each *open* with their own heading (a direct child);
   `scripts/bake_sections.py <site copy>` and a local browser show the badges before the push.
2. **A page that draws itself cannot rely on the address's `#section`.** The browser jumps before the board has drawn,
   when the sections above have no height, and lands thousands of pixels short. The board lands itself after it draws
   and twice more as the page settles, and stops as soon as the reader moves (`JHCreditBoard.sectionOf`, `#s-...` only).
3. **A rail title sits inside a single-quoted attribute.** `jhOpenWorkspace` writes `title='...'`; an apostrophe in a
   desk's title cuts the frame's attributes short. Titles there carry no apostrophes.
4. **A new cache tag on chart.html goes after the newest one** (`&tabs=...&hbf=...`), on both script tags. Putting it
   between two older tags breaks the adjacency other desks' ledger peels pin.
5. **A proof that clicks a button which opens a frame re-finds the frame.** The workspace frame navigates after the
   click; the first handle dies ("Execution context was destroyed"). Wait for it to settle, then look it up again.

## Traps banked — ops 6995–7000 (the canaries' record, 2026-11-27)

1. **A mean of percentiles cannot move.** A barometer that averages 0-100 readings which are each a percentile or z-score
   of their own past sits near 45-50 for ever; fixed bands at 60 and 80 are never reached and "firing at 50" is true
   half the time. Read such a number on the scale of its own history, and test the level and the change separately.
2. **Score a warning on the months before the break.** On every month a stress gauge looks useful (falls persist); on
   months with the market near its high the same gauge was at chance. The level confirmed; only the turn tilted the odds.
3. **Adding a mechanism can erase a finding.** Eighty-eight CISS series in an every-canary-equal mean drowned the turn
   (0.69 to 0.54). One vote per mechanism, and a walk-forward weight per mechanism, is the unit that held.
4. **A provider can shorten its history without an error.** FRED returns 793 observations of any ICE BofA index
   whatever `limit` asks; a z-score "against five years" silently became one against three. Compare what came back with
   what was asked, and take the rest from the warehouse.
5. **Check a rebuild against the engine's own reading today.** The gap screen (rebuilt minus live, per canary) found
   both the truncated credit series and a warehouse series that mixes two vintages (IPG3344S, rebased in July 2026).
6. **The banked index file has stray rows.** `tv-bars/universe/I__SPX` carries quarterly bars (dated the quarter's first
   day, holding its last close) among the daily ones: each is a fall that never happened. `canary_record.clean_closes`.
7. **A FRED series id can have an ISIN's shape** (BAMLH0A0HYM2: two letters, nine characters, a digit). An identifier
   scan sets the warehouse's own ids aside.
8. **pages.yml does not read `[skip-deploy]`.** The hold-back tag stops the Lambda deploy only; a page in the same commit
   goes live at once. Keep a page out of the held-back commit, or make it stand on the old documents (this one did:
   "the record has not been published yet").
9. **A frequency guess from `zip(xs[-60:], xs[-59:])` pairs each element with itself on a short list** (gap 0 = "daily").
   Pair a list with its own tail.
10. **JavaScript rounds half up, Python half to even.** A proof that rebuilds a page's rounded figure uses floor(x + 0.5).

## Traps banked — ops 7001–7004 (the Damodaran bank and the EVA premium, 2026-11-28)

1. **A workbook says which calendar it counts days in.** His monthly file is made on a Mac: `workbookPr date1904="1"`.
   38230 is 2008-09-01 there and 2004-08-31 in the 1900 calendar - plausible either way. Read the flag (`dam_core`).
2. **One sheet, three tables.** Below the rated countries sits "Frontier Markets (no sovereign ratings)" under headings
   of its own, with no blank row between, and beside them a rating-to-spread table. A reader that runs "until the first
   empty cell" swallowed 21 frontier rows as countries with a 0.5% premium. Stop at the next table's title.
3. **Terms of use can live in a text box.** AQR's workbooks carry their notice in `xl/drawings/*.xml`, not in a cell;
   a scan of cells found "no sentence about use". Read the drawings before calling a data set free to republish.
4. **Two sentences of the same shape on one page.** `Implied ERP on <date> = (.{0,420})` ran from October's sentence into
   November's and mixed their figures. Bound a capture by the next occurrence of its own opening words.
5. **State the identity, not the direction.** "No company's cost of capital rises when the premium falls" failed on 34
   negative betas - the engine was right. The check that holds is the arithmetic: the change equals equity weight times
   beta times the change in the premium, for every company.
6. **A key written through a loop variable has no owner on the fleet's map** (`put_object(Key=key)` gave
   `ownership_status: incomplete`, and the page's documents "no source-bound writer"). Write each headline key by name.
7. **A dry run is still traffic.** The first read all 251 of his files; the re-runs were narrowed (`only`) to the 27 the
   fixes touched. A source that costs nothing is still someone's server.
8. **`toFixed` and `%.2f` part ways on a tie.** A proof that rewrites a page's percentage uses
   `Decimal(x).quantize(Decimal("0.01"), ROUND_HALF_UP)`.
9. **Every text check passed and the picture was wrong.** One cell of his monthly file read 6.36 among 0.06s; the
   tiles, counts, tooltip and end labels were all right, and the chart was five flat lines under one spike. I saw it
   only because I opened the screenshot. A proof of a chart measures the chart: how many ticks, the axis's range, each
   line's height against the plot - and the screenshot is still looked at before "it is live" is said.
10. **A source's own slip is the source's data.** The off-scale cell stays in the table as his file has it and is named
    under the picture; a rating that changed between two of his files (Barbados, B2 to C) is checked against his cells
    (ops 7005) and shown as he publishes it. Neither is corrected here.

## Traps banked — ops 7008–7011 (chart buttons, the beta rule, industry discount rates, 2026-11-28)

1. **Every key ending `.json` or `.html` in the live bucket is public, whatever its prefix.** The bucket policy's
   public-read statement lists `*.json` and `*.html` beside `data/*`, and `*` runs across slashes (ops 7011). A map
   written to `damodaran/derived/…json` "off the site" was answered by the bucket and by the data proxy (which hands
   through whatever the bucket serves) for 22 minutes. A document for the engines only is kept gzipped under a name
   that matches none of the forty patterns; the deploy gate pins the patterns (`test_damodaran_bank.py`).
2. **"Not under `data/`" is not "not served", and the site is not the only door.** ops 7004 asked the bucket only for
   a spreadsheet (refused: `.xls` matches nothing) and ops 7009 checked a prefix. A "kept private" check asks for the
   very key from outside at all three doors - site, bucket, data proxy - and fails on anything but a refusal.
3. **A ticker is not a company across exchanges.** His company list holds 48,157 rows on every exchange: XTRA:COP is
   not ConocoPhillips and ASX:ALL is not Allstate (ops 7008). Only the main US exchanges are read; a ticker placed in
   two industries is dropped.
4. **A beta outside 0.2 to 3 is an accident of its window.** 110 of 1,500 in the factor book (34 negative, a new
   listing at 0.000, a spin-off at -7.34): five companies had a negative cost of capital and one topped the ranking.
   The rule (own, then his industry's, then sector peers', then 1.0) is applied in both passes and every company's
   source is in the output. With the rule off the pass reproduces the live document exactly - that is the dry run.
5. **A new version of the bank derives everything again.** Its signature includes the version, so a narrowed run still
   rewrote 237 documents. The dry run compares each with the live one: nothing but the version may differ.
6. **A key that moves is not rewritten by an unchanged signature.** The company group is derived again when its
   documents do not list the key it is kept at now (`COMPANY_KEY not in documents`), without asking his server.
7. **Measure before raising memory.** 1,024 MB was planned for a 22 MB workbook; read one sheet at a time
   (`xlrd on_demand`) the whole run peaked at 122 MB. The config stayed at 512.
8. **A document that stores a rounded input cannot be recomputed to the cent.** GF Value keeps growth to two places of
   a percent: a re-discounting from its `dcf_meta` agrees to a tenth of a percent, not to $0.01. The dry run's
   reproduction check allows exactly that and no more.
9. **An industry's cost of capital is low where the industry is mostly debt.** His table gives Financial Svcs.
   (Non-bank & Insurance) 5.00% (equity 27% of capital; cost of equity 8.27%), money-center banks 4.98%, power 5.01%,
   integrated oil 5.07%, REITs 5.32%. Discounting a company's cash flows at it lifts the DCF most there (Visa and
   Mastercard are placed in Financial Svcs.). Applied as asked; the cost-of-equity alternative is Khalid's call.
10. **A chart cache tag goes beside its neighbours, never last.** Older gates require `&ldr=20261105"` to end both
    script addresses; the new tag sits after Held by funds'. Two buttons beside one of "the twelve" keep the twelve's
    tests true by naming the neighbours, not by loosening the order.
11. **A hand run for proof sends no message.** `justhodl-gf-value` messages Telegram when five or more companies are
    deep value; `{"no_alert": true}` skips it for a run made to prove a change. The engine's own run messages as before.

## Traps banked — ops 7012–7016 (financial companies, the bucket survey, 2026-11-28)

1. **Ask the source which companies are financial; do not infer it from leverage.** "Debt over half of capital" picked
   32 companies and included a cable operator; his own Primary Sector column gives 889 companies in nine industries,
   and separates a mortgage REIT from a tower company inside one industry. The rule reads the company, not the industry.
2. **A pattern that can start anywhere is quadratic on a megabyte of letters.** The first deep scan hung for 13
   minutes on an e-mail pattern over whole files. Search from an anchor (the sign, the `=` of a parameter) and read a
   short window around it; time the scan on a hostile input before it goes to the runner.
3. **A survey's report is public too.** A finding is a folder, a count and the kind of marker; a field's name, a host,
   a domain - never a value, never a key name until the folder is closed. A secret is compared by fingerprint.
4. **The data proxy keeps an edge copy.** Two files a stranger had just read were still served by the proxy for a few
   minutes after the bucket refused them. A "closed" proof asks both doors, and asks the proxy again later.
5. **Close by rule, not by name.** A private document kept safe by its extension is one rename from public. The two
   engine-only folders are refused to outsiders by a statement; the deploy gate still pins the public patterns.
6. **A bucket policy is 20,480 bytes and this one is at 18,847.** Each closed folder costs about 70 bytes; the policy
   as it was is kept before every change.
7. **Reproducing a stored DCF: measure the tolerance against the value before debt.** A $0.38 DCF can be what is left
   of $160 of enterprise value; rounding of the stored growth rate moves it by cents that are 5% of the remainder.
8. **`git stash` while a generator reads the tree hands it yesterday's sources.** Regenerate after; do not pull with
   an autostash while a background job is reading the checkout.

## Traps banked — ops 7018–7023 (the CFTC bank and the COT desk, 2026-11-28)

1. **Check an engine's hour against its source's publication hour.** The COT scanner ran at 19:00 UTC on Fridays; the
   CFTC publishes at 3:30 pm New York (19:30 or 20:30 UTC). Every run read the week before, and the publication's own
   10-day rule then withheld every rank from Saturday on: the page showed ranks for about five hours a week. A weekly
   job is better as a daily one after the source's hour: it reads the report the evening it lands, and on whichever
   day a holiday moves it to.
2. **A bank that keeps "the newest N rows" is not a history.** 5,000 rows of the legacy report are 13 weeks. Keep the
   source whole, by year, with the source's own count beside each file; write a file only when its content changed.
3. **Write the reader from the source's real header.** The disaggregated report spells `swap__positions_short_all`
   with two underscores and the legacy one `noncomm_postions_spread_all`; the newest week leaves the CFTC's group
   blank for the S&P 500, the Nasdaq and the Dow. Print the header and a whole row before writing a column name.
4. **A contract size is checked against the source's own words.** Each leader's size must appear in the CFTC's
   `contract_units` text for it (tests and the dry run). A price banked in cents carries a size of units / 100.
5. **A rank is where a position stands in its own range, not a direction.** The Swiss franc was at the 100th
   percentile and still net short. Say "least short", not "crowded long"; name the lists high and low.
6. **A new publication from the same rows must equal the old one before it replaces it.** The v2 document rebuilt
   from the warehouse was held to the live one week for week and figure for figure (36 of 36) on the live run's own
   day, because "today" is an input: a day later the same rows are stale by the publication's own rule.
7. **`pool.map` over years: reuse nothing across the loop.** The panel loader re-used the newest year's rows through a
   variable the loop had already overwritten; every market came out a year short and the desk built on nothing.
   A whole run against a made-up warehouse caught it before any real row was read.
8. **A page that draws at one fixed width draws its type at another size.** An SVG with a 900-wide viewBox in a
   1,400-pixel card shows 12-pixel type at 19. Draw each chart at the width it is shown at; redraw on a change of
   width only (a phone hiding its address bar changes the height and must not redraw the page).
9. **A figure beside a bar goes where no name can be.** On bars that grow both ways from a centre line, a negative
   bar's figure sits right of the line, not at the bar's far end where the market's name is.
10. **A pointer click needs its target on the screen.** A tile's box is given against the viewport; below the fold a
    `mouse.click` there lands on nothing. Scroll the target into view first; rehearse a proof op against a local
    render before it goes to the runner.
11. **Count the table you mean.** `#content tbody tr` counted the rows of every table in the first page, the
    inspector's among them (51, not 36). Loose section badges are counted inside the block the work built.
12. **The page that replaces a page keeps it one click away, and falls back to it.** Until the desk's document
    exists (the minutes between the pages build and the engine's first run) the first COT page stands in, and says so.
13. **Measure a label, never count its letters, and look at every state of a control.** Names cut to
    `width / (size x 0.62)` fitted in the sandbox's type and ran a letter long in 65 of 378 tiles on the runner's
    Chrome; a canvas `measureText` in the block's own computed font fits them in any font (0 of 378). The first
    proof looked at the map with 62 markets; the 378-market state had two loose section badges and the long names -
    a block the site's numbering should leave alone carries `data-jh-chrome="1"` itself.
14. **The deploy's schedule guard wants a config to say what is live.** `config.json` `schedule` (a classic rule)
    must name the rule's expression as it stands at deploy time, or the function is not deployed
    (`classic_cadence_or_identity_differs`). A retime is two commits: deploy with the live time, retime through
    `cadence_apply`, then declare the new time. A function whose trigger is a Scheduler schedule declares
    `{"scheduler_name": ..., "cron": ...}` - a preserve-only reference the guard does not compare.
15. **A trigger a pipeline-order plan moved is changed through `config/pipeline-order-amendments.json`.** Changing
    it in the schedule declaration alone fails `pipeline_order.py --check` in the deploy's own tests - run the whole
    deployment suite after touching `config/schedule-manifest.json`, not before.
16. **Pick the minute.** 22:00 UTC already carried nine triggers. Count the declared triggers on a minute before
    putting one there; the planner's rule is at most four.
17. **Compare like with like when the warehouse moves under you.** The price bank ran between the live document and
    the dry run: 29 last closes differed and "no other row moved" failed. Compare positions apart from prices, and
    prices only where the banked close is the same.
18. **A vendor's copy can carry a wrong row.** 60 of 61 contracts equal is not a reason to keep the vendor: ask the
    source for the row that differs (the CFTC's own was the bank's).
19. **In a real browser the chart's bar hides.** Move the pointer to the top edge and wait for `#jh-ah-top.show`
    before clicking a bar button; wait inside the workspace's frame (`frame_locator`) rather than looking the frame
    up by its address the moment the overlay opens.
20. **An old proof counts what a new feature changes.** ops 7010 pinned 46 desk buttons; re-running it after the
    COT button failed that one check. A count in a re-runnable op is a thing to update with the feature.

## Traps banked — ops 7030–7035 (the Global Markets desk, 2026-11-29)

Record: `docs/audit/2026-11-29/global-markets.md`.

1. **A field's name in another engine's document is not evidence of what it holds.** `data/global-sovereign.json`
   `spread_vs_bund_bp` is not a spread to the Bund (Germany's own row reads +19 bp). Test a borrowed field on a row
   whose answer is known before putting it under a label; when it fails, do the arithmetic from fields that pass.
2. **Looking at the screenshot found what 31 green checks did not.** The proof compared the page with the document;
   the document carried the wrong figure. Read a few cells as a reader would: does a 14% yield sit "-11 bp" from 3%?
3. **Section numbers depend on the screen.** `jh-sections.js` numbered the menu's blocks on a phone and gave the page's
   own 3, 1, 2. A new page names its sections' parent with `data-jh-axis` and enters its sections in
   `config/section-registry.json` in reading order (keys = the sections' ids). A top-level `data-jh-sec` pin does not
   work: the pass blanks it first.
4. **A table in a scroll box still widens a grid parent** unless the grid's items have `min-width:0`. Check a phone
   width with a sheet open, and rehearse the phone check locally before the push (`GM_PROOF_REHEARSAL`).
5. **A proof dispatched with the push waits ten minutes for the pages build**, and a marker the old page also carries
   lets it pass on the old page. Wait for `pages.yml` to finish, or wait on a marker only the new build has (here the
   served script must contain the new function).
6. **A handler rewritten into modules trips `Guard lambda stubs`** (more than half its bytes gone) unless a commit in
   the push says `[shrink-ok]`; put it on the first commit of the rewrite.
7. **The whole-market profile file:** `price` is in pence, cents or agorot on LSE, JNB and TLV while `marketCap` is in
   whole currency; a market value there can be wrong a thousandfold (a basket weighted by it needs a ceiling).
8. **The Write tool stores `\uXXXX` escapes as the characters themselves**: a later byte-exact patch must use them.

## Traps banked — ops 7037–7043 (the Dollar desk's world map and its engine, 2026-11-29)

Record: `docs/audit/2026-11-29/dollar-world-map.md`.

1. **`#macro-body` is the Macro desks' scroll box and the observer root that loads their charts.** Wrap it, restyle its
   overflow or let it grow and every chart loads at once. A second view on such a desk is a sibling box that the script
   adds; the desk's own view is hidden while the other shows and is never written to.
2. **Adding to a desk Khalid built: his view stays the one the page opens on.** The new view is a tab beside it and the
   last tab chosen is kept. Old proofs of the desk then pass unchanged (ops 6835).
3. **Workspace pages are light by default** (`body[data-chart-theme]`, key `jh_chart_theme`). A new block either reads in
   both themes through the page's variables or carries its own ground.
4. **Pages deploy on every push, `[skip-deploy]` or not.** A page that reads a new document goes out after the engine's
   first light, in its own commit; and a deployment test committed with the engine must not need the page's files.
5. **A first-light op is idempotent**: once the document exists it only verifies, so running it again for its checks is
   not a second run of the engine. The Lambda's own dry run before it is an invocation too: disclose both.
6. **A quote is not a market because a bank holds it.** The price bank carries crypto tickers that look like currency
   pairs, Sunday stubs, directions rounded to nothing (VNDUSD), quotes that flip to another source for a day, and
   official rates that never move. Ask by ISO code, drop the stubs, read the direction that prints at or above 1, drop
   a jump the next close takes back, hold back a noisy quote's last jump, and leave out a quote that flips ten times a
   year.
7. **Three moves must chain.** Currency against gold = currency against the dollar carried by the dollar against gold,
   only if all three windows start on the same days: measure against gold on gold's own days with the currency's close
   on or before each. A check that chains them finds an anchor a day apart (3 points on a 2%-a-day tape).
8. **Holding 248 parsed documents costs 970 MB.** Turn each into its series inside the reader thread and let it go.
9. **A country's box centre is often sea.** A proof clicks a point that `elementFromPoint` confirms is the country; and
   it scrolls through the view's own `bring()`, since `scrollIntoView` also moves the page around a fixed-height desk.

## Traps banked — ops 7044–7048 (the Dollar desk as one page; indexes and shortage on the map, 2026-11-29)

- **To put something on a desk built from MacroData, put it INSIDE `#macro-body` as its first child and re-insert it
  with a MutationObserver.** The desk rewrites that box (`body.innerHTML`) on every redraw and search, and the box is
  the scroll box and the IntersectionObserver root its cards lazy-load against: never restyle it, wrap it or let it
  grow. Keep `lastTop` from its scroll event and restore it after re-inserting, or the page jumps.
- **A state attribute on a container must not share a name with the buttons' attribute.** `host[data-layer]` made
  `closest("[data-layer]")` match every click inside the host. Containers carry `data-maplayer`.
- **The retention sweep's keep-list must follow a test through the ops source it loads.** ops_6374 reads a report by
  path; the sweep archived it and the deploy gate went red for every engine. Fixed in the workflow (8eac1913).
- **`.github/workflows/ops-retention.yml` carries an address line**: Read / Edit tools only, never print the file.
- **A figure shown beside one of his cards must be his card's figure.** Repeat the card's arithmetic in the engine
  (`dw_dollar.card` = `MacroData.metricFromObservations`), pin the constants in a deployment test, and have the live
  proof ask his desk's own code (`MacroData.fetchMetric`) for the same series.
- **A lending line is placed by its share of its record**, never by its rank among its own idle weeks.
- **An op that needs the overlay's frame polls for its address**; right after the click no frame carries it yet.
- ops 7044–7048 used; 7042 rewritten in place (the two-tab proof is gone), 7043 counts own runs from 17:03 UTC.
  Next free ops 7049.

## Traps banked — ops 7049–7051 (BIS exchange-rate bank; monthly currencies on the Dollar desk, 2026-11-29)

- **The BIS publishes WS_XRU monthly for 192 economies in one request** (`/data/WS_XRU/M.../all?startPeriod=2000-01
  &format=csv`, 15.6 MB, 3 s). No daily rate for the thinly traded ones (404). Engine `justhodl-bis-xru` asks once a day.
- **A currency read from month-ends carries `monthly: true`, a `period` and a `lag_months`, and no 1D / 1W key.** Every
  reader must treat a missing day or week as "not published", never as zero, and must not chain its month with a
  daily-anchored move of another series.
- **Freshness is a rule in the engine, not a judgement on the page**: `dw_monthly.FRESH_MONTHS = 6`. Older prints stay
  blank and the reason names the BIS's last month and figure.
- **A new engine's first light patches the DEPLOYED `config/schedule-manifest.json` with its one entry** (backup in the
  private bucket) and sets `MaximumRetryAttempts=0`; the repo's manifest alone does not reach the bucket.
- **Held-back engines deploy only with a push that touches their folders.** Put a real change in each, not a blank line.


## Traps banked — ops 7052–7064 (the world map on eleven more pages, 2026-11-29)

- **The site build stamps every script's `?v=` with a hash of its content** (ops 7065: the pages are served asking for
  `jh-world-map.js?v=792f19ad`, whatever tag the repo's file carries). A changed script is therefore a new URL on every
  page at the next deploy; a hand-bumped tag changes nothing and a proof must never wait for the repo's tag to appear.
  `ops_7054` reads the tag the served page asks for and checks that the desks script under it knows the desk.
- **A map never downloads a large document a second time.** For two documents of 9 and 15 MB a small engine cuts what a
  map draws (`justhodl-trade-map`); for the 8 MB geo document, read uncached by its page, the map draws the table the
  page itself rendered (`desk.page`), and waits until that table is whole ("N of N countries").
- **A research engine that withholds a figure is drawn without it.** No ranking board on the geo page, the legacy
  recession score under its own "diagnostic output" label, cargo as "estimated tons", never trade value.
- **World Bank zips**: three files (data, Metadata_Country, Metadata_Indicator); a row is an economy when the World Bank
  gives it a region - in the file or in the main table from `SP.POP.TOTL`, since smaller databases ship none; six
  economies are printed twice in some files (the row with more figures stands); headings can be quarters (`2026Q2`),
  years to 2100, or not periods at all (`Annual`, `TG2030`: no document).
- **The IMF's SDMX `SCALE` is a display note**: figures in the file are in units. `CONTACT_POINT` in its header is
  address-shaped: read only the two dates and the flow name.
- **A long run is watched by what it writes** (`InvocationType="Event"`, poll the index), never by holding the call open.
- **`sign(v, d)` in jh-dollar-map.js formats a signed number**; it is not the sign alone.
- **A check "nothing is wider than the window" must tell the map's parts from the page's**: data.html is wider from the
  site's side panel with or without the map (ops 7063).
- **A read that failed on the way is retried next run; a file that does not open is recorded and not retried** until the
  bank's sha changes (`lambda_function.lasting`).

## Traps banked — ops 7067–7071 (replacing Massive, 2026-11-30)

1. **FMP's bulk lane allows one whole-market file a minute.** A second `/stable/eod-bulk?date=` inside the same minute
   answers 429 while every other FMP call goes on answering. Ask one, wait 61 s, ask the next.
2. **FMP answers a one-day span empty.** `historical-price-eod/full?from=D&to=D` gives `[]`; ask the week up to D and
   take D's row. And a name FMP's whole-market file lacks is one FMP has no row for at all: asking it by name does not
   bring it (Energy Transfer, Dillard's, CECO, Cullen/Frost on 2026-11-27).
3. **Cboe's delayed chains answer a browser, not a client.** `cdn.cboe.com/api/global/delayed_quotes/options/<SYM>.json`
   needs `Origin` and `Referer` of www.cboe.com with a browser's User-Agent; a plain client or curl gets 403.
4. **Massive's whole-market row is stamped 16:00 New York** (the close), in milliseconds; its per-ticker daily bars are
   stamped 09:30. A stand-in for the whole-market file carries the close stamp.
5. **A stand-in fills only what is missing.** `justhodl-us-eod` writes at Massive's key only where no file is there, and
   never over one; while Massive answers nothing changes, and the comparison of the two is published every day.
   Judge an old session by its stamp only: today's symbol directory no longer lists what has left the market.
6. **After go-live a dry run finds what the engine already kept.** A dry-run op that expected the provider's file "kept
   in this run" failed once the live engine had kept it: count the bucket's copy too.
7. **Not usable as sources from the runner:** Stooq (a challenge page with HTTP 200), Yahoo (429), Binance (451), the
   EODHD key held (401 on every data call). Nasdaq's stock screener answers but its last sale is not the close.

## Traps banked — ops 7073–7085 (institutional money: every 13F filer, ETF flows and holdings, 2026-11-30)

1. **A check piped to `tail` hides its exit code.** `preflight ... | tail -1 && git commit` committed twice past a
   FAIL (a config description over 256 characters). Send the output to a file, read `$?`, then commit.
2. **13F as filed is not clean.** A manager files in dollars or in thousands (take its median row ratio, not a row); a
   row's value and shares can disagree with every other filer's price (set it aside); a book can change size
   four-fold between quarters because the filer changed what it reports (not buying or selling); a company can carry
   two identifiers in one quarter; a split shows as every holder's shares moving by one ratio; an IPO or a spin-off is
   not "bought", an acquired company is not "sold". Each of these was a phantom $1-3tn of buying in the first dry run.
3. **ETF Global's file reports a share split as a flow** (QUAL's 4-for-1 as "$144bn"), **and issuers do not date their
   shares alike** (ETF Global's day D is iShares' D+1, ProShares' D−1, Invesco's and Direxion's D). Read a fund from
   one source, never two joined at a seam; compare sources on trading-day neighbours, a split apart told from a
   disagreement.
4. **Shares created and redeemed again within days are not money moving.** ARKK went 79 million → 271 million → 82
   million shares in nine sessions (a heartbeat trade, in kind); unnetted it led every outflow board and the whole
   look-through "sold" board. Net the round trip; say so on the fund's row.
5. **A flow's share of assets against what is left can pass −100%.** Hold it against the assets before or after the
   flow, whichever is larger.
6. **A holdings file names a swap or a bond line by its identifier where a share has its ticker** (FMP's `asset`
   column). A ticker is kept only when it is one; identifier-shaped words leave names. Check the values, not only the
   column names — and a report that prints the lines around a found identifier prints its neighbours' too: mask every
   identifier-shaped word in what is printed.
7. **`allow_nan=False` did its job.** A provider's "NaN" stopped a run before a document was written. Number readers
   return None (or 0 where a sum needs it) for anything non-finite.
8. **Lambda's "Max Memory Used" is not the runner's peak.** The institutions engine peaked at 1.6 GB on the runner and
   reported 2,840 of 3,008 MB in Lambda. Read the first run's REPORT line before trusting a size.
9. **A proof must not stamp a page's own parameter.** The first live proof opened `institutional-money.html?t=<time>`
   and the desk took the time for a ticker. The page now tells a ticker from a cache stamp; proofs stamp with `?x=`.
10. **`innerText` is the styled text.** A heading upper-cased by a style reads "HOLDERS"; `textContent` reads what is
    written.
11. **A document written through a dict of keys is invisible to the engine manifest.** Write the whole tables by
    name (`put(STOCKS_KEY, ...)`) and the page's data contract traces them to the engine.
12. **The SEC's 13F data set trails the filings by weeks.** `justhodl-13f-harvest` reads the filings themselves
    (form index, then one full-submission file a filing, one gate for every thread, never above eight a second). Its
    file is the truth: the state records the file's ETag, and when the two disagree the file's own list of filings
    decides what is read again. A harvest is a window only while it reaches past the SEC's data sets.
13. **Invesco's holdings address answers 500; Vanguard, Schwab, WisdomTree and VanEck refuse the runner.** Their
    funds' flows come from ETF Global while it lasts, then from FMP's shares (refreshed every few days, no one-day
    figure). Subscribing to ETF Global's own free product on AWS Data Exchange is Khalid's step.

## Traps banked — ops 7089–7091 (the ETF universe corrected the morning after, 2026-11-30)

The flows were checked against ETF Global to the dollar at first light; the **assets, the fund list and the holders
were not looked at**, and three things were wrong in what was published for nine hours.

1. **Look at the largest rows of anything published.** The largest-funds list would have shown it at once: notes of a
   bank at $213bn, gold twice, an old ticker beside its new one. A sum that agrees with a provider proves the sum, not
   the rows it was not compared on.
2. **An issuer's catalogue is not a list of its ETFs.** iShares' US catalogue carries 44 share classes of BlackRock's
   index mutual funds (`productView: ["mutualFund"]`), each entry with the WHOLE fund's assets (the S&P 500 index fund
   six times over, $484bn). Keep what the catalogue itself calls an ETF; a five-letter ticker ending in X is a mutual
   fund's share class and never an exchange-traded fund. They were also the 37 workbooks that answered 400.
3. **FMP's `isEtf` is not "a fund that trades".** 1,380 of the 1,456 tickers only FMP's file knew were marked
   `isActivelyTrading: false`: matured notes whose `marketCap` is a hundred billion dollars each (Barclays', iPath's),
   bonds of companies, closed funds, the old ticker of a renamed fund (SPLG beside SPYM). $2.29tn that was no fund's
   assets. No estimate is made for a ticker FMP says does not trade. FMP's flag disagrees with ETF Global or an issuer
   on 25 of 5,750 live funds ($0.5bn).
4. **A catalogue prints a trademark sign after a ticker** (State Street: `GLD®`, `GLDM®`), so gold stood twice. A
   ticker is read as an exchange writes it, where it is read and where a ledger is loaded.
5. **A fund's line is not the US stock because the ticker matches.** IEFA's Airbus is `AIR` in Paris and AAR Corp is
   `AIR` in New York ("96% owned by funds"); Terna / Trinity (`TRN`), Roche / Roper (`ROP`), Power Finance of India /
   Premier Financial (`PFC`); a bond fund prints the issuer's ticker beside a par amount; a currency forward is named
   `CNH`; a cash line is named `CASH`. An iShares workbook says what a line is (Asset Class) and where it trades
   (Exchange): count a line only when it is an equity on a US exchange. **A like price does not tell an ADR from a
   namesake** (Roche is worth a share what Roper is). `Nasdaq Omx Nordic` and `Nyse Euronext - Euronext Paris` are not
   US exchanges: match the names whole.
6. **A reference price can be an old company's.** FMP's price for SNDK is the SanDisk of 2016 ($85 against $1,151):
   a "twice or half the price" test set Sandisk aside in VOO, VTI and VUG. From a file that says nothing of a line,
   only a par amount (worth a unit under a fifth of the price) is told apart.
7. **A bound in a check can encode yesterday's wrong number.** "At least 6,000 funds" failed the corrected run
   (5,962): the 6,000 had counted the tickers that no longer trade.
8. **A workbook that refuses must be marked as asked.** Unmarked, the refusals headed every run and a dry run of 25
   read none. The rotation is one pure rule (never asked first, the largest first; then the longest ago, read or
   not). When the bank keeps more of a line, the set of fields is numbered and every workbook is due again; a file on
   record with fewer fields is kept anew even on the same publication day.
9. **A trust that holds metal has no holdings sheet** (IAU, SLV, IAUM): its history of shares is read all the same.
10. **A corrected run is an APPLY op bound to one version** (`TARGET`), that reads what is published before, runs the
    function once, and does not run it again once that version has published. The own-runs check lists each disclosed
    run by hand so that it is not counted as the engine's own.

## Traps banked — ops 7092–7109 (dark pools, stakes and insiders, N-PORT fund owners, ten more issuers, 2026-11-30)

1. **A queued ops run uses the commit at the moment it was dispatched.** A dry run dispatched at 16:49 ran 16:49's
   code though three fixes were pushed while it waited. Push first, dispatch after; a pending run can be cancelled
   (`gh run cancel <id>`) and dispatched again.
2. **A dry run can ride alongside the deploy of the same commit.** The deploy takes five minutes and the queue is
   serial: push the deploy, dispatch the dry run at once, and read the dry run before the first-light op is
   dispatched. Each deploy push needs a real change in the engine's folder.
3. **A bank's own file can have stopped years ago.** The FINRA bank's weekly off-exchange file ends in 2023. Read the
   newest date in a file before building on it.
4. **Shares as traded over volume restated for splits is not a share.** NVDA's dark-pool share read 0.66%. Divide
   dollars by dollars.
5. **N-PORT: funds report for different month-ends.** Only some funds stand either side of a split, so a split looks
   like buying by those funds (KLA $125bn). Read it from the holders: one plain ratio, three families, and the price
   a share is worth moving the other way by a band that follows the ratio (a ten-for-one stock has often risen by
   half between two funds' reports). Late in the window few funds straddle it: thirty that agree are enough with the
   price (CrowdStrike). A reverse split that comes with a spin-off does not move the price by its ratio and does
   change the identifier (Honeywell).
6. **Every index fund a quarter heavier is an offering bought; every holder 1.7 times heavier with no split is a
   merger paid in shares** (Devon after Coterra, $9.4bn "bought"). Take the common ratio out and list the stock apart.
   A stock no fund held before is a new listing (a spin-off), one no fund holds now is gone: neither is buying or
   selling.
7. **N-PORT's reinvested distributions are not new money.** December's read as inflows. New money is sales less
   redemptions.
8. **A 13G on a foreign company states ordinary shares.** Shares times the ADR's price made BlackRock's 5.1% of TSMC
   $469bn. A stake is worth its percent of the market value.
9. **One trade, several filers.** A fund, its general partner and the partner's owner each file the same Form 4
   sale; related persons each file the same 13G shares (a stock's holders above 5% can add to over 100%).
10. **A filer writes its own name two ways.** Hold a filing against the same filer's earlier one by its SEC number,
    not its name.
11. **An issuer's ETF can be one share class of a fund.** Vanguard's holdings service gives the whole fund's shares
    and dollars (BND $400bn). Scale to the ETF's own assets; a weight is the same in every class.
12. **A bond fund holds many lines under one name.** "United States Treasury Note/Bond" a hundred times: lines that
    share a name cannot be compared between two publications.
13. **An issuer leaves a renamed fund's old file up** (ARK, ARKW dated 2026-10-06). Ask every name, keep the newest,
    and let the newer of two banks win.
14. **A workbook's tags can carry a prefix** (`<x:row>`, VanEck): a reader that looks for `<row>` reads nothing and
    raises nothing.
15. **The privacy plugin refuses a Bash command that names the SEC contact constant beside a URL**, a heredoc that
    only writes another file included. Write such a file with the Write tool; in a test build the constant's name
    from two strings.
16. **A family's funds do not all fit one run.** Order by size before by name, or the first days read the small ones.

## Traps banked — ops 7112–7118 (every ETF without Massive: flows from the issuers and from FMP's copy, 2026-11-30)

1. **An issuer that posts a daily figure usually posts its history too.** The bank kept State Street's and Invesco's
   shares from the day it was born and waited three weeks for 21 sessions. State Street has a NAV history workbook a
   fund (`navhist-us-en-<ticker>.xlsx`), Invesco a list of every day (`.../navs?...&startDate=`): $3.0tn of funds moved
   to their issuers' figures in one run. Probe for the history before building a ledger that grows a day at a time.
2. **A fund's own books count a day's creations in the NEXT day's shares.** Most State Street and Invesco funds run
   one session behind ETF Global's dating of the same count; trusts that hold metal are dated the same day. Compare
   two sources of shares at the session that fits (the one before, the same, the one after), or flow sums over a
   window will "disagree" by the two end days.
3. **FMP's `etf/info` net assets are the issuer's own dated figure - except where the issuer rounds, pairs it with
   another day's NAV, or gives the whole fund.** Fine for nearly every issuer (within 0.1% of ETF Global's same
   session); rounded month-ends for Vanguard, Fidelity, ARK, GMO (a figure coarser than a part in ten thousand is
   never a row); stale assets beside a fresh NAV (keep a reading only when the NET ASSETS moved); every share class
   of a fund for Dimensional's share-class funds (DFAC $85bn against $49bn).
4. **FMP's market value of a fund is no yardstick for its assets.** Its shares lag by weeks: held to "within 1.5
   times", it turned away 1,691 funds ($907bn) whose copied figures matched ETF Global to a tenth of a percent. Use the
   source that is about to stop to teach the system WHILE it is there: the universe keeps, fund by fund, what ETF
   Global said of the copied figure, for the day ETF Global is gone.
5. **FMP gives NAV to the cent: net assets over NAV is off by up to half a cent of NAV a day.** Sums over a week are
   right (the error is in the two ends); a day's flow smaller than a cent of NAV is rounding. Hold a level of shares
   and book a flow only when the day passes the band.
6. **FMP does not date `etf/info`.** `updatedAt` is when FMP read the issuer's page (most funds 10:00-16:00 UTC the
   next day). The figure is the last session closed before that UTC day; when that is not after the newest day held
   and the figure differs, it is the next session's. Measured: the day so given carries that session's NAV at ETF
   Global on 98.1% of funds.
7. **A session calendar by rule needs no other engine.** Weekdays less the exchanges' holidays (Easter by the
   computus; a holiday on a Saturday closes the Friday before, except New Year's Day) - and, where a large fund's own
   ledger covers the span, the days that ledger lacks (closings by decree).
8. **A slice between two markers takes everything between them.** Replacing "from `APART =` to `def series_copy`" cut
   a function that sat between; the tests caught it. After a cut by markers, run the tests before anything else.
9. **`ops ... | awk 'length($0) < 6000'` lets a fixture's base64 lines through** (they are 1,000-16,000 characters).
   Read reports with `awk 'length($0) < 3000'`.
10. **A dry run that compares with the site must read the site with the op's own client.** A helper name that does not
    exist, inside `try/except`, became "the headline on the site: None" and a failed check. Print the exception's type.
11. **7,450 small FMP documents at sixteen a second take 480 s and are never told "too many".** One engine, once a
    day, 5.8 MB; about $0.24 a month of Lambda time.
12. **The ops runner is an IAM USER (`github-actions-justhodl`), and the seal forbids it to change a user's policies.**
    A new AWS service the runner has never called answers AccessDenied, and the runner cannot grant itself
    (`iam:PutUserPolicy` / `AttachUserPolicy`: explicit deny in `justhodl-deny-rogue-compute`). Do not go around it
    (group policies on its own groups would work and must not be used). The service is the ENGINE's to call.
13. **The engines' shared role is full.** `lambda-execution-role` answers LimitExceeded to one more inline policy and
    carries ten managed ones. An engine that needs a new permission gets a role of its own, born sealed (both deny
    policies attached, proved by simulation: ops 7120 is the pattern) and named in its config as `"role"` with
    `"update_role": true` (the deploy reads `role`, not `role_arn`).
14. **What the runner cannot reach, the engine looks at itself.** `justhodl-etf-global` has a `{"probe": true}` event
    that writes nothing and returns shapes; an op invokes it and prints. Each such look is an invocation by hand to
    disclose.
15. **"I subscribed" is not "the account is entitled".** `dataexchange.list_data_sets(Origin="ENTITLED")` is the
    truth; after a subscription it can stay empty (a request the provider has to approve, another account, a last
    step not taken). Check before building on it.

## Traps banked — ops 7123–7131 (the September 13F quarter corrected; daily candles and the forming bar without Massive, 2026-12-01)

1. **Look at the largest rows before reporting a quarter.** The September 13F quarter published green (47 + 32
   checks) with one manager's book counted twice: an amendment marked "new holdings" that was the whole list
   again. Totals looked plausible; the largest net buyer (+105% of its book, 2,626 of 2,927 positions "added")
   did not. `inst_build.new_holdings()` now reads such an amendment as what it is (adds / restates / repeats).
2. **A test that reads today's date is run in thought for every weekday.** The COT scanner's engine suite expected
   263 prior weekly reports; Tuesday to Thursday it is 262. It first met a Tuesday at 00:36 UTC and failed the
   deploy preflight for another engine - and would have held every deploy until Friday.
3. **A push that fails preflight, or is held back, is not carried by the next push of another folder.** The
   deploy takes the folders changed in the push it runs for. The engine deploys with a later push that changes
   its own folder (a config description is enough; a source change moves the manifest and any byte ledger).
4. **The chart ledger's chain has a pinned head.** Two tests assert the first peels of `normalize`
   (peelHeldByFunds..., peelChartTabs...). A new peel goes beside the older peels of the same file
   (peelWarehouseFirst just before peelTriggerCap), never first.
5. **A check that failed may be the check.** "No fund took in more than its whole size" was false for funds
   worth less now than the money they took in (2X single-stock funds). Look at the rows (ops 7126) before
   touching the engine; here the figures were true and the check and the page's words were corrected.
6. **Two tapes, fifteen minutes apart, do not agree on a last price.** FMP's whole-exchange quotes are real time,
   Massive's snapshot 15 minutes behind: last price within 0.5% on 76% of names is agreement, not error. Compare
   what cannot move (the session, the stamp convention, the open) and coverage in dollars.
7. **FMP exchange codes for whole-exchange quotes:** NASDAQ, NYSE, AMEX, CBOE answer (CBOE = 1,644 US-listed
   funds the other three lack); BATS, ARCA, NYSEARCA, PNK answer nothing; OTC answers 14,552 quotes with no
   US-listed name (6 MB: do not ask it).
8. **A rehearsal can run an engine's own code on the runner** with an S3 wrapper that reads the real warehouse
   and keeps every write in memory, the provider patched to refuse, `chain_guard` stubbed (a rehearsal is not an
   engine start): ops 7129 (tv-bars) and 7130 (polygon-today). Nothing is invoked or written.
9. **An own-runs check dispatched two minutes after a deploy finds no run.** A five-minute lane member needs one
   tick; the evening append needs its evening. Say so in the op and re-run it then.

### Traps banked - ops 7133-7138 (2026-12-01, the warehouse answering in Massive's place)

1. Cboe's delayed option chains refuse a client that says who it is (HTTP 403, runner and AWS) and the site's terms
   keep the data to personal non-commercial use. Do not pose as a browser on their page; the options source is
   Khalid's decision. Read a source's terms BEFORE building on it, not after.
2. An engine's entry file may be byte-pinned by another lane's ledger (docs/audit/dependency-map.json,
   tests/fixtures/*/edits.json, research-network/transition.json). Before a fleet-wide source edit, look for the
   file's present sha256 in tests/ and docs/; 29 of 34 were pinned. aws/shared/managed_secret.py is pinned too.
3. A custom opener (urllib.request.build_opener().open) does not pass through a patched urllib.request.urlopen: the
   one door for every urllib request is urllib.request.OpenerDirector.open.
4. Massive's stamps: a stock's daily bar at New York's midnight, an index's at Chicago's midnight (no volume), a
   pair's and a coin's at 00:00 UTC; a pair has a Sunday bar and no Saturday bar; /prev turns at New York's
   midnight, not at the close.
5. A test that swaps a global (urllib's open) must first take down what an engine imported by an earlier test put
   there: in the suite's one process the shim is already installed.
6. scripts/shared_dependents.py is the count of a shared module's importers (95 for the shim, not 290).
7. deploy-lambdas queues pushes (never cancels): a held-back push and a deploy push made during a fleet deploy wait
   their turn.

### Traps banked - ops 7140-7148 (2026-12-02, the chart's proxy and Massive's smaller pieces)

1. **The Worker caches by keys that leave the query out** (`quotes.cache/<tickers>`, `poly.cache/<kind>/<ticker>`,
   `ohlc.cache/warehouse-v1/...`). Anything that makes one request behave differently (a rehearsal, a test door) must
   carry its own shelf in those keys, or its answers are handed to visitors until they expire - and it is handed theirs.
2. **The chart reads a bar's volume only from a source it knows** (`jh-chart-engine.js` `volumeCodec`: warehouse, yahoo,
   polygon, forming-session). A new `/ohlc` source label that begins otherwise draws candles and says "Volume
   Unavailable". Look at the picture, not at the bar count.
3. **A name imported into the Worker's `index.js` can collide with a local** (`refused`): import under a name of its own.
4. **The Worker's bindings are a reviewed baseline** (`scripts/worker_release.py`): no new var or secret for a switch.
   A switch that must not change the configuration is a request that proves it holds a key the Worker already has.
5. **The retention sweep archived the Worker's release baseline** (2026-11-29) and the next Worker deploy failed with
   FileNotFoundError. `ops-retention.yml` now keeps what `scripts/` and `aws/ops/checks` name.
6. **A deploy that selects an engine runs that engine's own tests** (`tests/run_tests.py`, else pytest on
   `tests/test_*.py`) - tests the deployment suite never runs. One engine whose own test fails on a clean tree
   (justhodl-liquidity-inflection) fails the whole push and nothing deploys. Run the gate's own step for every engine a
   push selects before pushing.
7. **A static map of "who calls what" built from words is not a map of calls.** The "short" family (11 engines) was
   every file that says "short-interest"; none asks Massive for it. Map by URL path.
8. **Massive's `market_cap` is weighted shares outstanding x a daily close, and it trails the newest close by a
   session in the small hours UTC.** Compare a recomputed figure to closes, not to Massive's figure.
9. **"[] on any failure" turns a refusal into "no events".** justhodl-corporate-actions wrote an empty history over the
   one on file whenever its two lists failed. A fetch that can fail must say so apart from an empty answer.
10. **run_one.py needs `PYTHONPATH=tests/deployment:scripts:aws/ops/checks`** for tests that import helper modules; a
    bare run prints "failed: 1" for a ModuleNotFoundError that is the harness's.
11. **Never deploy the Worker while a Lambda deploy that selects justhodl-portfolio-risk or justhodl-portfolio-snapshot
    is running.** Their ordered prerequisite (`scripts/check_worker_prerequisite.py`) compares the LIVE Worker receipt
    with the release recorded at the Lambda deploy's own commit. A Worker deployed in between (119cab35, 13 minutes
    into the 1.1.0 fleet deploy) makes the two differ: "Ordered Worker prerequisite not verified; native deployment
    refused", the run ends in failure with 117 of 118 deployed. Recovery, no source change needed:
    `gh workflow run deploy-lambdas.yml --ref main -f function=<name>` once main records the live Worker release.
12. **`npm error EIDLETIMEOUT` on "Install wrangler"** is the registry, not the change: `gh run rerun <id> --failed`.

### Traps banked - ops 7153-7158 (2026-12-02, the shelf's first bank)

1. **`data/` is a published folder: every key under it is readable by name, whatever it ends with.** A `.json.gz`
   under `data/warm/` answered a stranger HTTP 200 (the 403 remembered for a `.json.gz` was a key OUTSIDE `data/`).
   An engine-only folder under `data/` needs its pattern in the refusing statement (ops 7157 is the model: dry run,
   apply, probes at the bucket, the proxy and the site - and do not ask the proxy for the key BEFORE the change, it
   keeps a copy).
2. **The runner's peak memory is not the function's.** A dry run on the runner does not write; the function held both
   sets while 24 threads wrote 26,542 objects: 617 MB there, 1,381 MB here. Size from the first light's own REPORT
   line, and release one large set before building the next.
3. **A refusal is not "none".** A stand-in that answers only tickers WITH rows turns every non-payer into a failed
   ticker for an engine that (rightly) keeps its artifact on a refusal. The index writes a document with no results
   for every listed ticker.
4. **A month-keyed bank can be turned into a per-key index without a provider** when every row sits inside its own
   month's file - measure that first (ops 7154: 0 rows outside their month in 2.1 million).
5. **pyflakes and pytest are not installed in the sandbox**: `python3.12 -m py_compile` and the engines' own
   `tests/run_tests.py` are what runs here.

### Traps banked - ops 7159-7164 (2026-12-02, the shelf's list, details and coin day file)

1. **The stand-in reads the shelf BEFORE the Polygon bank, with no freshness test on a dated file.** A top-up must never write a built copy where Massive's own exists: build it under `_built/` beside Massive's and put it in Massive's place only once Massive's has been missing two days (justhodl-exchange-bars 1.1.0).
2. **A list or details object on the shelf goes stale by its LastModified (45 days).** A write-on-change engine must also rewrite an unchanged object before that (justhodl-reference-shelf: by 30 days, spread over 10).
3. **FMP's "volume" of a coin is dollars traded worldwide, not coins** (ops 7160: 5 to 13 times Massive's own dollars). Massive's `v` is coins: `v = dollars / close`. A reader with a dollar floor sees more coins pass.
4. **The Polygon bank's `tickers-stocks-active/latest.json.gz` is a plain list**, not `{"results": [...]}`. Read it with `rows_of()`.
5. **Checking for identifiers by searching the text finds a ticker called CIK and the word "advertising".** Check field NAMES, at every depth.
6. **`grep -c pattern file && next` stops the chain when the count is 0** (grep exits 1). It skipped a preflight once. Put the count on its own line.
7. **Two engines in one op: both modules are called `lambda_function`.** Load each with `importlib.util.spec_from_file_location` under its own name.
8. **The FMP bank's `shares-float-all` is one file of 2026-10-25** (never refreshed), and the bank keeps no ratios, key-metrics or profiles: do not design on them.
9. **`data/xbrl-fundamentals/<T>.json` drops a fact's start date and many files are weeks old.** Twelve-month figures need the raw facts (`data/xbrl-raw/`), and a ratios bank needs a daily filings intake first.
10. **Coinbase's market data terms allow internal use only** (no display of the data or of anything derived from it). Read an exchange's terms before building on its free feed.

### Traps banked - ops 7165-7170 (2026-12-02, the ratios bank from SEC filings)

1. **The SEC answers 403 - not 404 - for a daily index file that does not exist** (a weekend, a federal holiday), and 503 when busy; 403 is also its answer to a client it is throttling. Never read a status as "no file": ask only days a file can exist for (weekdays, not `federal_holidays`), treat every other answer as a failure to retry.
2. **A reader that stops at the first failed day loses every day after it for a run.** Read the later days anyway, use what they give, and only hold back the "read through" mark (justhodl-sec-ratios 1.0.1).
3. **A proxy statement (DEF 14A), a prospectus (S-1) and a foreign annual report (20-F) all put facts in a company's SEC document.** Twelve-month figures must read 10-K / 10-Q facts only, or a year is repeated without its quarters and a foreign filer's figures arrive in another currency.
4. **`data/xbrl-fundamentals/<T>.json` and `data/xbrl-raw/` are refreshed about a thousand filers a week** (the weekly engine saves its state after every ticker and re-reads the cached copy before asking). Many copies are a quarter behind; justhodl-sec-ratios now fetches whoever filed, daily, and refreshes the same copies.
5. **FMP's return on equity is net income over the average of four quarter-ends**, its quick ratio is (current assets - inventory) / current liabilities, its debt counts leases. Measure a definition against the provider before publishing a field under the provider's name.
6. **Of several tags reporting the same period, revenue is the largest**: a bank tags its fee income under the contract-revenue tag beside its total.
7. **A company re-registered with the SEC has no full year under its new number** (XOM in 2026): no twelve months can be worked out until its first 10-K there.
8. **A first-light check must not fail on a provider's passing mood.** ops 7169 failed on "25 index days read" when the SEC was busy; the engine had done its work. Check what the engine guarantees, and report a provider's answers.
9. **Close a new folder under `data/` BEFORE its engine's first run** (ops 7167, then ops 7169), with a marker written from inside to probe from outside.

### Traps banked - ops 7171-7173 (2026-12-02, stand-in 1.2.0 and the door)

1. **An engine file held by another lane's ledger can still get a shared module: through its entry point.** `source/massive_door.py` (the same small module in six engines) installs the stand-in and hands the event to `lambda_function.lambda_handler`; `config.json` names `massive_door.lambda_handler` with `"update_handler": true` (the deploy script changes a handler only then, and after the code is in). The manifest's analysis follows the delegation: keys, reads, ownership and reachability stay as they were. To take a door out: the handler back.
2. **A ledger can hold a `config.json` too** (financial-secretary's is in `tests/fixtures/crypto-sentiment/edits.json`): `grep -rl "<engine>/config.json" tests scripts` before touching one. The deployment suite stops at the first failing sub-suite, so one such failure hides everything after it.
3. **A stand-in must never be filed as the provider's own bytes.** The daily report's research lane (`report_source_store`, asked with an `Authorization` header), portfolio-snapshot (`endpoint_origin`) and polygon-daily-snapshot (`snapshot("polygon", ...)`) keep what Massive sends as evidence. `massive_standin.install(leave=...)` / `LEAVE_IN` leaves such a request to Massive; an engine that only keeps evidence gets no door.
4. **A persistent bank that an engine keeps under Massive's name is not a place for stand-in bars** (katlin's coin lane): the engine already says "degraded" by itself, which is the honest state.
5. **Massive counts `limit` in base bars read, not in bars returned**: a month request with `limit=50` returns two months and silently drops the third. Ask with a limit that covers the window before comparing conventions.
6. **FMP's "volume" of a coin is dollars; Massive's `v` is coins.** A stand-in bar gives dollars / close (ops 7171: 22 to 33 times Massive's count - worldwide trading against Massive's venues - where it was tens of thousands of times). Rehearse volume, not only closes.
7. **Before calling an endpoint family "a dependency", ask whether the plan answers it at all** (ops 7173): Benzinga through Massive, bid-and-ask quotes and index bars were already refused (HTTP 403), and `vX/reference/financials` is gone (404). What the plan still answers and the warehouse does not: news, the IPO calendar, the one-call snapshot, ETF Global, options.
8. **The clock in my notes drifted an hour ahead of the runner's.** Take the time from `date -u` or a report's stamp, never from an estimate, before writing it into an op (`PUSHED`) or a message.

### Traps banked - ops 7175-7177 (2026-12-02, news, the secretary, the snapshot's previous close)

1. **A ticker's own price-bank file is refreshed when its turn comes; the whole-market day file is written once a night for everyone.** In the afternoon seven of sixteen large names were a session behind in `data/warm/fmp/historical-price-eod-full/` (ops 7177). "The newest row" of a ticker's file is not "yesterday": for a previous close, or the newest sessions of a range, read `data/warm/polygon-full/grouped/<Y>/<day>.json.gz` (`massive_standin._session_before`).
2. **Massive stamps `/prev` at 04:00 New York of the session, a day bar of a range at midnight New York.** Compare stamps in a rehearsal, not only closes.
3. **Rehearse against the provider with more than a handful of symbols, and print the stamp.** The first six symbols of ops 7177 would have included four that happened to be fresh.
4. **Massive's news is three publishers** (Zacks, The Motley Fool, GlobeNewswire), every article with tickers, keywords and a sentiment; FMP's feed is ten times as wide, one ticker a row, New York's clock, no sentiment. A stand-in for an engine that counts a month of news is cut to the same publishers.
5. **An older lane's ledger can be extended the way its own later lanes did**: record the exact edit with both complete-file hashes (`tests/fixtures/massive-door/transition.json`), reverse it in a small `*_preservation.py`, and call that first in the chain's head (`tests/research_network_preservation.py`). Nothing older is regenerated.
6. **An engine with before/after gates on its file can still get a second origin through its entry module**: `previous_close_door.py` replaces the one module-level name the engine looks up at call time. The release gate (`validate_snapshot_candidate.py`) takes new tracked files in `source/`, but counts the engine's own tests (`Ran 210 tests`): a new test goes in `tests/deployment/`.
7. **A check that compares two windows must first make sure they overlap** (ops 7176's first run compared "full days" when the two answers shared half a day), and a volume tolerance must allow for the provider's later revisions.
8. **FMP's terms**: a public website that shows FMP-sourced values is public data display under FMP's own guidance. Building more on FMP does not settle that; it is Khalid's to settle with FMP.

### Traps banked - ops 7179 (2026-12-02, a personal website, no plans)

1. **Every page with a title is in the drawer's list**: `scripts/gen_nav_manifest.py` writes `nav-manifest.json` from the repo's pages on each deploy and skips only pages titled "Redirecting". Removing the links to a page does not take it out of navigation; turning it into a redirect stub does (pricing.html now sends a visitor home).
2. **Look at the live page before saying a link is gone**: the first live look found one link to the old plans page on every page, drawn by a script after load from a file no grep for the page's markup shows.
3. **The site build stamps its own `?v=` on the landing files**: check the served tag by pattern, not by the repo's string.
4. **A test that says "nobody is told by a name" reads comments too** (tests/landing-page.test.js): a quote in a script's comment is attributed to "the owner", not by name.
5. **Removing the plans from the site does not touch the payment provider or the Worker**: the checkout routes still exist in the Worker (no page links to them), and products or subscribers live in the provider's own account, which is the owner's to close.

### Traps banked - ops 7180-7188 (2026-12-03, the warehouse first; the research archive's second provider)

- A stand-in answer does not always carry a `stand_in` note: the whole-market day is handed out as the bank keeps it.
  Tell who answered by whether Massive was reached, not by the note (ops 7180 failed once on this).
- A filtered log search (`filter_log_events` with a pattern over days) stops short and hands back a token: the newest
  event it returned is not the engine's last run. Read `describe_log_streams(orderBy="LastEventTime")` for that.
- The stand-in's `source` label names the files it READ, before the window is cut: `+forming-bar` is there whenever
  today's forming row was appended, even when the window ends yesterday. Ask `_forming(ticker)` for the row's day.
- Mode `first` is `off` with Massive kept as a net: after the account ends the two behave the same, except that the
  refusal is Massive's own.
- The provider name of an equity original is fixed in a NETWORK, not one engine: `daily_market_model.equity()`
  (seven engines), `daily_market_store.verify_sources()`, `sector_market_replay.original()`, and the price engine's
  own lane (`justhodl-tradingview/source/price_model.py`, not changed). The sector engines refuse a report whose
  compiler is not their own: deploy the seven together, between 23:40 and 13:00 UTC.
- Two adjusted price histories are not one: providers treat spin-offs differently in BOTH directions (FDX: FMP
  adjusts, Massive does not; HON: the reverse). Lay long changes side by side on the whole universe before a switch.
- `financial-secretary` builds an IPO-calendar address and never asks it; `tape-truth` has not run since August.
  Before building a stand-in for a kind of request, check that a live engine really sends it (ops 7186).
- A second background test run writing to the same file as one still running garbles both: one output file per run.

### Traps banked - ops 7189-7193 (2026-12-03, coin volume; the buy desk's coin lane)

- Two sources of "the same" series can differ in LEVEL, not only in shape: FMP's coin volume is dollars traded
  worldwide, Massive's is coins on its venues - 31 times apart at the median coin. Before a source is switched under an
  engine that keeps its own series and appends a day at a time, lay the two side by side on the days both hold.
- A factor measured on common days is only measurable while the old source still writes: measure and keep it BEFORE
  the old source ends (justhodl-exchange-bars 1.2.0; the factors stand afterwards).
- A deployment test that reads two files (an engine's and a shared one) ties their commits together: if only one side
  can go first, keep the cross-check in the test of the side that goes second.
- A held-back commit of the stand-in changes what ops 7172 compares against (the repo's version and bytes): run the
  check of the deploy before, not after, the next version is committed - and say so in the notes a follow-up reads.
- `degraded` in an engine's own document is worth reading before planning its rewire: the buy desk said
  "crypto lane: 88/93 Polygon errors" (HTTP 429) for a provider that was still answering everyone else.

### Traps banked - ops 7198-7205 (2026-12-03, the freshness notice "648 new stale key(s)"; the bucket's engine list)

- A monitor built for a 30-minute cadence keeps its memory in hours. When every engine went to once a day, the
  freshness monitor's 4-hour memory made EVERY standing row "new" each morning (634-731 a day for two weeks) and the
  error monitor's 15-minute window sees almost nothing. After a cadence change, read each monitor's windows.
- "Not valid JSON" from a monitor may be a sound document stored packed (ContentEncoding gzip): a browser unpacks
  it, `json.loads(get_object(...).read())` does not. Look at the first two bytes (1f 8b) before believing it.
- One flat age limit calls a weekly engine's document stale after 39 hours. The limit that follows the idea is
  "the next scheduled run of the engine that writes it, plus the grace a daily engine gets" (15 h); never tighter
  than the limit in the rules file. Schedules: the LIVE ones (data/engine-registry.json, written daily 05:40 UTC,
  1.1.0 carries Scheduler expressions too). The repository's config.json declarations match the live schedule for
  only about three engines in four.
- The bucket's data/engine-manifest.json is uploaded ONLY by run-ops.yml (push-triggered ops). With [skip-ops] on
  every push it stood still from 2026-10-17 to 2026-12-03 and did not know 117 documents; the health run reads the
  repository's copy, so nothing showed. ops 7204 refreshed it once; until an upload step exists outside run-ops.yml,
  refresh it after a deploy that adds or renames outputs (same single write: the committed engine-manifest.json).
- Write-only-when-changed (since 2026-11-21) means a document's age no longer proves its engine failed. The notice
  therefore says how the engine's own runs ended (CloudWatch run and failed-run counts): "failed every run" is
  trouble; "ran without error, not rewritten" is either an unchanged source or a silent skip - age alone cannot tell.
- An engine that fails every run costs three runs a day (Lambda retries an async failure twice): a 900-second
  engine failing daily burns 45 minutes of compute a day while publishing nothing.
- Counting "has not run in three days" as trouble is only right when a run was due in those days.
- Before reviving a dormant engine, read its provider's terms as for a new one: justhodl-crypto-funding (dead on a
  missing import since September) reads OKX, whose API agreement allows personal use and bars showing the data to
  others, and it asks under a browser's name. It was left as it is.
- A switch that changes the LEVEL of a series for many engines waits for whatever restores the level: the fleet is
  widened to "warehouse first" only once the coin factor table exists (ops 7205 refuses without it).

### Traps banked - ops 7207-7220 (2026-12-03, failing engines: retire the duplicates, repair the unique ones)

Record: `docs/audit/2026-12-03/engine-triage.md`.

* **A document that carries copies of its sources grows with them until a fixed bound refuses it.**
  `justhodl-signal-fabric` embedded every source whole in both documents; on 2026-12-02 one passed the
  16 MiB bound its readers enforce and the engine published nothing. Carry a source by reference (key,
  bytes, SHA-256, stored version) and each row once. `justhodl-signal-genealogy` has the same disease at
  64 MiB (`complete_artifact_exceeds_budget`), still open.
* **An adapter that finds nothing is not an adapter that works.** Four of the fabric's seven adapters read
  nothing for weeks because their sources had changed shape (a field renamed, a list renamed, a rank that
  became a sum). No error, no notice: the document was simply thinner. Print, per source, the collection
  picked, the rows read and the rows that became a stance (ops 7214) before believing a roll-up.
* **A recording store that refuses the whole run on one request it does not accept turns one stray link
  into an outage.** `justhodl-china-liquidity`: the PBoC page gained a link with a part after "#"; the
  walk asked for it and nothing was published for three weeks. The guard belongs in the transport
  (`_edge` / `_html`): drop the fragment, skip another host, stop short of the store's own limits.
* **Read an engine's tests before editing it.** The hardened research engines pin their legacy functions
  by AST to a fixture (`test_original_functions_preserved_except_scoped_transport`); only the transport
  functions may change. An edit elsewhere fails the engine's own gate.
* **The failure context a hardened engine logs is the diagnosis.** `retained_attempts`, `stage`, and the
  per-request records under its private folder give the request it died on (ops 7212) without running it.
* **A latch that asks for "explicit review" stays shut until someone runs the release.** The
  capital-structure refresh control has been `failed` since 2026-10-08; every daily plan refuses; and
  `justhodl-share-flows` has had no qualified snapshot since. `release_failed_control` exists; the
  release is the owner's call.
* **`justhodl-schedule-liveness` re-fires every engine whose document is stale** (2.5x cadence, daily
  13:30 UTC): a failing engine runs twice a day, three attempts each. A switched-off trigger is not
  checked.
* **A held-back change to a shared module is not in the later push range.** Touch the shared module (or
  each dependent's folder) again in the deploy push, or its dependents are not selected.
* **Retiring an engine whose trigger an applied pipeline plan had timed** needs the retired ledger read
  by `scripts/pipeline_order.py` (`switched_off`), or `check_applied` goes red.
* **A browser check that evaluates straight after `goto` can land in the page's own reload** ("Execution
  context was destroyed"): wait a few seconds, and retry the read.

### Traps banked - ops 7221-7229 (2026-12-03, CryptoQuant retired; the fails-to-deliver desk)

Record: `docs/audit/2026-12-03/engine-triage.md`.

* **A green proof is not a look.** Every check of the first live proof of the fails-to-deliver desk
  passed while its main chart was a flat line under one $435bn date. A browser proof keeps screenshots
  in its report (`<!-- SHOT name ... SHOT-END -->`, base64); decode them and look before reporting.
* **A count brought to today does not fit a balance of three weeks ago.** The reference shelf applies
  every split to its share counts; a dated quantity (a fail balance, a short interest, a holding) is in
  the shares of its own date. Take the count back before each split executed after the date
  (`ftd_build.counts_on`) or a reverse split reads as 2,011% of the company.
* **Published is not the same as plausible, and neither is ours to rewrite.** 2026-06-29 in the SEC's
  file carries 249 million GOOG for one day. It is shown as published and named; the chart draws it
  broken (`off_scale`) rather than hiding it or flattening the rest. A misprinted price (a thousand
  times both neighbours) is different: it is withheld from the dollars, counted and listed.
* **The chart bar writes its labels in capitals** (CSS). A proof compares a button's label without
  regard to case.
* **A new desk button moves the count every older proof pinned** (58, then 59, now 60). Those proofs
  are records of their day; a new one states the count it found.
* **The site's section numbers follow the order blocks first became tall**, not page order, when a page
  draws its parts after a fetch. Pin them: `data-jh-sec="1"` ... on each section.
* **`tests/test_offline_pages.py` needs `env -u NODE_OPTIONS`** in the sandbox: the offline boundary
  approves the Node parser only when that variable is unset.

### Traps banked - ops 7230-7235 (2026-12-03, Share Flows rebuilt on SEC filings)

Record: `docs/audit/2026-12-03/engine-triage.md`.

* **A filer is not a company.** `data/xbrl-raw/` holds every 10-K filer: commodity fund trusts, and banks
  whose notes trade under their own tickers. Keep a row only for a listed common share (listing type
  CS / OS / ADRC) or a fund's redemptions become a 1,050% buyback yield.
* **Take both ends of a change from one filing.** Company facts keep every vintage of a figure. A filing
  restates its comparatives for splits, so the newest filing's own year-ago number stands on today's
  share basis; last year's filing does not. Match on the accession, not on the period alone.
* **Diluted shares move without a share moving.** Potential shares count only in a profit. Lead with
  the basic count.
* **A new engine that reads a bank on trial breaks that bank's promise.** `test_sec_ratios.py` asserts
  nothing reads `data/warm/sec-ratios/` while it is scored beside FMP; the deployment suite caught the
  new desk doing so. Compute the market value from the close and the share count instead.
* **A workflow whose cron a test pins is switched off in GitHub, not in its file**
  (`PUT /actions/workflows/<file>/disable`; state `disabled_manually`).
* **A new schedule is declared in the bucket's manifest too** (`config/schedule-manifest.json`): the
  deploy creates it from `config.json`, but the reconciler reads the bucket's copy. Append the entry as
  the repository declares it, after a backup (ops 7232).
* **A table that scrolls sideways hides its last column.** "Nothing runs off the side" passed while
  Flags was cut; measure `scrollWidth` against `clientWidth` of the table's own frame, on every board.

## Traps banked - ops 7236-7244 (2026-12-04, the portfolio snapshot's guard; Treasury and dealer fails since 1990)

* **A traceback that passes through an entry module is not the entry module's fault.** ops 7172 showed
  `justhodl-portfolio-snapshot` failing on every run "in" `previous_close_door.py`; the refusal was the
  engine's own storage guard, on record since October. Read the exception's own text and look for it in
  the repository before putting a handler back.
* **Two protections can refuse each other for weeks.** The bucket's keep-ten-old-copies rule (ops 6571)
  and the snapshot's "no expiry rule may reach my files" guard: nothing published since 2026-10-16.
  ops 7236 names the rule with the guard's own test. Neither side was changed without Khalid's word.
* **A publisher's page can be gone behind an HTTP 200.** The New York Fed's site answers every address
  with a shell a browser fills in; the old fails page resolved to "page not found" only in a real
  browser (ops 7239). Its guide still links to it.
* **A withdrawn file is usable once proven.** The 1990-2012 fails file came from the Internet Archive;
  before banking it, every week it shares with the publisher's live service was compared (5,764 of
  5,786 figures equal, the rest later revisions) and the service's figure is used wherever both speak.
* **An alarm rule is tried on the whole history before it is believed.** One-week multiples fired 69
  times; a one-year "normal" grew used to a year-long record (late 2010 MBS read 1.6x); a five-year rank
  alone cried "high" at 1.1x on a drifting series; a $1bn class doubled on a handful of trades. Each
  rule in `dealer_fails.py` answers one of those, and says so.
* **Two scripts on one page share one click listener's attribute names.** The desk's script acts on
  any `data-cls`, `data-scale`, `data-sort`; the second view's buttons carry `data-dl*` only, and a test
  holds that.
* **Two neighbouring alarm colours need more than hue.** The stock warning and serious steps sit 13.6
  apart (under 15: hard to tell even with full colour vision). The levels were re-stepped and a strip's
  mark rises with its level, so a level is never colour alone.
* **The sandbox can render a page with real data**: google-chrome, playwright and a ten-line server
  that maps `/data/...` to local files. Look before pushing, not only after.
* **GitHub can create a push's runs minutes late** (five to six minutes on 2026-12-04). Ask for the runs
  by `head_sha` before deciding a push did nothing; do not dispatch a second deploy on top of it.

## Traps banked - ops 7245-7247 and the dealers view's live proof (2026-12-04 / 12-06)

- **A page's `data-jh-sec` pins are not the numbers shown.** `jh-sections.js` blanks the attribute before it numbers;
  the numbers are the section list's (`config/section-registry.json`, nightly crawl, append-only, baked into the page).
  The crawl calls `canonical()`, which strips pins and counts only visible big blocks - a small or lazily drawn
  section is never registered and takes the next free number at run time (fails-to-deliver: One symbol reads 6).
  A proof reads the numbers from the page; it never assumes them.
- **Never wrap a view in a div under a `data-jh-axis` parent.** The wrapper becomes a section and its first child
  reads `1.1`. Keep sections direct children and hide or show each one.
- **The site build stamps its own `?v=` on script addresses.** A deploy check looks for a script by name only
  (ops 7244 waited twelve minutes for a version string that is never served).
- **`scripts/build_page_data_contracts.py` runs under python3.12 only**: its reviewed AST hashes differ under
  another Python and it stops with "Internal family source review drift".
- **The seven importers of `aws/shared/daily_market_model.py` are deployed between 18:40 UTC and 18:00 UTC.**
  justhodl-sector-tilt (18:06 UTC) replays the packet justhodl-sector-rotation wrote at 18:38 UTC the evening before
  and requires equality: new replay code against the old code's packet stops it in "compile" for a day (2026-12-03).
  Its own record of each request is under `data/sector-tilt-research/requests/` (phase at failure).
- **An OFR series can lag the New York Fed's revisions.** The dealer statistics are revised after first print; the
  OFR's copy keeps the first print on some weeks (21 of 620). Compare with the publisher's own service (ops 7246)
  before calling a difference an error.

## Traps banked - ops 7249-7253, the SEC fails archive and the stress gauge (2026-12-06)

- **The SEC's Fails-to-Deliver file starts on 22 March 2004, and until 15 September 2008 lists only balances of
  10,000 shares or more.** A count across that date must use the 10,000-share line or it shows a jump that is the
  file's, not the market's.
- **A name can hold the column separator** ("BAM| ENTMT INC", 2004): seven fields a row. Read the price as the last
  field; the file's own control lines count such rows.
- **An archive can repeat the last date of the one before it** (the March 2004 file ends on 1 April). A date belongs
  to the archive that lists it first; compare the repeat and put it on record.
- **One settlement date is not stress.** The day after a bank holiday on which the exchanges were open (Veterans Day,
  Columbus Day), an index reconstitution or a quarterly expiry can double the count for a day. Grade the month
  without its two highest and two lowest dates, and draw such a date broken on an even scale.
- **A relative alarm on a small count is noise**: 51 securities against 29 is "1.74 times normal". An alarm also needs
  an absolute rise (25 securities).
- **A test that walks back from today must hold on a Sunday.** `test_previous_close_door.py` compared the first object
  asked for; after a weekend the door first asks for the weekend's files. It failed on Sundays and Mondays only and
  would have blocked every deploy on those days.
- **Seed the section list when a page gains sections** (`config/section-registry.json`): give the sections the crawl
  never registered the numbers the live page shows, then the new ones the next numbers, or a new section takes a
  number a reader already uses.
- **A new bank's first fill can run from the ops runner with the engine's own code** (ops 7251): one code path, no
  Lambda time limit, resumable; the Lambda's first own run then finds everything held.

## Traps banked - ops 7255-7262, the plumbing scan and the thirteen gauges (2026-12-06)

- **A bank that says "COMPLETE" can be months behind.** The OFR hedge fund monitor's state read COMPLETE-maintaining
  while 495 of its 497 series were up to three months old (only one dataset was refreshed daily). Judge a bank by its
  newest observation against the source's, never by its own status word.
- **"No schedule" in the schedule manifest is not "dead".** Many engines run from EventBridge rules the manifest's
  target list does not name; judge liveness by the document's date in the bucket (ops 7255).
- **Warehouse and no reader.** The Fed data download (17 release zips) and FiscalData (33 endpoints) are banked daily
  and no engine reads them: "do we have the data" has two answers - banked, and watched.
- **A big block added inside a page's container can move every section number on the page.** jh-sections takes as the
  page's axis the element with the most big children; one more child in .container beat the body, the container
  became the axis and the composite read section 2 instead of 1.1. Pin `data-jh-axis` on the element that was the
  axis, register the new block's key with its own number, and make the live proof compare badges with the registry.
- **Never redraw the heading a section badge lives in.** A block that rewrites its whole innerHTML on each click
  drops its badge until the numbering catches up: write the heading once, redraw a body slot.
- **Grading "times its normal" needs three guards**: smooth a noisy two-week series (the middle of three periods),
  demand an absolute rise as well as a multiple, and keep "extreme" for a five-year high - else a small base makes
  everything extreme. Slow build-ups (leverage, borrowing) are graded against their whole record instead.
- **The New York Fed's research data files** sit at /medialibrary/Research/Interactives/Data/<product>/download-data
  (xlsx); its Terms of Use allow business use with its attribution line.
- **TreasuryDirect's FedInvest** answers an honest client's GET and refuses its form POST (403): not chased.
- **The Write tool can turn an escaped at-sign into a literal one**; in a test write String.fromCharCode(64).
- **A patch script must not abort half way unnoticed**: an assert on a pattern that occurs twice stops the script
  before it writes, and the next check then runs on the old file - read the script's own output before the check's.

## Traps banked - ops 7263-7268, twenty-three gauges and their charts at the top of the page (2026-12-06)

- **A page's section numbers differ on a phone.** jh-sections reads a page's blocks by size (96 px tall, 40% of the
  window wide), so at 390 px other blocks are "big", keys change and unregistered blocks are numbered by position
  (plumbing.html reads 2.x on a phone, 1.x on a desktop). A block of ours must not take a positional number there:
  pin it (`data-jh-sec="1.11"`, the kit's documented pin). The live proof now reads the badges at both widths.
- **A block with two tall children is split into two numbered panels.** The block's heading wrapped to four lines on
  a phone (over 96 px), the kit took heading and body for two panels and left three badges in the block. Mount the
  heading and the body inside ONE wrapper; test that the block carries exactly one badge at both widths.
- **Look at the phone screenshots, not only the checks.** Every check of the first live proof was green while the
  phone shot showed three badges in the block and a year label wrapped letter by letter (a positioned label inside
  an `overflow-wrap:anywhere` block needs `white-space:nowrap`).
- **Piping a build to `head` kills it.** `python build.py | head -n 2` ends the script at its third print (SIGPIPE),
  before it writes its file; the preview then showed the previous document. Send the output to a log and read that.
- **A class name used twice counts twice.** A switch row and the bars it switches shared a class; the test that
  counted bars against the document was one over.
- **Publish the reader before the document.** The page that reads both versions of the document went live first,
  the engine's new document after it: no minute in which a page reads a document it does not know.
- **A stress gauge on a level that trends is graded on its pace.** The dollar index is graded on its thirteen-week
  change (5 / 8 / 12%); a rate that strains both ways (the four-week bill over or under the Fed's target) takes
  separate steps on each side, and its "furthest" is the distance from zero.
- **A banked spread whose feed ended is carried on only where the two sources agree.** BTP-Bund's daily history
  ended 1 October 2026; it is joined to Italy's yield less the Bundesbank's only because the two differ by 3.3 bp at
  the median over the 21 days they overlap - otherwise the record ends where its feed did and says so.
- **Month-by-month counts need the slow gauges carried.** Without carrying a quarterly gauge's last reading through
  the months its publisher takes, the newest months of a combined chart show a false calm (9 gauges instead of 23).

## Traps banked - ops 7269-7276, stand-in 1.8.0: holidays, a coin's finished day, and Massive off (2026-12-06)

- **A test that reads the fleet's switch passes in the sandbox and fails at the deploy gate.** The sandbox has no
  credentials, so `massive_standin.mode()` cannot read the switch and says "auto". The runner has them: since ops 7205
  the live switch says "first", and a collector test of the daily report that did not pin the mode got its "failing"
  ticker answered by the REAL warehouse (BBB is a real fund). The gate stops at the first failing engine, before any
  function is touched - and before the other engines' tests run. Pin the mode in every test of code that reads the
  switch (`patch.object(market, 'warehouse_mode', ...)`), and before a fleet push run ops 7276: every importer's own
  tests ON THE RUNNER, all at once.
- **A new test must not use `urllib.request.urlopen`.** The deployment suite runs every module in one process; another
  module's test can leave its own `urlopen` in place. The stand-in's tests use `urllib.request.build_opener().open(...)`.
  The suite also sorts tests by name inside a module: run the WHOLE suite after adding a test, not the file alone.
- **A source's "finished day" is not finished at midnight.** FMP fills a coin's daily row in after the day has ended:
  read twenty minutes after midnight UTC, the row of the day just over carried 29-56% of the dollars it carries a day
  later and a close 0.4% off (ops 7270, 7271). A bank that keeps "every day before today" keeps an unfinished day; an
  engine that prunes by the newest day's dollars drops good coins. The stand-in now hands a coin's row out only when
  its file was written 20 hours after the day ended and names the day it withheld. Measure a new source's settle hour
  before trusting its newest row: compare a row read early with the same row a day later.
- **A refusal code is a statement; engines generalise from it.** With Massive off, the stand-in refused what it does
  not hold as a closed account does (HTTP 403). The corporate actions engine reads a 403 on a session over a year old
  as the floor of the whole account's history and stops asking for every other ticker's older dividends (ops 6806).
  One unkept name is one name: HTTP 404. Before choosing an error for many engines, grep what each does with it.
- **Do not infer a holiday from a missing file.** The first draft answered "no session" when a later day's file
  existed. The banks WRITE DOWN the days without a session (polygon-full manifest "holidays", us-eod manifest
  "no_session"); only a recorded day, or a weekend, is answered as one.
- **A dead code path is not a dependency.** The census listed justhodl-liquidity-inflection for its `polygon_closes`
  function; its handler has routed only to the research store for months. Read the handler before counting an asker.
- **An op that reads thousands of objects one by one does not finish.** ops 7269's first run was still reading after
  19 minutes (5,636 tickers, two S3 reads each, 0.3 s a read from the runner). Sample a spread (240 names) and say so.
- **A later push does not disturb a running fleet deploy** when its subject carries [skip-deploy]; ops reports and
  staged ops can be pushed while the 70 minutes run.

## Traps banked - ops 7277-7285, the symbol search without Massive and a coin's finished day (2026-12-07)

- **Measure "can it still draw" in the browser, with the provider on and off.** Reading the chart's routes would have
  taken a day and guessed. A real browser opening 91 names as a search pick opens them (`window.jhGoSymbol`), once as
  the site is and once with every request to the proxy carrying the rehearsal proof, answered in ten minutes: the
  same names draw either way - and about 15,000 of the names the search lists open nothing at all.
- **Success is "the bars changed", not "the label changed".** A failed pick keeps the previous chart on screen
  ("No bars for X - keeping Y") and one path changes the active symbol without bars. Compare the first and last bar
  before and after, and read the toast.
- **A source's settle hour may not exist.** FMP finishes a coin's day about a day after it ends, at no fixed hour:
  at 22.8 hours the row was final on four days and provisional on three. Do not look for the hour by probing one
  night; the bucket's kept versions of a file are hundreds of readings at the hours its writers ran (ops 7281).
- **Put the figure you may have to change where no deploy is needed.** The stand-in's 20 hours was wrong within a
  day of shipping; the switch object carries the corrected 24 and every engine reads it within twenty minutes.
- **An op that rewrites a shared object must carry what it does not know.** ops 7278 and 7273 built the switch from
  scratch and would have dropped the directory's exception and the coin figure; they now copy those keys over.
- **An engine's manifest entry follows its source text.** Two lines added to an entry module's docstring changed
  engine-manifest.json; a deploy pushed without regenerating it stops at the gate.
- **An engine that serves a search must stay in "auto" until the provider ends when its other lanes read the
  provider's fields.** On "warehouse first" the directory would have lost an identifier comparison today, for nothing.
- **A first request after a 6 GB function's update takes half a minute** (27 s here, then 0.2 to 0.6 s): do not read
  it as a failure of the change.

## Traps banked - ops 7286-7290, two new banks: borrow cost and Taiwan revenue (2026-12-07)

- **A key outside `data/` that does not end .json or .html is closed already.** A bank whose source states no terms for
  showing its file goes there (`borrow-bank/`), with no change to the bucket policy; prove it by asking as a stranger.
- **Do not trust a checksum file because it sits beside the data.** All eighteen `.md5` files on the broker's FTP
  disagreed with the files they are named for. The file's own end line (its row count) is the integrity check.
- **Learn a stamp's time zone from the clock.** The file said 22:41; read as UTC it was five hours old, read as New York
  it was twenty minutes old - and the publisher rewrites it every quarter hour.
- **A "symbol" column can hold an identifier.** Bonds sit in the stock file under their identifier: keep only what has a
  ticker's shape, or the rule against stored identifiers is broken by the one column that looked safe.
- **A publisher that has had enough answers 200 with a page.** An empty answer for an OLD month must be an error to ask
  again, never "nothing was filed"; and after a few in a row, stop. The first fill took three runs, not one.
- **A table's "date" may be the day the table was made.** 出表日期 is the same on every row: it is not when a company
  filed. If a filing day matters, record the day the bank first saw the row.
- **Validate a hand-written list against the source on every run.** The 54 hardware-chain codes are each checked
  against the name the exchange files them under; a wrong code is left out and reported, never read as another company.
- **An op's own reporting line can fail an apply.** ops 7289 applied everything and then stopped on a field it had
  renamed an hour before. After renaming a field, grep the ops that print it; and when an apply op fails late, read
  what it did before deciding anything - here the re-runnable read (7290) finished the checks.
- **A test fixture's generated tickers can collide with the hand-written ones** (GME is a three-letter product).

## Traps banked - ops 7291-7293, two pages to view the new banks (2026-12-07)

- **A test that reads the real clock is a fuse.** `tests/worker-massive-standin.test.js` asked for "the last 5 days" against
  bars dated 1 December; at midnight UTC on the 7th the window left them and the site's pipeline failed three times
  (02:21, 02:33, 04:33 UTC) before anyone pushed a page. Hold the clock in any test whose code counts back from today.
  And look at `gh run list --workflow pages.yml` before building a page: a red pipeline blocks every site change.
- **The deploy recolours.** `scripts/reskin_site.py` turns every saturated cool colour amber and every red a calm red.
  Write charts in the site's own accent (#f0b429) and red (#e07a6a) so the tests pin what ships, and never name a hue
  in a caption ("blue is growth" was false on the live page).
- **The deploy re-stamps script addresses.** A live proof that waits for `?v=20261207b` in the served page waits for ever:
  know the new page by a piece of its markup or CSS.
- **`scripts/build_page_data_contracts.py` must run under Python 3.12.** Under 3.13 it stops with "Internal family source
  review drift" for an engine nobody touched (`ast.dump` differs between versions).
- **A grid column with a fixed minimum is wider than a phone.** `minmax(420px,1fr)` put the page 42 px past a 390 px
  screen; `minmax(min(420px,100%),1fr)` does not. The proof's "px over" figure caught it; the screenshot confirmed it.
- **A new page goes live after its document.** Engine deploy, first light, then the page's commit: the page never
  shows "could not be read" to its owner.
- **An unpublished bank needs a published reading to be seen.** A page cannot open a closed folder: a small desk engine
  cuts an excerpt for it (here 446 of 19,212 names), and the whole table stays where it was.

## Traps banked - ops 7294-7297, the two banks in the engines and a chart button each (2026-12-07)
- `aws/shared/borrow_read.py` is the ONE reader of the closed borrow table: an engine publishes the reading for the rows on its own boards only (`excerpt()` refuses more than 800 tickers); only justhodl-borrow-bank and justhodl-borrow-desk name `borrow-bank/` keys (a deployment test holds it). `aws/shared/taiwan_read.py` reads `data/taiwan-revenue.json`; `roles()` sums the whole month's group figures, never companies' newest rows (a company that already filed the next month is on another month). ops 7296 is APPLY ONCE (it runs justhodl-fails-to-deliver): never re-run; ops 7295 and 7297 are the re-runnable ones. Traps: a handler that asks the clock needs its test table dated against today, not a fixed day; the desk page writes tile labels and table headings in capitals (compare without regard to case); the chart's bar folds away when the pointer leaves it - move the pointer to the top before EACH click or the second click times out; fourteen columns ran off the right edge at 1440 px - LOOK at the screenshot of the board the change is about; `tests/test_offline_pages.py` fails in the sandbox on the committed tree too (forbidden subprocess), not a regression; another lane's hardened research engines (asia-leads, boom-stage, squeeze-pretrigger, microcap-float-squeeze) are not edited - build beside.

## Traps banked - ops 7298-7306, the four research engines take the banks; Taiwan export orders repaired (2026-12-07)
- **An engine whose own `tests/run_tests.py` is held byte for byte by a preservation record cannot take a comment line to
  select it for a deploy** (microcap-float-squeeze: two records; squeeze-pretrigger: its own). Deploy such engines BY NAME:
  `gh workflow run deploy-lambdas.yml --ref main -f function="a b c"` (a space-separated list works; the dispatch
  ignores `[skip-deploy]`). Their new tests go in `tests/deployment/` (run before every engine deploy), not in the engine's file.
- **A preservation record that pins files other lanes later change turns the engine's gate red and nobody notices**:
  squeeze-pretrigger could not be deployed from 2026-11-20 to 2026-12-07. Record each later change exactly beside the
  reviewed ones (`later_edits`, `schedule_changes`); do NOT append to `edits` - the site's own preservation chain
  (`tests/helpers/squeeze-research-preservation.cjs`) reads `edits` after peeling its newer layers and breaks.
- **Re-serialise a pinned JSON record only after proving the round trip is byte for byte** (indent, escaping, CRLF: the
  microcap delta is CRLF with `ensure_ascii=True`). Otherwise patch it textually.
- **A strict-evidence engine takes a closed source as CONTEXT, never as evidence**: a labelled block with its own flags
  (`original_retained_under_public_sources: False`), the withheld fields left `None`, nothing captured into the public
  `sources/` folder, the reader looked up with `globals().get(...)` so the isolated test namespace runs without it.
- **A hardened engine that keeps every input whole takes the PUBLISHED excerpt of a closed bank** (squeeze-pretrigger
  reads `data/borrow-desk.json`), never the closed table.
- **`x >= floor` is False for NaN**: a banding function falls through to its lowest band. Clean a provider's row to
  finite numbers before banding it.
- **Taiwan's ministry statistics host refuses cloud addresses (403 from its site shield) under any honest client**; the
  open-data platform's copy answers but lags by months (2026-07 on 2026-12-07); the national statistics database's
  export-orders and production tables stop at 2021-07. A repaired feed that is old must SAY it is old (`stale`,
  `months_behind`, the door) and its readers must carry that along.
- **The microcap float squeeze engine runs from the evening tick (about 22:00 UTC); its own rule is DISABLED by design.**

## Traps banked - ops 7307-7312, the China money and credit bank (2026-12-07)
- **Probe the publisher's own site with an honest client before reaching for a mirror or an edge.** The People's Bank's
  statistics pages answer `JustHodl-research/1.0` from the runner AND from Lambda; DBnomics' copies of the same series
  were months stale (check `indexed_at` and the last period, not just that a series exists).
- **A government table's address changes at every update**: keep the way to find it (root -> year -> section -> label),
  never the address. Its English pages can lag the national-language ones by a year.
- **Have a probe op hand back the real pages REDUCED to rows and cells** (FILE blocks, gzip + base64, like SHOT blocks):
  the parser's tests then stand on the publisher's real shapes without the sandbox ever reaching the site.
- **An "of which" table does not add up to its total.** A check that expects components to sum to the total fails on
  honest data; check "most of it and never more than it".
- **When a publisher changes a definition, look for its own restated base in the same table's notes** (narrow money 2025:
  comparable 2024 balances and growth sit in a second block under the note) before computing growth across the break.
- **Read only the first block of a table with several**: older years append blocks with other meanings (shares, restated
  months) under the same month labels.
- **A local browser IS available in the sandbox** (python playwright with `/usr/bin/google-chrome`, `--no-sandbox`):
  serve the page, its script and a fixture from a temp dir and LOOK before pushing. It caught chart text drawn at 6 px
  (a fixed 1000-unit drawing squeezed into a half-width box) and end labels cut off at the edge.
- **Draw a chart as wide, in its own units, as its box on the screen** (pass the box's width; redraw on resize): text
  then stays the size it was written at on a desk and on a phone.
- **A re-run of a dry run that asks a publisher 67 times is not a routine check**: fix the op's text, note it, do not re-run.

## Traps banked - ops 7313-7315, the China repair: readers of a hardened document (2026-12-07)
- **A search for "the first number under a matching name" will find a kept older calculation.** A hardened document
  keeps its pre-hardening output inside itself (`legacy_calculation`); global tide's depth search landed there and
  showed a year-old M2 as today's and a three-month change as an exchange rate. Read a named field of a document,
  never the first match of a name; when a document gains a nested copy of itself, grep its readers for searches.
- **Before repairing a source, read what each READER holds today** (one read-only op over the readers' own documents):
  the faults worth fixing were in two readers, not in the engine the item named.
- **Do not name a context read `context` inside a Lambda entry function**: the store's `_run(module, event, context,
  ...)` hands the Lambda's own `context` to a later call. (The Asia store's same-named read is harmless only because
  nothing after it uses the Lambda's.) A deployment test now holds the China store to it.
- **A store pinned byte-for-byte to its predecessors takes a new layer by peeling, not by loosening**: the two
  comparisons take off exactly the declared addition (after asserting it is exactly that), then compare the rest whole,
  the retained plan included.
- **A hardened store imported from the repository tree does not see `aws/shared`** (an older op and a deployment test
  import it with only its own folder on the path): import the shared module with the same fallback the store's
  `compiler_hashes()` already uses.
- **A missing leg is repaired in the reader, with the provider's figure still first**: the new source takes the leg only
  when the old one is empty, a stale month is shown beside the pair and never used for it.
- **Switching a withheld verdict back on is not part of a data repair.** Show what the older rule would read on the new
  figures (here NEUTRAL) and ask.

## Traps banked - ops 7316-7319, rents and housing: the terms came first (2026-12-07)
- **Read the data page AND the site's terms of use.** A research page can say "free for public use" while the terms of
  use forbid every automated means of access: free to show is not free for an engine to fetch. And a publisher can
  change its mind: Redfin's download hub now says non-commercial only. Read today's page, not last year's memory.
- **When a named source is closed, look at what the system already holds.** FRED carries Realtor.com's listing series
  and Zillow's home value index by its own agreements; the series store already had them. A new provider was not needed.
- **Carry a publisher's credit and link inside the reading**, so every page and engine that shows the figures shows them.
- **Count the observations against the calendar.** 549 monthly observations over 550 months means a hole (the price
  index has no October 2025). Decide what a change measured from the hole is, mark it, and say so in the headline.
- **Check a published change against its own index before using it.** The bureau prints its research rent indexes'
  4-quarter change as a log change: at 12% it is 0.8 points away from the plain percent change.
- **An .xlsx is a zip of XML**: `zipfile` + `ElementTree` reads it with no library; cap the unpacked size first.
- **A weekly series next to monthly ones** ends later: let it carry the rows on to the current month and say the last
  rows may hold nothing else, rather than showing a tile and a chart that disagree.
- **End labels for several series go in one margin column, each with its series' dot**: a line that stops early no
  longer collides with the others' labels.
- **`git pull --rebase` refuses a dirty tree** (a regenerated engine list is enough): use `--autostash`, and read the
  push's answer before running an op that needs the pushed code.


### Traps banked - ops 7321-7329 (the Korea chip pair and the Korea trade bank, 2026-12-07)

- **A pair with ONE source is empty whenever that source is.** Boom stage's Korea chip pair read only a figure a
  regular expression picks out of news headlines for the current month; it found nothing and nobody knew. Before
  trusting a row, read where its legs come from and how often that source has held a figure.
- **Look for the ministry's own release before a key or a news feed.** Korea's trade ministry posts each month's
  exports by product on the 1st on its press board, licensed for free use with the source named, and answers an
  honest client. The licence is on the board's page: read it there.
- **A government release comes in several shapes; read them all the same way.** Some months the article page carries
  the body, others only a `.hwpx` (a zip of XML) or a binary `.hwp` (a compound file: FAT, mini stream, directory
  tree, raw-deflate sections, paragraph-text records with eight-unit control characters). All three become "lines by
  cell" and one reader of figures serves them. Hold the attachment readers against a month whose page has the body.
- **A part can be taken for the whole.** "Semiconductor exports ... system semiconductors 45.4억 달러 (+59.5%)" gave
  4.5bn for a 100bn month. Refuse a figure outside the band the product has ever been in, and never let a sentence
  match cross a sentence end.
- **A table cell may drop its brackets** ("1,153 +94"): pair a bare number with a signed number too.
- **A site that answered a hundred requests in half an hour then dropped every connection.** Pace a bank at a request
  every two seconds, retry a dropped connection once, read a backlog ten a day from a kept list, and stop probing
  when the site stops answering.
- **Text handed back in a report is public.** Stripping "title + name" on one line does not strip a document whose
  title and name sit in separate table cells: cut a release at its press-office block instead, and take a handed-back
  blob out of the report if it kept more than it should.
- **Boom stage keeps one record a day** (`boom_history`: "This research date already exists"): it is never run by
  hand; a change shows at its own 14:07 UTC run.
- **A version pinned as a string in another lane's test** (`VERSION = "1.9.0"`) fails the deploy gate when the engine
  moves on: accept the versions that leave that lane's pair as it was.

## Traps banked - ops 7331-7334 (fundamentals history from the SEC facts the warehouse keeps, 2026-12-07)

- **The depth was already paid for in storage.** 10.6 GB of company-facts documents sat in `data/xbrl-raw/` while
  the paid source gave five years. Before buying or fetching history, list what the warehouse holds and how far
  back it goes.
- **`fy` and `fp` on a fact describe the FILING, not the fact.** A 10-K for 2023 stamps its 2022 and 2021
  comparatives `fy 2023, FY`. Periods are told by their dates; the fiscal year's NAME is taken from the filing in
  which that year is the newest one (the first filing of it), and the usual shift from the calendar year is taken by
  majority over the company's filings.
- **A fiscal year is named for the calendar year ten days before it ends,** then shifted the company's own way: a year
  ending 2 January and the one ending 31 December the same calendar year are different fiscal years.
- **A fourth quarter is not filed, and cash flow is filed only for the year so far.** Work a quarter out from what
  had been filed BY THAT DAY (the year first filed less nine months as then known), mark it, and work a weighted
  share count out by days, not by subtraction.
- **A restated share count is not a split unless earnings per share moved the other way** (or it was restated in four
  periods at a usual ratio). One period restated to a seventeenth was a correction. And earnings per share restated
  alone are restated for other reasons: they may back a split, never make one.
- **A split falls between two filings, not on a day:** the last filing with the old count and the first with the new.
  Every figure filed before the second is on the old shares - including the nine months subtracted from a year filed
  after the split, which must be put on one footing first.
- **Revenue: the largest tag reporting the year,** not the first in a list - a total is larger than its parts, and
  companies move between tags (Apple: three in twenty years). Say in the document which tag served which years.
- **Let the data name the missing tags.** For each line, list the company's own tags that hold a figure for a year
  where the builder found none (ops 7332, section 4): ten revenue tags came from that list, and pro-forma and cost
  tags that merely match a pattern were left out by reading it.
- **The paid source holds some years as first filed and some as restated.** A score against it must take the nearer
  of the two, and leave out a line it defines differently (it counts leases as debt).
- **The test fixture is the real thing, cut down:** an op hands back real documents reduced to the tags read, with
  the filing and registration numbers left behind, and checks the cut-down document builds the same history.
- **A whole-store pass fit in one run** (5,900 documents, 600 s at 3,008 MB): reading is the cost (10.6 GB), not
  building (about 0.03 s a company). Size the budget from a timed sample before assuming several runs.
- **`?t=` is taken.** Every proof op opens a page with `?t=<milliseconds>` to get past the cache. A page that reads
  `?t=` as its subject opened "company 1796667506379" on the live site while passing every local test. A page's
  subject goes in a named parameter (`?ticker=`), and a long number is never a subject. The local look must use the
  address the proof op will use.
- **Egress:** a dry run of a whole 10 GB store from the runner would have cost about a dollar of transfer; a spread
  of every eighteenth document told the same story for a few cents.

## Traps banked - ops 7335-7342 (the own statements door, 2026-12-07)

- **A mapping does not belong in a module the fleet carries.** `aws/shared/*.py` is bundled into every zip: a rule
  that will be tuned (which filed line is which paid column) placed in a module 230 engines import means 230
  redeploys a tuning. Put the rule in the BANK (it writes the finished rows) and give the fleet a reader that only
  slices. `sec_statement_rows.py` (bank only) / `sec_statements.py` (fleet) is the pattern.
- **Judge a mapping with a read-only op before the bank is rebuilt with it.** ops 7337 applies the repository's mapping
  to the documents the bank already holds and scores every column beside the paid one; section 4b tries each formula
  a column could mean. Three runs settled EBIT, total debt, operating income and the non-current totals without one
  hand run of the engine.
- **The paid source's columns are conventions, not filings.** EBIT there is profit before tax plus interest expense,
  not operating profit; total debt counts leases for half the companies; the us-gaap tag `NoncurrentAssets` is a
  note about where long-lived assets sit, not the balance-sheet subtotal (total assets less current assets is).
  Never pin a test to "what the paid source says" from a masked report - a 12-digit figure prints as `<account>`.
- **`fy`-labelled freshness is not the bank's clock.** A company's document is rewritten only when it files, so a
  reader holds freshness to the bank's `_heartbeat.json`, and "is this company behind?" to the newest period's age.
- **A question must not leave an answer behind.** `fmp_bank._LAST` is what the door's freshness guard reads: a probe
  (`own_has`) or a miss in a first rung must put `_LAST` back, or the next rung's answer is judged by the wrong key.
- **Inside a bank the stand-in never answers** (`fmp_bank.OWN_NEVER_IN`): the banks that file the paid source's
  statements would otherwise store our rows as the provider's.
- **GitHub Actions outage, 19:21-19:50 UTC 12-07**: runs sat `queued`, one showed `startup_failure` "workflow file
  issue" with an unchanged workflow file, pushes produced no runs for minutes. Two runs stayed `queued` for good
  and can be neither cancelled nor force-cancelled. Dispatch again once new runs start; do not edit the workflow.
- **run-ops-direct keeps ONE pending run.** Dispatching two ops while one runs cancels the older pending one.
  Wait for a run to start before dispatching the next.
- **An ops check that formats a number must format it as the page does** (ops 7293: 4406.9 is "4,407%" on the page;
  `%d` cut it to 4406 and the check failed on its own arithmetic).

### Trap banked - ops 7305 (2026-12-07 23:55 UTC)
- A check that a published document names no key of a closed folder must look for the KEY shape (the folder with a slash, e.g. `borrow-bank/`), not the bare word: the shared reader's source block names the bank ENGINE (`justhodl-borrow-bank`) on purpose and a bare-word match fails on it. List the fields where the word stands (field names only) so the next reader can judge.
