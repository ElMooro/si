"""ops 19208 - READ-ONLY daily health status (scheduled daily health run, 2026-12-29, a Tuesday 11 UTC, day 29 of December).

The last health run was ops 19104 (Monday Dec 28, issue #225): governor 1.9.0, enforce, stage NORMAL since Khalid's 20:11 Dec 25 restore,
December MTD $301.60 on day 28 (+$6.14), governor projection $357.33, Budgets forecast $346.37 against the $400 cap, brake line $318.49
(freeze $333.49), baseline $13.84/day; CAP holds (six): event-coordinator, miss-calibrator, ofrapi, google-trends-agent, ecb-data-daily-updater,
tv-bars (#195); no ANOM / FUSE holds; anomaly record {tv-bars: 3, openbb-websocket-handler: 2, symdir: 1}; meter top symdir $45.37 of the $50
engine cap (29,421 invocations in 36 h, peak hour 3,598); storage day 2026-12-27 (Dec 26: 1,556.17 GB / 14.59 M objects, +55,260, level none);
S3 line Dec 26 $9.99; 1,339 / 251 / 190 / 23 fresh / stale / dead / missing of 1,803 (919 engines); 107 silent engines (Monday reading);
DLQ 5,733 (+55); all ten alarms OK.

What GitHub already says about the window Dec 28 11:13 - Dec 29 11:13 UTC (read before this op was written):
  - no new governor issue (open: #195 tv-bars CAP, #138 carried); governor-alerts three green runs.
  - deploy-lambdas 4 runs: 2 green, 2 RED AT HEAD - 09:52 Dec 29 ea873714 (target justhodl-opportunity-calibrator: its config.json now names
    the live daily rule, the fix #225 asked for) and 09:54 Dec 29 67a21822 (target justhodl-port-cargo: ten quota-throttle waits) - both at the
    PREFLIGHT step, both the same cause: tests/deployment/test_cadence_floor.py refuses three GitHub workflows added by the overnight build threads
    that fire more than once a day (brain-reader.yml 4 cron lines, code-ai-loop.yml '41 */4 * * *' = 6, khalid-indicators.yml 3 lines) and are
    not in config/cadence-floor.json exempt_workflows (market-ai.yml, watch-barometers.yml, code-ai.yml are, with the "once a day in effect"
    reason). Nothing on AWS changed for a preflight failure: main is ahead of the account for both functions until the gate is green.
    This op reads the two functions' LastModified to say exactly what runs.
  - pages 88 runs: 43 green, 44 cancelled (concurrency, the overnight build threads' pushes), 1 red (20:35 Dec 28 44d04da4, frontend/worker
    behavioural tests; green behind), green at head (04:00 Dec 29, 864a6a3d); direct lane 88 runs, 70 green, 17 red (the build threads' own ops
    failing their own checks, 16:05 Dec 28 - 02:38 Dec 29), green at head (09:51 Dec 29); serial run-ops 6 runs, 1 red (16:32 Dec 28); deploy-workers 9 green.
  - STATE.md (20:26 Dec 28) says next free 19206; the highest STAGED number is 19207; this op takes 19208.

This run reads, and changes nothing:
  A. justhodl-spend-governor {"action":"status"}: version, mode, stage, cap, budget actual/forecast, thresholds, held / capped / anomaly lists,
     fuse, cadence, storage record, service spend; plus {"action":"storage_selftest"} and {"action":"s3_watch"} (both record nothing, hold nothing).
  B. {"action":"caps"}: the meter's month-to-date top engines against the $50 per-engine cap.
  C. governor event records since the Dec 28 run (spend-governor/events/20261228..20261229), the relay marker, the backstop records, the
     guard / runaway / logs alarm states now; tv-bars / symdir invocations by hour from CloudWatch; the two functions whose pushes the gate
     refused this morning (GetFunctionConfiguration LastModified - what runs on AWS is the pre-push code).
  D. output freshness from engine-manifest.json against the live bucket (HEAD only): tiers, silent engines, dead outputs;
     engines in config/retired-engines.json are tagged [RETIRED] on the DEAD list; the watched keys of #225 (te-feed, edge-discovery,
     stoxx_V2TX, early-warning bankruptcies, market-interpreter) are read by name.
  E. the fleet-error-monitor's last record (data/_fleet-monitor.json) and the FMP walker / bank manifests' hold flags.

Held engines (CAP / ANOM) are listed, never invoked. Nothing is released, retimed, written or deleted.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import concurrent.futures as cf
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
LIVE = "justhodl-dashboard-live"
PRIVATE = "justhodl-ops-private-857687956942"
GOVERNOR = "justhodl-spend-governor"
EVENTS_PREFIX = "spend-governor/events/"
RELAY_MARKER = "spend-governor/alerts/github-issues.json"
LAST_RUN = "20261228T111300"           # ops 19104 ran 2026-12-28 ~11:20 UTC
EVENT_DAYS = ("20261228", "20261229")
GATE_BLOCKED = {   # function -> the push the cadence-floor gate refused (preflight; nothing on AWS changed)
    "justhodl-opportunity-calibrator": "2026-12-29T09:52:00",    # ea873714 (config.json names the live daily rule); ops 18423 bridged its code 10:25:56 Dec 28
    "justhodl-port-cargo": "2026-12-29T09:54:00",                # 67a21822 (ten quota-throttle waits instead of four)
}
EDGE_KEYS = ("data/edge-discovery-graduated.json", "data/edge-discovery.json", "data/te-feed.json", "data/warm/blackswan/stoxx_V2TX.json",
             "data/early-warning/bankruptcies.json", "data/sec-cik-ticker-map.json", "data/provider-fund-flow-research.json")
BACKSTOP_KEYS = ("spend-governor/backstop.json", "spend-governor/backstop-flow.json")
FRESH_H, DEAD_H, TWO_SLOTS_H = 30.0, 168.0, 54.0
EXPECTED_CAP = ["ecb-data-daily-updater", "google-trends-agent", "justhodl-event-coordinator", "justhodl-miss-calibrator", "justhodl-tv-bars", "ofrapi"]
FMP_MANIFESTS = ("data/warm/fmp/manifest.json", "data/warm/fmp-bank/manifest.json")
MONITOR_KEY = "data/_fleet-monitor.json"
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def tier(age_h):
    if age_h is None:
        return "MISSING"
    if age_h < FRESH_H:
        return "FRESH"
    if age_h < DEAD_H:
        return "STALE"
    return "DEAD"


def missed_two_slots(ages):
    a = [x for x in ages if x is not None]
    return bool(a) and all(TWO_SLOTS_H <= x < DEAD_H for x in a)


def selftest():
    assert tier(None) == "MISSING" and tier(1) == "FRESH" and tier(40) == "STALE" and tier(200) == "DEAD"
    assert missed_two_slots([60, 100]) and not missed_two_slots([10, 100]) and not missed_two_slots([None]) and not missed_two_slots([60, 200])
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-spend-governor" in redact("fn justhodl-spend-governor ok")
    assert redact("x=" + "A1" * 20).endswith("***")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=180, max_pool_connections=48)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    facts = {}

    def gov(payload, tries=6):
        for attempt in range(tries):   # reserved concurrency 1: a running tick answers TooManyRequests
            try:
                resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
                body = json.loads(resp["Payload"].read() or b"{}")
                if resp.get("FunctionError"):
                    return {"error": redact(json.dumps(body))[:600]}
                return body
            except lam.exceptions.TooManyRequestsException:
                time.sleep(30)
        return {"error": "governor busy after %d attempts" % tries}

    def head(key, bucket=LIVE):
        try:
            h = s3.head_object(Bucket=bucket, Key=key)
            return key, (now - h["LastModified"]).total_seconds() / 3600, h["ContentLength"]
        except Exception:  # noqa: BLE001 - a missing object is a finding, not a crash
            return key, None, None

    def get_json(key, bucket=LIVE):
        obj = s3.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read() or b"{}"), (now - obj["LastModified"]).total_seconds() / 3600

    with report("ops_19208_daily_health_status") as r:
        r.heading("ops 19208 - daily health status %s (governor status + caps + s3_watch + events since ops 19104, the two gate-refused pushes' functions, "
                  "output freshness, fleet-error-monitor, FMP hold; Tuesday, day 29 of December; read-only)" % now.date())

        r.section("A. governor status")
        st = gov({"action": "status"})
        if "error" in st:
            r.fail("status invoke failed: %s" % str(st["error"])[:600])
            sys.exit(1)
        th = st.get("thresholds") or {}
        facts.update(version=st.get("version"), mode=st.get("mode"), stage=st.get("stage"), stage_since=st.get("stage_since"),
                     cap=st.get("cap"), budget_actual=st.get("budget_actual"), budget_forecast=st.get("budget_forecast"),
                     mtd=th.get("mtd"), projected_eom=th.get("projected_eom"), baseline_usd_day=th.get("baseline_usd_day"))
        r.log("version %s mode %s stage %s since %s" % (st.get("version"), st.get("mode"), st.get("stage"), st.get("stage_since")))
        r.log("cap $%s (%s) | budget limit $%s actual $%s forecast $%s" % (st.get("cap"), st.get("cap_source"), st.get("budget_limit"),
                                                                             st.get("budget_actual"), st.get("budget_forecast")))
        r.log("thresholds: %s" % json.dumps(th, sort_keys=True, default=str)[:900])
        r.log("held (stage/lever -> count): %s" % json.dumps(st.get("held") or {}, sort_keys=True))
        r.log("capped (CAP, manual release only): %s" % (st.get("capped") or "none"))
        r.log("anomaly held (ANOM): %s" % (st.get("anomaly_held") or "none"))
        r.log("fuse: %s" % json.dumps(st.get("fuse") or {}, default=str)[:600])
        r.log("suppress_until: %s | last tick: %s" % (st.get("suppress_until"), json.dumps(st.get("last") or {}, default=str)[:700]))
        r.log("cadence sentinel: %s | fixed entries: %s" % (json.dumps(st.get("cadence") or {}, default=str)[:500], st.get("cadence_fixed")))
        r.log("anomalies: %s" % json.dumps(st.get("anomalies") or {}, default=str)[:900])
        r.log("meter: %s" % json.dumps(st.get("meter") or {}, default=str)[:700])
        if st.get("logs") is not None:
            r.log("logs record (v1.8.0 logs fuse): %s" % redact(json.dumps(st.get("logs"), default=str))[:600])
        if st.get("would_act_on"):
            r.log("would_act_on: %s" % json.dumps(st.get("would_act_on"), default=str)[:400])
        if st.get("freshness"):
            r.log("governor freshness: %s" % json.dumps(st.get("freshness"), default=str)[:900])
        if st.get("trigger_breaches") or st.get("breaches"):
            r.log("trigger breaches: %s" % json.dumps(st.get("trigger_breaches") or st.get("breaches"), default=str)[:600])
        sto = st.get("storage") or {}
        r.log("storage: day %s | versioning %s | warn_days %s | trip_days %s" % (sto.get("day"), sto.get("versioning"),
                                                                                  sto.get("warn_days"), sto.get("trip_days")))
        r.log("storage last assessment: %s" % json.dumps(sto.get("last") or {}, default=str)[:900])
        extra = {k: v for k, v in sto.items() if k not in ("day", "versioning", "warn_days", "trip_days", "last", "s3_usd", "svc_usd", "days")}
        if extra:
            r.log("storage record, other fields (writer attribution / s3_live if present): %s" % redact(json.dumps(extra, default=str))[:900])
        if sto.get("warn_days") or sto.get("trip_days"):
            r.warn("storage fuse warn_days %s / trip_days %s - a second warn becomes a trip (the guard names the writer; at the Dec 28 run warn_days was [] and Dec 26 read level none)" % (sto.get("warn_days"), sto.get("trip_days")))
        if (sto.get("last") or {}).get("level") in ("warn", "trip"):
            r.warn("storage last assessment level %s: %s" % ((sto.get("last") or {}).get("level"), (sto.get("last") or {}).get("reason")))
        s3_usd = sto.get("s3_usd") or {}
        recent = [(d, float(v)) for d, v in sorted(s3_usd.items())[-10:] if isinstance(v, (int, float))]
        if recent:
            r.log("S3 line, last %d days: %s  (at the Dec 28 run: Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99)" % (len(recent), ", ".join("%s $%.2f" % kv for kv in recent)))
            facts["s3_usd_recent"] = "; ".join("%s %.2f" % kv for kv in recent[-5:])
            for d, v in recent:
                if d >= "2026-12-21" and v >= 6.0:
                    r.warn("S3 line $%.2f on %s - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99); lifecycle / archive are Khalid's call" % (v, d))
        svc = sto.get("svc_usd") or {}
        for day in sorted(svc)[-5:]:
            rows = svc[day] if isinstance(svc[day], dict) else {}
            top = sorted(((k, float(v)) for k, v in rows.items() if isinstance(v, (int, float))), key=lambda kv: -kv[1])[:6]
            r.log("service spend %s: total $%.2f | %s" % (day, sum(float(v) for v in rows.values() if isinstance(v, (int, float))),
                                                          ", ".join("%s $%.2f" % (k[:30], v) for k, v in top)))
        facts.update(capped=len(st.get("capped") or []), anomaly_held=len(st.get("anomaly_held") or []), storage_day=sto.get("day"),
                     versioning=sto.get("versioning"), storage_last_gb=(sto.get("last") or {}).get("gb"),
                     storage_last_level=(sto.get("last") or {}).get("level"), held_total=sum(int(v) for v in (st.get("held") or {}).values()))
        if st.get("stage") != "NORMAL":
            r.warn("stage %s (NORMAL since the 20:11 Dec 25 restore through the Dec 28 run) - under v1.9.0 a BRAKE step pauses a pause_order.json group until the 1st or {action: restore}; the restore is Khalid's call" % st.get("stage"))
        if str(sto.get("day") or "") < "2026-12-28":
            r.warn("storage fuse has not assessed a day past %s (it should read 2026-12-28 by a Dec 29 11 UTC run; it read 2026-12-27 at the Dec 28 run; one day late is the known candidate, not a fault)" % sto.get("day"))
        if st.get("version") != "1.9.0":
            r.warn("governor version %s - 1.9.0 (shipped 2026-12-25 16:53, docs/ops/SPEND_GOVERNOR.md) expected; another version means a deploy this run did not know about" % st.get("version"))
        if st.get("cap") not in (400, 400.0):
            r.warn("cap reads $%s - $400 expected since 2026-12-25 (Budget JustHodl-Monthly-Hard-Cap-400 + cap_overrides[2026-12]); the budget amount is Khalid's to change" % st.get("cap"))
        if st.get("anomaly_held"):
            r.warn("ANOM holds present (6 h cooldown each; a third hold in a month becomes CAP): %s" % st.get("anomaly_held"))
        capped_now = sorted(st.get("capped") or [])
        if capped_now != EXPECTED_CAP:
            r.warn("CAP list differs from the six of the Dec 28 run %s: %s - a missing name means Khalid released it (#219 restore, include_fuse); a new name is a new CAP (fuse, third anomaly hold, trigger breach or operator hold) - manual release only, Khalid's call" % (EXPECTED_CAP, capped_now))
        holds = ((st.get("anomalies") or {}).get("holds") or {}) if isinstance(st.get("anomalies"), dict) else {}
        facts["anomaly_holds_month"] = json.dumps(holds, default=str)[:300]
        for fn, v in holds.items():
            if isinstance(v, (int, float)) and v >= 2:
                r.warn("%s has %d anomaly holds this month - the third becomes a CAP (manual release only)" % (fn, int(v)))
        sst = gov({"action": "storage_selftest"}, tries=3)
        if "error" in sst:
            r.warn("storage_selftest: %s" % str(sst["error"])[:300])
        else:
            live = sst.get("live") or {}
            r.log("storage_selftest ok %s | scenarios %s | live versioning %s | live error %s" % (
                sst.get("ok"), json.dumps(sst.get("scenarios")), live.get("versioning"), live.get("error")))
            r.log("storage_selftest live days: %s" % json.dumps(live.get("days") or {}, sort_keys=True)[:700])
            facts["storage_live_partial_days"] = ",".join(sorted(live.get("partial") or {})) or "none"
            if live.get("partial"):
                r.warn("storage_selftest: %d of the last days read as partial (%s)" % (
                    len(live["partial"]), "; ".join("%s: %s" % (d, v) for d, v in sorted(live["partial"].items()))[:500]))

        sw = gov({"action": "s3_watch", "hours": 1}, tries=3)
        if "error" in sw:
            r.warn("s3_watch: %s" % str(sw["error"])[:300])
        else:
            r.log("s3_watch (last hour of the bucket access log, priced per writer; holds nothing): %s" % redact(json.dumps(sw, default=str))[:1400])
            tops = sw.get("top") or sw.get("writers") or sw.get("by_writer") or []
            if isinstance(tops, dict):
                tops = sorted(tops.items(), key=lambda kv: -(kv[1].get("usd", 0) if isinstance(kv[1], dict) else float(kv[1] or 0)))
            facts["s3_watch_top"] = json.dumps(tops[:4], default=str)[:300] if tops else "(no writer rows)"
            over = [t for t in (tops if isinstance(tops, list) else []) if isinstance(t, (list, tuple)) and len(t) > 1 and isinstance(t[1], dict) and float(t[1].get("usd") or 0) >= 2.5]
            if over:
                r.warn("s3_watch: writer(s) past half the $5/h line in the last hour: %s" % json.dumps(over, default=str)[:400])

        r.section("B. meter: month-to-date top engines against the $50 per-engine cap")
        caps = gov({"action": "caps"}, tries=3)
        if "error" in caps:
            r.warn("caps invoke failed: %s" % str(caps["error"])[:400])
        else:
            r.log("engine cap $%s/month | overrides %s | held %s" % (caps.get("cap_usd_month"), caps.get("overrides"), caps.get("held")))
            r.log("released: %s" % json.dumps(caps.get("released") or {}, default=str)[:900])
            top = caps.get("month_to_date_top") or []
            r.log("month-to-date top %d: %s" % (len(top), ", ".join("%s $%.2f" % (fn.replace("justhodl-", ""), v) for fn, v in top[:20])))
            facts["meter_top"] = "; ".join("%s $%.2f" % (fn.replace("justhodl-", ""), v) for fn, v in top[:6]) or "(none yet)"
            near = [(fn, v) for fn, v in top if v >= 25.0]
            if near:
                r.warn("engines past half the $50 cap this month: %s" % near)

        r.section("C. governor event records since ops 19104 (2026-12-28 11:13 UTC), the relay marker, backstop state, alarm states")
        try:
            kinds, newest, n, listing = Counter(), "", 0, []
            for day in EVENT_DAYS:
                pg = s3.get_paginator("list_objects_v2")
                for page in pg.paginate(Bucket=PRIVATE, Prefix=EVENTS_PREFIX + day):
                    for o in page.get("Contents") or []:
                        key = o["Key"]
                        stamp = key[len(EVENTS_PREFIX):].split("_")[0].split("/")[0]
                        if day == EVENT_DAYS[0] and stamp[:15] <= LAST_RUN[:15]:
                            continue
                        n += 1
                        newest = max(newest, key)
                        kind = re.sub(r"^\d{8}T\d{6}(\.\d+)?Z?[_-]?", "", key.rsplit("/", 1)[-1]).rsplit(".", 1)[0][:40]
                        kinds[kind] += 1
                        if "service" not in kind:
                            listing.append(key[len(EVENTS_PREFIX):])
            r.log("event records since the Dec 28 run: %d | kinds %s | newest %s" % (n, dict(kinds), newest or "-"))
            for k in listing[:40]:
                r.log("  %s" % k)
            facts["events_since_19104"] = n
            facts["event_kinds"] = json.dumps(dict(kinds))[:300]
            other = [k for k in kinds if "service" not in k]
            if other:
                r.warn("non-service records since the Dec 28 run: %s - governor-alerts relayed nothing in this window (no new governor issue); "
                       "anything here is new - read the listing above" % dict((k, kinds[k]) for k in other))
        except Exception as exc:  # noqa: BLE001
            r.warn("event listing failed: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))
        try:
            obj = s3.get_object(Bucket=PRIVATE, Key=RELAY_MARKER)
            marker = json.loads(obj["Body"].read() or b"{}")
            age = (now - obj["LastModified"]).total_seconds() / 3600
            keys_ = marker if isinstance(marker, dict) else {}
            r.log("relay marker %.1f h old: %d relayed keys | %s" % (age, len(keys_.get("relayed") or keys_.get("seen") or keys_) if isinstance(keys_, dict) else 0,
                                                                  redact(json.dumps({k: v for k, v in keys_.items() if not isinstance(v, (list, dict))}, default=str))[:400]))
            facts["relay_marker_age_h"] = round(age, 1)
        except Exception as exc:  # noqa: BLE001
            r.warn("relay marker unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        for key in BACKSTOP_KEYS:
            try:
                obj = s3.get_object(Bucket=PRIVATE, Key=key)
                rec = json.loads(obj["Body"].read() or b"{}")
                age = (now - obj["LastModified"]).total_seconds() / 3600
                flat = {k: v for k, v in rec.items() if not isinstance(v, (list, dict))} if isinstance(rec, dict) else {}
                r.log("%s %.1f h old: %s" % (key, age, redact(json.dumps(flat, default=str))[:700]))
                if key.endswith("backstop.json"):
                    facts["backstop_age_h"] = round(age, 1)
                    closed = [k for k, v in flat.items() if "clos" in k.lower() and v and str(v).lower() not in ("false", "none", "0")]
                    if closed:
                        r.warn("backstop record carries a closure flag: %s" % closed)
                    if age > 4:
                        r.warn("backstop record %.1f h old - the hourly engine (:37) and the GitHub workflow have both been quiet" % age)
            except Exception as exc:  # noqa: BLE001
                r.warn("%s unreadable: %s: %s" % (key, type(exc).__name__, redact(str(exc))[:160]))

        try:
            cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
            names = ["justhodl-guard-lambda-invocations-1h", "justhodl-guard-lambda-concurrency", "justhodl-runaway-invocations",
                     "justhodl-runaway-concurrency", "justhodl-runaway-duration", "justhodl-event-breaker-open",
                     "justhodl-s3-live-bucket-size", "justhodl-spend-governor-heartbeat", "justhodl-spend-governor-errors",
                     "justhodl-logs-ingestion-2gb-hour"]
            alarms = cw.describe_alarms(AlarmNames=names).get("MetricAlarms") or []
            for a in alarms:
                r.log("alarm %s: %s since %s" % (a["AlarmName"], a["StateValue"], a.get("StateUpdatedTimestamp")))
                if a["StateValue"] == "ALARM":
                    r.warn("alarm %s is in ALARM (since %s): %s" % (a["AlarmName"], a.get("StateUpdatedTimestamp"), (a.get("StateReason") or "")[:200]))
            facts["alarms_in_alarm"] = ",".join(a["AlarmName"] for a in alarms if a["StateValue"] == "ALARM") or "none"
            missing_alarms = sorted(set(names) - {a["AlarmName"] for a in alarms})
            if missing_alarms:
                r.warn("alarms not found: %s" % missing_alarms)
        except Exception as exc:  # noqa: BLE001
            r.warn("alarm read failed: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        r.section("C2. the two functions whose pushes the cadence-floor gate refused this morning (ea873714 09:52, 67a21822 09:54 Dec 29): what runs on AWS + tv-bars / symdir invocations by hour")
        try:
            landed, not_landed = [], []
            for fn, pushed in GATE_BLOCKED.items():
                try:
                    c = lam.get_function_configuration(FunctionName=fn)
                    lm = str(c.get("LastModified") or "")
                    r.log("%s: LastModified %s (gate refused a push at %s) | state %s | update %s | mem %s timeout %s | %s" % (
                        fn.replace("justhodl-", ""), lm, pushed, c.get("State"), c.get("LastUpdateStatus"), c.get("MemorySize"), c.get("Timeout"),
                        (c.get("Description") or "")[:60]))
                    (landed if lm[:19] >= pushed else not_landed).append(fn.replace("justhodl-", ""))
                except Exception as exc:  # noqa: BLE001
                    r.log("%s: %s" % (fn, type(exc).__name__))
                    not_landed.append(fn.replace("justhodl-", "") + "(unreadable)")
            facts["gate_blocked_landed_anyway"] = ",".join(landed) or "none"
            facts["gate_blocked_main_ahead"] = ",".join(not_landed) or "none"
            if not_landed:
                r.warn("main is ahead of AWS for %s - their pushes failed deploy-lambdas at preflight (test_cadence_floor: brain-reader.yml x4, "
                       "code-ai-loop.yml x6, khalid-indicators.yml x3 fire more than once a day and are not exempt in config/cadence-floor.json); "
                       "every engine push fails the same way until a build session exempts them with a reason or retimes them - Khalid's cadence rule, his call" % not_landed)
            if landed:
                r.log("updated after the refused push anyway (a targeted dispatch or a later green run): %s" % landed)
        except Exception as exc:  # noqa: BLE001
            r.warn("gate-blocked function check failed: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
        try:
            cw2 = boto3.client("cloudwatch", region_name=REGION, config=cfg)
            start = now.replace(minute=0, second=0, microsecond=0) - __import__("datetime").timedelta(hours=36)
            for fn in ("justhodl-tv-bars", "justhodl-symdir"):
                out = {}
                for metric in ("Invocations", "Errors", "Throttles"):
                    res = cw2.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                    StartTime=start, EndTime=now, Period=3600, Statistics=["Sum"])
                    for p in res.get("Datapoints") or []:
                        out.setdefault(p["Timestamp"].strftime("%m-%d %Hh"), {})[metric[0]] = int(p["Sum"])
                total_inv = sum(v.get("I", 0) for v in out.values())
                busy = sorted((k, v) for k, v in out.items() if v.get("I", 0) > 0)
                r.log("%s last 36 h: %d invocations in %d hours with any; %s" % (fn, total_inv, len(busy),
                      "; ".join("%s I%d E%d T%d" % (k, v.get("I", 0), v.get("E", 0), v.get("T", 0)) for k, v in busy[-24:]) or "no invocation"))
                facts[fn.replace("justhodl-", "") + "_inv_36h"] = total_inv
                if fn == "justhodl-tv-bars" and total_inv >= 100:
                    r.warn("tv-bars ran %d times in 36 h while under CAP - something invokes it past the governor; read the hours above" % total_inv)
                if fn == "justhodl-symdir" and any(v.get("I", 0) >= 3000 for v in out.values()):
                    r.warn("symdir had an hour with %d+ invocations - a storm hour like Dec 25 11h (10,097); it sat at $45.37 of the $50 engine cap yesterday" % 3000)
                if fn == "justhodl-symdir":
                    facts["symdir_peak_hour"] = max((v.get("I", 0) for v in out.values()), default=0)
        except Exception as exc:  # noqa: BLE001
            r.warn("CloudWatch invocation read failed: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        r.section("D. freshness of declared outputs (HEAD, bucket %s)" % LIVE)
        manifest = json.loads((ROOT / "engine-manifest.json").read_text(encoding="utf-8"))
        pairs = sorted({(e["engine"], k) for e in manifest["engines"] for k in (e.get("keys") or []) if isinstance(k, str) and k.startswith("data/")})
        keys = sorted({k for _, k in pairs})
        r.log("manifest %s (%s): %d engines with data/ keys of %d listed, %d declared data/ keys" % (
            manifest.get("generated_at"), manifest.get("schema_version"), len({e for e, _ in pairs}), len(manifest["engines"]), len(keys)))
        ages = {}
        with cf.ThreadPoolExecutor(max_workers=24) as ex:
            for key, age, _size in ex.map(head, keys):
                ages[key] = age
        tiers = Counter(tier(a) for a in ages.values())
        r.log("outputs by tier: %s (Mon Dec 28, ops 19104: fresh 1339, stale 251, dead 190, missing 23 of 1,803 with 919 engines; "
              "Sun Dec 27: 1331 / 260 / 187 / 23 of 1,801)" % dict(tiers))
        facts.update(outputs=len(keys), **{"out_" + k.lower(): v for k, v in tiers.items()})
        by_engine = {}
        for e, k in pairs:
            by_engine.setdefault(e, []).append(ages.get(k))
        held_names = set(st.get("capped") or []) | {(x[0] if isinstance(x, (list, tuple)) else x) for x in (st.get("anomaly_held") or []) if isinstance(x, (str, list, tuple))}
        two_slots = sorted(e for e, a in by_engine.items() if missed_two_slots(a))
        r.log("SILENT engines - ALL outputs 54 h - 7 d old (Mon Dec 28: 107 - the Monday-after-a-weekend reading, ~75 weekday-only market engines; Sun Dec 27: 41; Tue Dec 22 was ~45): %d" % len(two_slots))
        if len(two_slots) > 50:
            r.warn("%d engines silent two daily slots on a Tuesday morning (Mon Dec 28 read 107 because of the weekend; the weekday market engines wrote Monday evening if they ran) - check the list below for a daily engine that stopped" % len(two_slots))
        for e in sorted(two_slots, key=lambda e: -min(x for x in by_engine[e] if x is not None))[:80]:
            a = [x for x in by_engine[e] if x is not None]
            r.log("  %s%s: %d output(s) %.0f-%.0f h" % (e.replace("justhodl-", ""), " [HELD]" if e in held_names else "", len(a), min(a), max(a)))
        facts["engines_missed_two_slots"] = len(two_slots)
        fresh_engines = sorted(e for e, a in by_engine.items() if any(x is not None and x < FRESH_H for x in a))
        r.log("engines with at least one output < 30 h: %d of %d (Mon Dec 28: 739 of 919; Sun Dec 27: 735 of 919)" % (len(fresh_engines), len(by_engine)))
        facts["engines_fresh"] = len(fresh_engines)
        dead = sorted(((k, a) for k, a in ages.items() if a is not None and a >= DEAD_H), key=lambda kv: -kv[1])
        r.log("DEAD outputs (>= 7 d), oldest first, %d total (Dec 28: 190, 24 of them retired engines\' only; known: the seven market-interpreter "
              "data/interpretations/* (Anthropic 401 since Dec 13), sec-cik-ticker-map, option-flow-research, polygon-options-flow, "
              "provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, "
              "ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, "
              "risk-reward/calibration.json, equity-ftd, bond-crisis-analogs, bis/xru, sec-cik-ticker-map, edge-discovery-graduated (8 d), te-feed.json (key 401), stoxx_V2TX + early-warning bankruptcies main file (all three crossed Dec 28)):" % len(dead))
        retired = set()
        try:
            rj = json.loads((ROOT / "config" / "retired-engines.json").read_text(encoding="utf-8"))
            retired = set(rj.get("switched_off") or []) | set(rj.get("deleted") or [])
        except Exception as exc:  # noqa: BLE001
            r.warn("config/retired-engines.json unreadable: %s" % type(exc).__name__)
        owners = {}
        for e, k in pairs:
            owners.setdefault(k, set()).add(e)
        retired_dead = [k for k, _ in dead if owners.get(k) and owners[k] <= retired]
        r.log("of these, %d belong only to retired engines (config/retired-engines.json) and are expected to stay dead" % len(retired_dead))
        facts["dead_retired"] = len(retired_dead)
        for k, a in dead[:60]:
            r.log("  %s%s: %.0f h (%.1f d)" % (k, " [RETIRED]" if k in retired_dead else "", a, a / 24))
        newly_dead = [(k, a) for k, a in dead if DEAD_H <= a < DEAD_H + 1 * 24]
        r.log("outputs that crossed the 7-day line since the Dec 28 run (7-8 d old): %d" % len(newly_dead))
        for k, a in newly_dead:
            r.log("  %s: %.1f d" % (k, a / 24))
        facts["newly_dead"] = len(newly_dead)
        missing = sorted(k for k, a in ages.items() if a is None)
        r.log("MISSING declared outputs (%d): %s" % (len(missing), ", ".join(missing[:40])))
        for k in EDGE_KEYS:
            _k, a, size = head(k)
            r.log("watched: %s -> %s (%s bytes)" % (k, "missing" if a is None else "%.1f h / %.2f d" % (a, a / 24), size))
            facts["age_h_" + k.rsplit("/", 1)[-1].split(".")[0]] = None if a is None else round(a, 1)
        _k, a, _s = head("data/edge-discovery-graduated.json")
        if a is not None and a >= DEAD_H:
            r.warn("data/edge-discovery-graduated.json is %.1f d old - the Sunday 11:03 UTC edge-discovery run did not rewrite the graduated set (8.0 d yesterday, weekly engine, next attempt Sunday Jan 3; data/edge-discovery.json age above says whether the run itself wrote)" % (a / 24))

        r.section("E. fleet-error-monitor record + FMP walker / bank hold flags")
        try:
            mon, age = get_json(MONITOR_KEY)
            findings = mon.get("findings") or mon.get("alerts") or []
            r.log("%s %.1f h old: version %s | at %s | %d finding(s) (Dec 28: symdir THROTTLED 50 throttles + DLQ_BACKLOG 5,733)" % (MONITOR_KEY, age, mon.get("version"), mon.get("generated_at") or mon.get("at"), len(findings)))
            for f in findings[:12]:
                r.log("  %s" % redact(json.dumps(f, default=str))[:300])
            facts["monitor_findings"] = len(findings)
            if age > 30:
                r.warn("fleet-error-monitor record %.1f h old - its 02:30 UTC run did not write" % age)
        except Exception as exc:  # noqa: BLE001
            r.warn("fleet-error-monitor record unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
        for key in FMP_MANIFESTS:
            try:
                m, age = get_json(key)
                hold = {k: v for k, v in m.items() if any(w in k.lower() for w in ("hold", "key_status", "bandwidth", "paused", "until"))}
                r.log("%s %.1f h old: %s" % (key, age, redact(json.dumps(hold, default=str))[:400] or "no hold fields"))
                if any(str(v).lower() in ("true", "held", "paused", "exhausted") for v in hold.values()):
                    r.warn("%s reads a hold: %s" % (key, redact(json.dumps(hold, default=str))[:300]))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s unreadable: %s: %s" % (key, type(exc).__name__, redact(str(exc))[:160]))

        r.section("F. summary")
        for k in sorted(facts):
            r.log("%s: %s" % (k, facts[k]))
        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("daily health status read; nothing changed (stage %s, MTD $%s, forecast $%s, CAP %d, ANOM %d, fresh outputs %s of %s)" % (
            facts.get("stage"), facts.get("budget_actual"), facts.get("budget_forecast"), facts.get("capped"), facts.get("anomaly_held"),
            facts.get("out_fresh"), facts.get("outputs")))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
