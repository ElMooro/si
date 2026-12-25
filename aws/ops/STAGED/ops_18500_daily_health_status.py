"""ops 18500 - READ-ONLY daily health status (scheduled daily health run, 2026-12-25, a Friday 11 UTC, day 25 of December).

The last health run was ops 17109 (Thursday Dec 24, issue #206): governor 1.7.2, stage NORMAL since the Dec 1 month-close,
December MTD $236.05 on day 24 (+$11.54), projection $339.44, Budgets forecast $339.34; CAP holds event-coordinator,
miss-calibrator, ofrapi, google-trends-agent, ecb-data-daily-updater AND tv-bars (02:07 Dec 16, #195 open); caps.overrides {};
anomaly record {tv-bars: 3, openbb-websocket-handler: 2, symdir: 1}; storage fuse day 2026-12-23 (Dec 22: 1,523.51 GB /
13.94 M objects, +570,339 objects, level WARN, warn_days cleared by ops 17103; search-library wrote 67-78% of the day's files);
S3 line $10.15 Dec 22; 1,510 / 71 / 184 / 23 fresh / stale / dead / missing of 1,788 (915 engines with data/ keys); 31 silent
engines; DLQ 4,785 (+285); meter top symdir $39.17 (+$1.87/day), polygon-bank $5.36, eia-bank $3.64, search-library $0.74.
Carried: market-interpreter HTTP 401 since Dec 13; te-feed key 401 (dead on Dec 28); portwatch - Khalid's calls, not touched.

What GitHub already says about the window Dec 24 11:13 - Dec 25 11:13 UTC (read before this op was written):
  - governor v1.8.0 shipped Dec 24 (docs/ops/SPEND_GOVERNOR.md "v1.8.0 (2026-12-24)": s3_live write/read-loop guard, logs fuse,
    unbilled_extra in MTD, the spend backstop engine + workflow, arm64 for 97 engines, lifecycle for 241k old research files
    (ops 17221), old roles stripped (ops 17222)). Its proof (ops 17205, 14:38 Dec 24) ran cap_selftest + storm_selftest on
    justhodl-spend-governor-canary; governor-alerts relayed those six canary records at 15:54 as #207-#212 (cap, release,
    anomaly x2, anomaly-release x2) - each already restored; this run closes them as selftest artifacts.
  - deploy-lambdas 80 runs: 59 green, 10 red (all "Run deployment preflight tests" on build threads' pushes 15:16 Dec 24 -
    01:20 Dec 25, each with its fix behind it), 11 cancelled - green at head (10:14 Dec 25); pages 78 runs: 50 green, 1 red
    (wiring-registry test at 15:02 Dec 24, green next) - green at head (03:21 Dec 25); run-ops-direct 161 runs: 126 green,
    30 red (build threads' own probes / live proofs), 5 cancelled - green at head (10:14); serial run-ops 6 runs: 2 green,
    1 red (00:23 Dec 25, a build thread's pending script), 2 skipped - green at head (03:00, STATE regenerated 03:06);
    deploy-workers 5 green; spend-backstop 246 green of 257; governor-alerts four green runs.
  - STATE.md (03:06 Dec 25) says next free 18020 but STAGED holds up to 18405 and a failing-engines thread claims
    18400-18419; this op takes 18500 (a fresh block) to stay clear of every parallel thread.

This run reads, and changes nothing:
  A. justhodl-spend-governor {"action":"status"}: version, mode, stage, cap, budget actual/forecast, thresholds (incl. the
     v1.8.0 unbilled_extra / support line), held / capped / anomaly lists, fuse, cadence, storage record, logs record, service
     spend; plus {"action":"storage_selftest"} (pure scenarios + a live read; records nothing) and {"action":"s3_watch"}
     (one hour of the bucket access log priced per writer; holds nothing, records nothing).
  B. {"action":"caps"}: the meter's month-to-date top engines against the $50 per-engine cap.
  C. governor event records since the Dec 24 run (spend-governor/events/20261224..20261225), the relay marker, the backstop
     state record, the guard / runaway / logs alarm states now.
  D. output freshness from engine-manifest.json against the live bucket (HEAD only): tiers, silent engines, dead outputs;
     engines in config/retired-engines.json (switched_off / deleted) are tagged [RETIRED] on the DEAD list.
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
LAST_RUN = "20261224T111300"           # ops 17109 ran 2026-12-24 ~11:17 UTC
EVENT_DAYS = ("20261224", "20261225")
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

    with report("ops_18500_daily_health_status") as r:
        r.heading("ops 18500 - daily health status %s (governor status + caps + s3_watch + events since ops 17109, output freshness, "
                  "fleet-error-monitor, FMP hold; Friday, day 25 of December; read-only)" % now.date())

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
            r.warn("storage fuse warn_days %s / trip_days %s - a second warn becomes a trip (the guard names the writer; ops 17103 cleared 2026-12-22 at 02:25 Dec 24; at the Dec 24 run warn_days was [])" % (sto.get("warn_days"), sto.get("trip_days")))
        if (sto.get("last") or {}).get("level") in ("warn", "trip"):
            r.warn("storage last assessment level %s: %s" % ((sto.get("last") or {}).get("level"), (sto.get("last") or {}).get("reason")))
        s3_usd = sto.get("s3_usd") or {}
        recent = [(d, float(v)) for d, v in sorted(s3_usd.items())[-10:] if isinstance(v, (int, float))]
        if recent:
            r.log("S3 line, last %d days: %s  (at the Dec 24 run: Dec 20 $5.09, Dec 21 $5.94, Dec 22 $10.15)" % (len(recent), ", ".join("%s $%.2f" % kv for kv in recent)))
            facts["s3_usd_recent"] = "; ".join("%s %.2f" % kv for kv in recent[-5:])
            for d, v in recent:
                if d >= "2026-12-20" and v >= 6.0:
                    r.warn("S3 line $%.2f on %s - above the $6 line (Dec 22 $10.15 at the Dec 24 run - the search-library write burst); lifecycle / archive are Khalid's call" % (v, d))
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
            r.warn("stage %s (NORMAL since the Dec 1 month-close through the Dec 24 run) - a non-NORMAL stage is new" % st.get("stage"))
        if str(sto.get("day") or "") < "2026-12-24":
            r.warn("storage fuse has not assessed a day past %s (it should read 2026-12-24 by a Dec 25 11 UTC run; it read 2026-12-23 at the Dec 24 run - the tick's yesterday-only gate waits for CloudWatch's point; one day late is the known candidate, not a fault)" % sto.get("day"))
        if st.get("version") != "1.8.0":
            r.warn("governor version %s - 1.8.0 (shipped 2026-12-24, docs/ops/SPEND_GOVERNOR.md) expected; another version means a deploy this run did not know about" % st.get("version"))
        if st.get("anomaly_held"):
            r.warn("ANOM holds present (6 h cooldown each; a third hold in a month becomes CAP): %s" % st.get("anomaly_held"))
        capped_now = sorted(st.get("capped") or [])
        if capped_now != EXPECTED_CAP:
            r.warn("CAP list differs from the six of the Dec 24 run %s: %s - a missing name means Khalid released it; a new name is a new CAP (third anomaly hold of the month or an operator hold) - manual release only, Khalid's call" % (EXPECTED_CAP, capped_now))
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

        r.section("C. governor event records since ops 17109 (2026-12-24 11:13 UTC), the relay marker, backstop state, alarm states")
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
            r.log("event records since the Dec 24 run: %d | kinds %s | newest %s" % (n, dict(kinds), newest or "-"))
            for k in listing[:40]:
                r.log("  %s" % k)
            facts["events_since_17109"] = n
            facts["event_kinds"] = json.dumps(dict(kinds))[:300]
            other = [k for k in kinds if "service" not in k]
            if other:
                r.warn("non-service records since the Dec 24 run: %s - governor-alerts relayed six canary selftest records as #207-#212 at 15:54 Dec 24; "
                       "anything else here is new - read the listing above" % dict((k, kinds[k]) for k in other))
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
        r.log("outputs by tier: %s (Thu Dec 24, ops 17109: fresh 1510, stale 71, dead 184, missing 23 of 1,788 with 915 engines; "
              "Wed Dec 23: 1460 / 94 / 192 / 24 of 1,770)" % dict(tiers))
        facts.update(outputs=len(keys), **{"out_" + k.lower(): v for k, v in tiers.items()})
        by_engine = {}
        for e, k in pairs:
            by_engine.setdefault(e, []).append(ages.get(k))
        held_names = set(st.get("capped") or []) | {fn for fn, _ in (st.get("anomaly_held") or []) if isinstance(fn, str)}
        two_slots = sorted(e for e, a in by_engine.items() if missed_two_slots(a))
        r.log("SILENT engines - ALL outputs 54 h - 7 d old (Thu Dec 24: 31, the Sunday + Monday weeklies; Wed Dec 23: 28): %d" % len(two_slots))
        if len(two_slots) > 34:
            r.warn("%d engines silent two daily slots on a Friday morning (Thu Dec 24 read 31) - check the list below for a daily engine that stopped" % len(two_slots))
        for e in sorted(two_slots, key=lambda e: -min(x for x in by_engine[e] if x is not None))[:80]:
            a = [x for x in by_engine[e] if x is not None]
            r.log("  %s%s: %d output(s) %.0f-%.0f h" % (e.replace("justhodl-", ""), " [HELD]" if e in held_names else "", len(a), min(a), max(a)))
        facts["engines_missed_two_slots"] = len(two_slots)
        fresh_engines = sorted(e for e, a in by_engine.items() if any(x is not None and x < FRESH_H for x in a))
        r.log("engines with at least one output < 30 h: %d of %d (Thu Dec 24: 831 of 915; Wed Dec 23: 810 of 908)" % (len(fresh_engines), len(by_engine)))
        facts["engines_fresh"] = len(fresh_engines)
        dead = sorted(((k, a) for k, a in ages.items() if a is not None and a >= DEAD_H), key=lambda kv: -kv[1])
        r.log("DEAD outputs (>= 7 d), oldest first, %d total (Dec 24: 184, 17 of them retired engines\' only; known: the seven market-interpreter "
              "data/interpretations/* (Anthropic 401 since Dec 13), sec-cik-ticker-map, option-flow-research, polygon-options-flow, "
              "provider-fund-flow-research, etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, "
              "ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, "
              "risk-reward/calibration.json (weekly honesty check, crossed Dec 24); te-feed.json (key 401) crosses on Dec 28):" % len(dead))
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
        r.log("outputs that crossed the 7-day line since the Dec 24 run (7-8 d old): %d" % len(newly_dead))
        for k, a in newly_dead:
            r.log("  %s: %.1f d" % (k, a / 24))
        facts["newly_dead"] = len(newly_dead)
        missing = sorted(k for k, a in ages.items() if a is None)
        r.log("MISSING declared outputs (%d): %s" % (len(missing), ", ".join(missing[:40])))

        r.section("E. fleet-error-monitor record + FMP walker / bank hold flags")
        try:
            mon, age = get_json(MONITOR_KEY)
            findings = mon.get("findings") or mon.get("alerts") or []
            r.log("%s %.1f h old: version %s | at %s | %d finding(s)" % (MONITOR_KEY, age, mon.get("version"), mon.get("generated_at") or mon.get("at"), len(findings)))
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
