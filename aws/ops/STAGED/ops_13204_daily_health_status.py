"""ops 13204 - READ-ONLY daily health status (scheduled daily health run, 2026-12-20, a Sunday 11 UTC, day 20 of December).

The last health run was ops 11500 (Saturday Dec 19, issue #199): governor 1.6.1, stage NORMAL since the Dec 1 month-close,
December MTD $174.44 on day 19 (Dec 16 $15.41 and Dec 17 $13.75 the month's two highest days), projection $318.24, Budgets
forecast $318.91; CAP holds event-coordinator, miss-calibrator, ofrapi, google-trends-agent, ecb-data-daily-updater AND tv-bars
(02:07 Dec 16, #195 open); anomaly record {tv-bars: 3, openbb-websocket-handler: 2, symdir: 1}; storage fuse caught up to day
2026-12-18 (Dec 17: 1,479.56 GB / 12.89 M objects, level none); S3 line $9.03 Dec 16 / $8.17 Dec 17; 1,418 / 107 / 163 / 24
fresh / stale / dead / missing of 1,712 (895 engines with data/ keys); 43 silent engines (Saturday reading, the weekly sets);
DLQ 3,831 (+290); meter top symdir $27.50 (+$3.66/day, meets $50 ~Dec 25-27).

What GitHub already says about the window Dec 19 11:13 - Dec 20 11:13 UTC (read before this op was written):
  - governor-alerts: six green runs, NO new issue (open governor issues are still #195 tv-bars CAP and #138 carried).
  - deploy-lambdas: 11 runs, all green (head 10:04 Dec 20 90d1287d); deploy-workers: none; pages: 18 runs, 17 green, 1 cancelled
    (15:34 Dec 19, superseded), green at head 10:52 f5fed104.
  - run-ops-direct: 4 green (the health op at 11:17 and three build-thread ops). serial run-ops: 3 red (14:07 ops 11800 first
    attempt, 15:00 ops 11804 combined-score live proof "xscore: loading", 16:27 ops 12000 tool-icons drag proof) - each the
    build thread's own and green on its recheck (11805 15:18, 12602 16:26, jh-tool-cats 1.0.1 16:14); 7 cancelled (superseded
    pushes); green at head 10:32 Dec 20 (ops 13203 regime verdict recheck).
  - build threads overnight: combined score (11800-11805), earnings growth (12600-12602), tool icons (12000), quant batch 3
    (11600-11602), VolYoY (11207-11208), regime verdict (13200-13203). STATE.md 10:44 says next free 13204; this op takes it.

This run reads, and changes nothing:
  A. justhodl-spend-governor {"action":"status"}: version, mode, stage, cap, budget actual/forecast, thresholds, held /
     capped / anomaly lists, fuse, cadence, storage record (day, versioning, last assessment, S3 $/day), service spend;
     plus {"action":"storage_selftest"} (pure scenarios + a live read; records nothing).
  B. {"action":"caps"}: the meter's month-to-date top engines against the $50 per-engine cap.
  C. governor event records since the Dec 19 run (spend-governor/events/20261219..20261220) and the relay marker; the
     guard / runaway alarm states now.
  D. output freshness from engine-manifest.json against the live bucket (HEAD only): tiers, silent engines, dead outputs.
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
LAST_RUN = "20261219T111300"           # ops 11500 ran 2026-12-19 ~11:13 UTC
EVENT_DAYS = ("20261219", "20261220")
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
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=120, max_pool_connections=48)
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

    with report("ops_13204_daily_health_status") as r:
        r.heading("ops 13204 - daily health status %s (governor status + caps + events since ops 11500, output freshness, "
                  "fleet-error-monitor, FMP hold; Sunday, day 20 of December; read-only)" % now.date())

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
        if st.get("freshness"):
            r.log("governor freshness: %s" % json.dumps(st.get("freshness"), default=str)[:900])
        if st.get("trigger_breaches") or st.get("breaches"):
            r.log("trigger breaches: %s" % json.dumps(st.get("trigger_breaches") or st.get("breaches"), default=str)[:600])
        sto = st.get("storage") or {}
        r.log("storage: day %s | versioning %s | warn_days %s | trip_days %s" % (sto.get("day"), sto.get("versioning"),
                                                                                  sto.get("warn_days"), sto.get("trip_days")))
        r.log("storage last assessment: %s" % json.dumps(sto.get("last") or {}, default=str)[:900])
        s3_usd = sto.get("s3_usd") or {}
        recent = [(d, float(v)) for d, v in sorted(s3_usd.items())[-10:] if isinstance(v, (int, float))]
        if recent:
            r.log("S3 line, last %d days: %s  (at the Dec 19 run: Dec 15 $6.94, Dec 16 $9.03, Dec 17 $8.17)" % (len(recent), ", ".join("%s $%.2f" % kv for kv in recent)))
            facts["s3_usd_recent"] = "; ".join("%s %.2f" % kv for kv in recent[-5:])
            for d, v in recent:
                if d >= "2026-12-15" and v >= 6.0:
                    r.warn("S3 line $%.2f on %s - above the $6 line (Dec 16 $9.03 / Dec 17 $8.17 at the Dec 19 run); the build week's bank fills; lifecycle / archive are Khalid's call" % (v, d))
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
            r.warn("stage %s (NORMAL since the Dec 1 month-close through the Dec 19 run) - a non-NORMAL stage is new" % st.get("stage"))
        if str(sto.get("day") or "") < "2026-12-19":
            r.warn("storage fuse has not assessed a day past %s (it should read 2026-12-19 by a Dec 20 11 UTC run; it read 2026-12-18 at the Dec 19 run after two days stuck at Dec 16 - the tick's yesterday-only gate waits for CloudWatch's point; one day late is the known v1.6.2 candidate, not a fault)" % sto.get("day"))
        if st.get("version") != "1.6.1":
            r.warn("governor version %s - 1.6.1 (deployed 2026-11-03) expected; a newer version means a deploy this run did not know about" % st.get("version"))
        if st.get("anomaly_held"):
            r.warn("ANOM holds present (6 h cooldown each; a third hold in a month becomes CAP): %s" % st.get("anomaly_held"))
        capped_now = sorted(st.get("capped") or [])
        if capped_now != EXPECTED_CAP:
            r.warn("CAP list differs from the six of the Dec 19 run %s: %s - a missing name means Khalid released it; a new name is a new CAP (third anomaly hold of the month or an operator hold) - manual release only, Khalid's call" % (EXPECTED_CAP, capped_now))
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

        r.section("C. governor event records since ops 11500 (2026-12-19 11:13 UTC), the relay marker, alarm states")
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
            r.log("event records since the Dec 19 run: %d | kinds %s | newest %s" % (n, dict(kinds), newest or "-"))
            for k in listing[:40]:
                r.log("  %s" % k)
            facts["events_since_11500"] = n
            facts["event_kinds"] = json.dumps(dict(kinds))[:300]
            other = [k for k in kinds if "service" not in k]
            if other:
                r.warn("non-service records since the Dec 19 run: %s - governor-alerts opened NO issue in this window (six green runs), "
                       "so these are not yet on GitHub; read the listing above" % dict((k, kinds[k]) for k in other))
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

        try:
            cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
            names = ["justhodl-guard-lambda-invocations-1h", "justhodl-guard-lambda-concurrency", "justhodl-runaway-invocations",
                     "justhodl-runaway-concurrency", "justhodl-runaway-duration", "justhodl-event-breaker-open",
                     "justhodl-s3-live-bucket-size", "justhodl-spend-governor-heartbeat", "justhodl-spend-governor-errors"]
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
        r.log("outputs by tier: %s (Sat Dec 19, ops 11500: fresh 1418, stale 107, dead 163, missing 24 of 1,712 with 895 engines; "
              "Fri Dec 18: 1408 / 103 / 163 / 24)" % dict(tiers))
        facts.update(outputs=len(keys), **{"out_" + k.lower(): v for k, v in tiers.items()})
        by_engine = {}
        for e, k in pairs:
            by_engine.setdefault(e, []).append(ages.get(k))
        held_names = set(st.get("capped") or []) | {fn for fn, _ in (st.get("anomaly_held") or []) if isinstance(fn, str)}
        two_slots = sorted(e for e, a in by_engine.items() if missed_two_slots(a))
        r.log("SILENT engines - ALL outputs 54 h - 7 d old (Sat Dec 19: 43, Sat/Sun weekly set at 141-165 h + Monday set at 118-125 h; Fri Dec 18: 40): %d" % len(two_slots))
        if len(two_slots) > 45:
            r.warn("%d engines silent two daily slots on a Sunday morning (Sat Dec 19 read 43; the Saturday weekly set should have turned over by now and the Sunday set turns over today) - check the list below for a daily engine that stopped" % len(two_slots))
        for e in sorted(two_slots, key=lambda e: -min(x for x in by_engine[e] if x is not None))[:80]:
            a = [x for x in by_engine[e] if x is not None]
            r.log("  %s%s: %d output(s) %.0f-%.0f h" % (e.replace("justhodl-", ""), " [HELD]" if e in held_names else "", len(a), min(a), max(a)))
        facts["engines_missed_two_slots"] = len(two_slots)
        fresh_engines = sorted(e for e, a in by_engine.items() if any(x is not None and x < FRESH_H for x in a))
        r.log("engines with at least one output < 30 h: %d of %d (Sat Dec 19: 801 of 895; Fri Dec 18: 799 of 892)" % (len(fresh_engines), len(by_engine)))
        facts["engines_fresh"] = len(fresh_engines)
        dead = sorted(((k, a) for k, a in ages.items() if a is not None and a >= DEAD_H), key=lambda kv: -kv[1])
        r.log("DEAD outputs (>= 7 d), oldest first, %d total (Dec 19: 163 + early-warning/private-raises crossed Dec 19; known: sec-cik-ticker-map + option-flow-research + polygon-options-flow + provider-fund-flow-research crossed Dec 18, etf-holdings-research Dec 17, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, "
              "10kq-filings, ici-flows, portfolio/snapshot, dealer-gex + option-population-research (Massive off since Dec 7), the monthly census set):" % len(dead))
        for k, a in dead[:60]:
            r.log("  %s: %.0f h (%.1f d)" % (k, a, a / 24))
        newly_dead = [(k, a) for k, a in dead if DEAD_H <= a < DEAD_H + 1 * 24]
        r.log("outputs that crossed the 7-day line since the Dec 19 run (7-8 d old): %d" % len(newly_dead))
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
