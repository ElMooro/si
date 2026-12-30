"""ops 19211 - READ-ONLY daily health status (scheduled daily health run, 2026-12-30, a Wednesday 11 UTC, day 30 of December).

The last health run was ops 19208 (Tuesday Dec 29, issue #226): governor 1.9.0, enforce, stage NORMAL since 20:11 Dec 25, December MTD $316.43
on day 29, governor projection $358.32, Budgets forecast $342.54 against the then $400 cap, brake line $324.33 ($7.90 away); CAP holds (six):
event-coordinator, miss-calibrator, ofrapi, google-trends-agent, ecb-data-daily-updater, tv-bars (#195); no ANOM / FUSE holds; anomaly record
{tv-bars: 3, openbb-websocket-handler: 2, symdir: 1}; meter top symdir $46.36 of the $50 engine cap (30,351 invocations in 36 h); storage day
2026-12-28 (Dec 27: 1,565.41 GB / 14.65 M objects, +61,306, level none); S3 line Dec 27 $6.46; 1,490 / 96 / 194 / 23 fresh / stale / dead /
missing of 1,803 (919 engines); 31 silent engines; DLQ 5,762 (+29); all ten alarms OK; the Lambda deploy gate RED at head (test_cadence_floor).

What GitHub already says about the window Dec 29 11:13 - Dec 30 11:13 UTC (read before this op was written):
  - Khalid raised the cap to $600 on Dec 29; ops 18612 applied it at 03:34-03:36 UTC Dec 30 (report aws/ops/reports/latest/ops_18612_limit_600.md):
    Budget JustHodl-Monthly-Hard-Cap-600 live, the $400 budget gone, pause steps [529.78, 534.78, 539.78] all stop at $544.78, MTD $321.44,
    nothing paused by the limit. Its selftest / anomaly_selftest / storm_selftest on the canary wrote FOUR event records (03:36:19-22) which
    governor-alerts relayed as issues #227-#230 (held 6 h / released, twice) - the self-tests, not a real anomaly; this op reads the records.
  - deploy-lambdas: 35 runs, ALL green (the cadence-floor gate is green again: a build session added brain-reader.yml, code-ai-loop.yml and
    khalid-indicators.yml to config/cadence-floor.json exempt_workflows with the "not an engine" reason; tests/deployment/test_cadence_floor.py
    8 passed in the sandbox). This op reads the two functions whose pushes the gate refused yesterday (opportunity-calibrator, port-cargo) to say
    whether main and AWS agree now.
  - pages 26 runs: 25 green, 1 red (03:35 Dec 30 ce7b19ff, forwards page), green at head (10:53); direct lane 67 runs, 56 green, 10 red (the build
    threads' own ops failing their own checks), green at head; serial run-ops 50 runs, 16 red / 9 cancelled / 21 skipped / 3 green (the build threads'
    150xx probes; a running one at head); governor-alerts 4 green; deploy-workers 0 runs.
  - STATE.md (10:58 Dec 30) says next free 19211; the highest STAGED number is 19210; this op takes 19211.

This run reads, and changes nothing:
  A. justhodl-spend-governor {"action":"status"}: version, mode, stage, cap, budget actual/forecast, thresholds, held / capped / anomaly lists,
     fuse, cadence, storage record, service spend; plus {"action":"storage_selftest"} and {"action":"s3_watch"} (both record nothing, hold nothing).
  B. {"action":"caps"}: the meter's month-to-date top engines against the $50 per-engine cap.
  C. governor event records since the Dec 29 run (spend-governor/events/20261229..20261230), the relay marker, the backstop records, the
     guard / runaway / logs alarm states now; tv-bars / symdir invocations by hour from CloudWatch; the two functions of yesterday's refused pushes.
  D. output freshness from engine-manifest.json against the live bucket (HEAD only): tiers, silent engines, dead outputs;
     engines in config/retired-engines.json are tagged [RETIRED] on the DEAD list; the watched keys of #226 are read by name.
  E. the fleet-error-monitor's last record (data/_fleet-monitor.json) and the FMP walker / bank manifests' hold flags.

Held engines (CAP / ANOM) are listed, never invoked. Nothing is released, retimed, written or deleted.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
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
LAST_RUN = "20261229T111300"           # ops 19208 ran 2026-12-29 ~11:20 UTC
EVENT_DAYS = ("20261229", "20261230")
SELFTEST_RECORDS = ("20261230T033619", "20261230T033620", "20261230T033621", "20261230T033622")   # ops 18612's selftests -> #227-#230
GATE_REFUSED = {   # function -> the push the cadence-floor gate refused yesterday; the gate is green now, so a later run should have landed them
    "justhodl-opportunity-calibrator": "2026-12-29T09:52:00",    # ea873714 (config.json names the live daily rule)
    "justhodl-port-cargo": "2026-12-29T09:54:00",                # 67a21822 (ten quota-throttle waits)
}
EDGE_KEYS = ("data/edge-discovery-graduated.json", "data/edge-discovery.json", "data/te-feed.json", "data/warm/blackswan/stoxx_V2TX.json",
             "data/early-warning/bankruptcies.json", "data/early-warning/oil-flows.json", "data/sec-cik-ticker-map.json",
             "data/provider-fund-flow-research.json", "data/_state/ishares-product-map.json")
BACKSTOP_KEYS = ("spend-governor/backstop.json", "spend-governor/backstop-flow.json")
FRESH_H, DEAD_H, TWO_SLOTS_H = 30.0, 168.0, 54.0
EXPECTED_CAP = ["ecb-data-daily-updater", "google-trends-agent", "justhodl-event-coordinator", "justhodl-miss-calibrator", "justhodl-tv-bars", "ofrapi"]
EXPECTED_CAP_USD = (600, 600.0)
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


def is_selftest_record(key):
    stamp = key.rsplit("/", 1)[-1][:15]
    return stamp in SELFTEST_RECORDS


def selftest():
    assert tier(None) == "MISSING" and tier(1) == "FRESH" and tier(40) == "STALE" and tier(200) == "DEAD"
    assert missed_two_slots([60, 100]) and not missed_two_slots([10, 100]) and not missed_two_slots([None]) and not missed_two_slots([60, 200])
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-spend-governor" in redact("fn justhodl-spend-governor ok")
    assert redact("x=" + "A1" * 20).endswith("***")
    assert is_selftest_record("spend-governor/events/20261230T033619.938803Z-anomaly.json")
    assert not is_selftest_record("spend-governor/events/20261230T093619.938803Z-anomaly.json")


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

    with report("ops_19211_daily_health_status") as r:
        r.heading("ops 19211 - daily health status %s (governor status + caps + s3_watch + events since ops 19208, the $600 cap, yesterday's gate-refused "
                  "functions, output freshness, fleet-error-monitor, FMP hold; Wednesday, day 30 of December; read-only)" % now.date())

        r.section("A. governor status")
        st = gov({"action": "status"})
        if "error" in st:
            r.fail("status invoke failed: %s" % str(st["error"])[:600])
            sys.exit(1)
        th = st.get("thresholds") or {}
        facts.update(version=st.get("version"), mode=st.get("mode"), stage=st.get("stage"), stage_since=st.get("stage_since"),
                     cap=st.get("cap"), cap_source=st.get("cap_source"), budget_limit=st.get("budget_limit"),
                     budget_actual=st.get("budget_actual"), budget_forecast=st.get("budget_forecast"),
                     mtd=th.get("mtd"), projected_eom=th.get("projected_eom"), baseline_usd_day=th.get("baseline_usd_day"),
                     brake_line=th.get("brake") or th.get("brake_usd") or th.get("brake_line"))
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
            r.warn("storage fuse warn_days %s / trip_days %s - a second warn becomes a trip (the guard names the writer; at the Dec 29 run warn_days was [] and Dec 27 read level none)" % (sto.get("warn_days"), sto.get("trip_days")))
        if (sto.get("last") or {}).get("level") in ("warn", "trip"):
            r.warn("storage last assessment level %s: %s" % ((sto.get("last") or {}).get("level"), (sto.get("last") or {}).get("reason")))
        s3_usd = sto.get("s3_usd") or {}
        recent = [(d, float(v)) for d, v in sorted(s3_usd.items())[-10:] if isinstance(v, (int, float))]
        if recent:
            r.log("S3 line, last %d days: %s  (at the Dec 29 run: Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46)" % (len(recent), ", ".join("%s $%.2f" % kv for kv in recent)))
            facts["s3_usd_recent"] = "; ".join("%s %.2f" % kv for kv in recent[-5:])
            for d, v in recent:
                if d >= "2026-12-22" and v >= 6.0:
                    r.warn("S3 line $%.2f on %s - above the $6 line (Dec 24 $16.64, Dec 25 $8.22, Dec 26 $9.99, Dec 27 $6.46); lifecycle / archive are Khalid's call" % (v, d))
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
            r.warn("stage %s (NORMAL since the 20:11 Dec 25 restore through the Dec 29 run; ops 18612 read NORMAL at 03:35 today under the $600 cap, "
                   "pause steps [529.78, 534.78, 539.78]) - a BRAKE step pauses a pause_order.json group until the 1st or {action: restore}; the restore is Khalid's call" % st.get("stage"))
        if str(sto.get("day") or "") < "2026-12-29":
            r.warn("storage fuse has not assessed a day past %s (it should read 2026-12-29 by a Dec 30 11 UTC run; it read 2026-12-28 at the Dec 29 run; one day late is the known candidate, not a fault)" % sto.get("day"))
        if st.get("version") != "1.9.0":
            r.warn("governor version %s - 1.9.0 (shipped 2026-12-25 16:53, docs/ops/SPEND_GOVERNOR.md) expected; another version means a deploy this run did not know about" % st.get("version"))
        if st.get("cap") not in EXPECTED_CAP_USD:
            r.warn("cap reads $%s - $600 expected since ops 18612 (03:34 UTC Dec 30: Budget JustHodl-Monthly-Hard-Cap-600, Khalid's Dec 29 order); the budget amount is Khalid's to change" % st.get("cap"))
        if st.get("anomaly_held"):
            r.warn("ANOM holds present (6 h cooldown each; a third hold in a month becomes CAP): %s" % st.get("anomaly_held"))
        capped_now = sorted(st.get("capped") or [])
        if capped_now != EXPECTED_CAP:
            r.warn("CAP list differs from the six of the Dec 29 run %s: %s - a missing name means Khalid released it; a new name is a new CAP (fuse, third anomaly hold, trigger breach or operator hold) - manual release only, Khalid's call" % (EXPECTED_CAP, capped_now))
        holds = ((st.get("anomalies") or {}).get("holds") or {}) if isinstance(st.get("anomalies"), dict) else {}
        facts["anomaly_holds_month"] = json.dumps(holds, default=str)[:300]
        for fn, v in holds.items():
            if isinstance(v, (int, float)) and v >= 2:
                r.warn("%s has %d anomaly holds this month - the third becomes a CAP (manual release only)" % (fn, int(v)))
        if "justhodl-spend-governor-canary" in holds:
            r.warn("the canary counts %s anomaly hold(s) in the month record - the selftests of ops 18612 are meant to pop their own entry; a count here means one stuck" % holds.get("justhodl-spend-governor-canary"))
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
                r.warn("engines past half the $50 cap this month: %s (symdir read $46.36 yesterday, $45.37 the day before)" % near)

        r.section("C. governor event records since ops 19208 (2026-12-29 11:13 UTC), the relay marker, backstop state, alarm states")
        try:
            kinds, newest, n, listing, selftests = Counter(), "", 0, [], 0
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
                        if is_selftest_record(key):
                            selftests += 1
                            listing.append(key[len(EVENTS_PREFIX):] + "  [ops 18612 selftest -> #227-#230]")
                        elif "service" not in kind:
                            listing.append(key[len(EVENTS_PREFIX):])
            r.log("event records since the Dec 29 run: %d | kinds %s | newest %s | of them ops 18612's selftest records: %d (4 expected)" % (n, dict(kinds), newest or "-", selftests))
            for k in listing[:40]:
                r.log("  %s" % k)
            facts["events_since_19208"] = n
            facts["event_kinds"] = json.dumps(dict(kinds))[:300]
            facts["selftest_records"] = selftests
            real = [k for k in listing if "[ops 18612 selftest" not in k]
            if real:
                r.warn("non-service records since the Dec 29 run that are NOT the 03:36 selftests: %d - read the listing above (anything here is a real governor event)" % len(real))
            else:
                r.log("no real (non-selftest, non-service) governor event in the window: #227-#230 are the four selftest records and can be closed")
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

        try:
            budgets = boto3.client("budgets", region_name="us-east-1", config=cfg)
            rows = budgets.describe_budgets(AccountId="857687956942", MaxResults=50).get("Budgets") or []
            for b in rows:
                lim = b.get("BudgetLimit") or {}
                cs = b.get("CalculatedSpend") or {}
                r.log("budget %s: limit $%s | actual $%s | forecast $%s" % (b.get("BudgetName"), lim.get("Amount"),
                      (cs.get("ActualSpend") or {}).get("Amount"), (cs.get("ForecastedSpend") or {}).get("Amount")))
            names_b = sorted(b.get("BudgetName") for b in rows)
            facts["budgets"] = ",".join(names_b)
            if any("400" in x for x in names_b):
                r.warn("a $400 budget still exists beside the $600 one: %s (ops 18612 said the $400 warning is gone)" % names_b)
            if not any("600" in x for x in names_b):
                r.warn("no budget named for $600 found: %s" % names_b)
        except Exception as exc:  # noqa: BLE001
            r.warn("budgets read failed (the runner may not hold budgets:ViewBudget): %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        r.section("C2. the two functions whose pushes the gate refused yesterday (gate green since; do they run the pushed code now?) + tv-bars / symdir invocations by hour")
        try:
            landed, not_landed = [], []
            for fn, pushed in GATE_REFUSED.items():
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
            facts["gate_refused_landed"] = ",".join(landed) or "none"
            facts["gate_refused_main_ahead"] = ",".join(not_landed) or "none"
            if not_landed:
                r.warn("main is still ahead of AWS for %s - the gate is green now but nothing re-deployed them (deploy-lambdas only deploys what a push touches): "
                       "a workflow_dispatch of deploy-lambdas.yml with function=<name> from a build session lands them" % not_landed)
            if landed:
                r.log("updated since the refused push (a later push or targeted dispatch landed them): %s" % landed)
        except Exception as exc:  # noqa: BLE001
            r.warn("gate-refused function check failed: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
        try:
            cw2 = boto3.client("cloudwatch", region_name=REGION, config=cfg)
            start = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=36)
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
                    r.warn("symdir had an hour with 3000+ invocations - a storm hour like Dec 25 11h (10,097); it sat at $46.36 of the $50 engine cap yesterday")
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
        r.log("outputs by tier: %s (Tue Dec 29, ops 19208: fresh 1490, stale 96, dead 194, missing 23 of 1,803 with 919 engines; "
              "Mon Dec 28: 1339 / 251 / 190 / 23)" % dict(tiers))
        facts.update(outputs=len(keys), **{"out_" + k.lower(): v for k, v in tiers.items()})
        by_engine = {}
        for e, k in pairs:
            by_engine.setdefault(e, []).append(ages.get(k))
        held_names = set(st.get("capped") or []) | {(x[0] if isinstance(x, (list, tuple)) else x) for x in (st.get("anomaly_held") or []) if isinstance(x, (str, list, tuple))}
        two_slots = sorted(e for e, a in by_engine.items() if missed_two_slots(a))
        r.log("SILENT engines - ALL outputs 54 h - 7 d old (Tue Dec 29: 31; Mon Dec 28: 107, the weekend reading): %d" % len(two_slots))
        if len(two_slots) > 50:
            r.warn("%d engines silent two daily slots on a Wednesday morning (Tue Dec 29 read 31) - check the list below for a daily engine that stopped" % len(two_slots))
        for e in sorted(two_slots, key=lambda e: -min(x for x in by_engine[e] if x is not None))[:80]:
            a = [x for x in by_engine[e] if x is not None]
            r.log("  %s%s: %d output(s) %.0f-%.0f h" % (e.replace("justhodl-", ""), " [HELD]" if e in held_names else "", len(a), min(a), max(a)))
        facts["engines_missed_two_slots"] = len(two_slots)
        fresh_engines = sorted(e for e, a in by_engine.items() if any(x is not None and x < FRESH_H for x in a))
        r.log("engines with at least one output < 30 h: %d of %d (Tue Dec 29: 818 of 919; Mon Dec 28: 739 of 919)" % (len(fresh_engines), len(by_engine)))
        facts["engines_fresh"] = len(fresh_engines)
        dead = sorted(((k, a) for k, a in ages.items() if a is not None and a >= DEAD_H), key=lambda kv: -kv[1])
        r.log("DEAD outputs (>= 7 d), oldest first, %d total (Dec 29: 194, 24 of them retired engines' only; known: the seven market-interpreter "
              "data/interpretations/* (Anthropic 401 since Dec 13), option-flow-research, polygon-options-flow, provider-fund-flow-research, "
              "etf-holdings-research, cryptoquant HTTP 403 (stopped Dec 2), cq-feed, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot, "
              "dealer-gex + option-population-research (Massive off since Dec 7), the monthly census sets, risk-reward/calibration.json, equity-ftd, "
              "bond-crisis-analogs, bis/xru, edge-discovery-graduated (9 d), te-feed.json (key 401), stoxx_V2TX, early-warning bankruptcies + oil-flows, "
              "ishares-product-map, the two discontinued FRED dollar series DTWEXM / DTWEXB):" % len(dead))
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
        r.log("outputs that crossed the 7-day line since the Dec 29 run (7-8 d old): %d" % len(newly_dead))
        for k, a in newly_dead:
            r.log("  %s: %.1f d" % (k, a / 24))
        facts["newly_dead"] = len(newly_dead)
        missing = sorted(k for k, a in ages.items() if a is None)
        r.log("MISSING declared outputs (%d): %s" % (len(missing), ", ".join(missing[:40])))
        for k in EDGE_KEYS:
            _k, a, size = head(k)
            r.log("watched: %s -> %s (%s bytes)" % (k, "missing" if a is None else "%.1f h / %.2f d" % (a, a / 24), size))
            facts["age_h_" + k.rsplit("/", 1)[-1].split(".")[0]] = None if a is None else round(a, 1)

        r.section("E. fleet-error-monitor record + FMP walker / bank hold flags")
        try:
            mon, age = get_json(MONITOR_KEY)
            findings = mon.get("findings") or mon.get("alerts") or []
            r.log("%s %.1f h old: version %s | at %s | %d finding(s) (Dec 29: symdir THROTTLED 37 throttles + DLQ_BACKLOG 5,762)" % (MONITOR_KEY, age, mon.get("version"), mon.get("generated_at") or mon.get("at"), len(findings)))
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
        r.ok("daily health status read; nothing changed (stage %s, cap $%s, MTD $%s, forecast $%s, CAP %d, ANOM %d, fresh outputs %s of %s)" % (
            facts.get("stage"), facts.get("cap"), facts.get("budget_actual"), facts.get("budget_forecast"), facts.get("capped"), facts.get("anomaly_held"),
            facts.get("out_fresh"), facts.get("outputs")))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
