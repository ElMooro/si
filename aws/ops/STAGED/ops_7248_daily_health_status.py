"""ops 7248 - READ-ONLY daily health status (scheduled daily health run, 2026-12-06, a Sunday 11 UTC, day 6 of December).

The last health run was ops 7197 (Thursday Dec 3, issue #174): governor 1.6.1, stage NORMAL since the Dec 1 month-close
record, December MTD $40.59 on day 3, projection $249.82, Budgets forecast $232.98; CAP holds unchanged (event-coordinator,
miss-calibrator, ofrapi); storage fuse day 2026-12-02 (Dec 1 assessed: 1,351.6 GB, 11.24 M objects, +97,252 objects);
S3 line Dec 1 $4.16; FMP walkers clear; 1,152 / 97 / 151 / 26 outputs fresh / stale / dead / missing of 1,426 (807
engines); cryptoquant failing nightly since Nov 25 (402 CREDIT_EXHAUSTED, Khalid's account); imf-full weekly run timed
out Nov 30 (next slot Dec 7); DLQ 3,090; equity-research THROTTLED (reserved concurrency 2). No health run opened an issue
for Dec 4 or Dec 5 (the schedule did not fire), so this run reads three days: Dec 3 11:16 through Dec 6 11 UTC.

What GitHub already says about the window (read before this op was written):
  - governor issues: #175 service-spend Dec 1 (the $29 support instalment, same cause as #138); #176 anomaly hold on
    openbb-websocket-handler Dec 3 16:07 (1,505 invocations in 2 days against a 600 limit, $0.00), #177 its release
    Dec 3 23:07 ("restored") - the first December hold of that engine (two more become CAP).
  - workflows: 'Qualify complete accounting source refresh' (statement-source-refresh.yml) red on Dec 4 22:45 (0 of
    3,000 sources complete, 3 errors at the start) and Dec 5 22:28 (1,332 of 3,000 complete, then 3 errors) - green
    Dec 3. The conductor stops at the first errors by design and says "inspect the retained journal; no blind retry".
    Six 'Audit release progress' reds Dec 4 00:30-01:24 during the Dec 3-4 session (ops 7243-7247), green since 02:01.
    Two red direct runs Dec 3 (ops 7230 rehearsal, signal fabric 2.4) in the session, each followed by green runs.

This run reads, and changes nothing:
  A. justhodl-spend-governor {"action":"status"}: version, mode, stage, cap, budget actual/forecast, thresholds, held /
     capped / anomaly lists, fuse, cadence sentinel, meter, storage record (last assessment, versioning, S3 $/day,
     per-service daily spend) - today's questions: did the storage fuse assess Dec 2-5 (the Dec 2 session day should
     be above +100k objects, Dec 4-5 quiet days below), what the S3 line reads on the quiet days, and whether the
     openbb-websocket-handler hold was recorded in anomalies.holds for 2026-12 (count 1 of 3).
  B. {"action":"caps"}: month-to-date top engines against the $50 per-engine cap.
  C. governor event records since ops 7197 and the relay marker (expected: anomaly + anomaly-release Dec 3; #175-#177
     are the relayed ones).
  D. output freshness from engine-manifest.json against the live bucket (HEAD only) - a Sunday 11 UTC reads more
     silent engines than a weekday (the weekly set + Saturday's quiet).
  E. FMP bandwidth hold on the walker / bank manifests.
  F. fleet-error-monitor's latest output.
  G. the Sovereign / Repo desk prefixes (ages only).
  H. capital-structure refresh control (status 'failed' since Oct 8 is Khalid's to release).
  I. NEW: the statement-source-refresh journals of the two red runs (47440921377, 47577128092): the main journal's
     status and source_errors, and for each failed source its per-request journal (http_status, rate-limit headers,
     error_type) - so the issue can say WHY the provider refused, without re-running anything. URLs are logged with
     the symbol/endpoint only; the key is never in them (the conductor appends it at request time).

No release, no hold, no retime, no invoke of any engine. Exit 1 only if the governor status itself cannot be read.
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
YESTERDAY_RUN = "20261203T111600"          # ops 7197 ran 2026-12-03 ~11:16 UTC
EVENT_DAYS = ("20261203", "20261204", "20261205", "20261206")
FRESH_H, DEAD_H, TWO_SLOTS_H = 30.0, 168.0, 54.0
EXPECTED_CAP = ["justhodl-event-coordinator", "justhodl-miss-calibrator", "ofrapi"]
FMP_MANIFESTS = ("data/warm/fmp/manifest.json", "data/warm/fmp-bank/manifest.json")
MONITOR_KEY = "data/_fleet-monitor.json"
CAPSTRUCT_CONTROL = "audit-private/20260909-originals/share-structure-research/refresh-control.json"
WATCH = (   # born or re-made in the last fortnight; the Repo desk set is from the overnight session
    "data/strength.json", "data/strength-wide.json", "data/leaders.json", "data/bottom.json", "data/stock-volatility.json",
    "data/campaign-scan.json", "data/etf-true-flows.json", "data/ici-flows.json", "data/13f-book.json",
    "data/warm/polygon-full/eod/manifest.json", "data/warm/factor-book/manifest.json", "data/warm/history-book/manifest.json",
    "data/corporate-actions/_state.json", "data/_freshness-monitor.json", "_health/fleet.json", "_health/cadence-manifest.json",
    "data/ciss-stress.json", "data/ciss-sovereign.json", "data/ciss-sovereign-world.json", "data/ciss-dollar-shortage.json",
    "data/ciss-sovereign-history.json", "data/10kq-filings.json", "data/insider-trades.json",
    "data/regime-map.json", "data/regime-map-prev.json", "data/credit-before-equity.json", "credit/credit-before-equity-history.json",
    "data/global-flow-map.json", "data/etf-flows.json", "data/feed-catalog.json",
    "data/sec-fund-holdings.json", "data/sec-money-funds.json", "data/warm/sec-datasets/manifest.json", "data/credit-before-equity-funds.json",
    "data/corp-bonds.json", "data/breadth-thrust.json", "data/cds-desk.json", "data/providers/mof/weekly-securities.json",
    "data/canary-warroom.json", "data/warroom-history.json", "data/canary-grid.json", "data/crisis-canaries.json",
    "data/country-risk-premiums.json", "data/equity-risk-premium.json", "data/industry-benchmarks.json", "data/warm/damodaran/manifest.json",
    "data/eva-spread.json",
    "data/gf-value.json", "data/cot-desk.json", "data/cot-feed.json", "data/crypto-cot.json", "data/cftc-deep-view.json",
    "data/cot-extremes.json", "data/cftc-all-cache.json", "data/warm/cftc/history/manifest.json", "data/cot-desk/state.json",
    "data/global-markets.json", "data/global-markets-desk.json", "data/global-sovereign.json", "data/global-sovereign-history.json",
    "data/global-markets/state.json", "data/compound-history.json", "data/compound-signals.json", "data/options-flow-scanner.json",
    "data/dollar-desk.json", "data/dollar-desk/state.json", "data/dollar-radar.json", "data/warm/bis/xru/latest-summary.json",
    "data/capital-inflows-countries.json", "data/trade-map.json", "data/world-data/index.json", "data/world-data/list.json",
    "data/warm/us-eod/manifest.json", "data/institutions.json", "data/institutions/managers.json", "data/warm/institutions/_state/state.json.gz",
    "data/warm/etf-bank/manifest.json", "data/etf-universe.json", "data/etf-universe/funds.json", "data/warm/13f-harvest/manifest.json",
    "data/ici-flows.json", "data/equity-research.json",
    "data/warm/imf-full/manifest.json", "data/buyback-scanner.json", "data/index-inclusion.json", "data/whales.json",
    "portfolio/risk.json", "portfolio/snapshot.json",
    "data/cryptoquant-onchain.json", "data/cq-feed.json", "data/sec-cik-ticker-map.json", "data/corporate-actions-index.json",
    "data/warm/massive-standin/_index/actions-manifest.json", "data/warm/massive-standin/_index/reference-manifest.json", "data/warm/sec-ratios/manifest.json",
)
REPO_DESK_PREFIXES = ("data/ciss-research/sovereign", "data/repo-market", "data/dealer", "data/warm/ofr", "data/ofr")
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
    assert any(k for k in {"service-spend": 1} if "service" not in k) is False and any(k for k in {"anomaly": 1} if "service" not in k) is True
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

    def head(key, bucket=LIVE):
        try:
            h = s3.head_object(Bucket=bucket, Key=key)
            return key, (now - h["LastModified"]).total_seconds() / 3600, h["ContentLength"]
        except Exception:  # noqa: BLE001 - a missing object is a finding, not a crash
            return key, None, None

    with report("ops_7248_daily_health_status") as r:
        r.heading("ops 7248 - daily health status %s (governor status + caps + events since ops 7197, output freshness, FMP hold, "
                  "fleet-error-monitor, the Sovereign desk + Repo desk outputs, capital-structure control, the statement-source-refresh "
                  "journals of the Dec 4 / Dec 5 red runs; Sunday, day 6 of December, three days since the last run; read-only)" % now.date())

        r.section("A. governor status")
        st = {}
        for attempt in range(6):   # reserved concurrency 1: a running tick answers TooManyRequests
            try:
                resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=b'{"action":"status"}')
                st = json.loads(resp["Payload"].read() or b"{}")
                if resp.get("FunctionError") or "error" in st:
                    r.fail("status invoke failed: %s" % redact(str(st))[:600])
                    sys.exit(1)
                break
            except lam.exceptions.TooManyRequestsException:
                r.warn("governor busy (attempt %d) - waiting 30 s" % (attempt + 1))
                time.sleep(30)
        if not st:
            r.fail("governor status unavailable after 6 attempts")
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
        r.log("anomalies: %s" % json.dumps(st.get("anomalies") or {}, default=str)[:700])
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
        r.log("S3 $/day (storage.s3_usd): %s" % json.dumps(s3_usd, sort_keys=True))
        recent = [(d, float(v)) for d, v in sorted(s3_usd.items())[-8:] if isinstance(v, (int, float))]
        if recent:
            r.log("S3 line, last %d days: %s  (Nov 30 $7.05 and Dec 1 $4.16 at the Dec 3 run; Dec 2-3 were session days, Dec 4-5 quiet - "
                  "a $6+ day on Dec 4 or 5 WITHOUT a session means a daily rewriter is back)" % (len(recent), ", ".join("%s $%.2f" % kv for kv in recent)))
            facts["s3_usd_recent"] = "; ".join("%s %.2f" % kv for kv in recent[-4:])
            post = [v for d, v in recent if d >= "2026-11-21"]
            if post and sum(1 for v in post if v >= 6.5) >= 2:
                r.warn("two or more S3 days >= $6.50 since the write-if-changed deploy (%s) - Nov 30 / Dec 2 / Dec 3 were session days; a $6+ day with no session (Dec 4, Dec 5) means a daily rewriter" % post)
        svc = sto.get("svc_usd") or {}
        for day in sorted(svc)[-6:]:
            rows = svc[day] if isinstance(svc[day], dict) else {}
            top = sorted(((k, float(v)) for k, v in rows.items() if isinstance(v, (int, float))), key=lambda kv: -kv[1])[:6]
            r.log("service spend %s: total $%.2f | %s" % (day, sum(float(v) for v in rows.values() if isinstance(v, (int, float))),
                                                          ", ".join("%s $%.2f" % (k[:30], v) for k, v in top)))
        facts.update(capped=len(st.get("capped") or []), anomaly_held=len(st.get("anomaly_held") or []), storage_day=sto.get("day"),
                     versioning=sto.get("versioning"), storage_last_gb=(sto.get("last") or {}).get("gb"),
                     storage_last_level=(sto.get("last") or {}).get("level"), held_total=sum(int(v) for v in (st.get("held") or {}).values()))
        if st.get("stage") != "NORMAL":
            r.warn("stage %s (NORMAL since the Dec 1 month-close through the Dec 3 run) - a non-NORMAL stage is new" % st.get("stage"))
        if str(sto.get("day") or "") <= "2026-12-04":
            r.warn("storage fuse has not assessed a day past %s (it was 2026-12-02 at the Dec 3 run; three days later it should read 2026-12-05)" % sto.get("day"))
        else:
            r.log("storage fuse advanced: day %s (was 2026-12-02 at the Dec 3 run)" % sto.get("day"))
        last_assess = sto.get("last") or {}
        if isinstance(last_assess.get("delta_objects"), (int, float)):
            d_obj = int(last_assess["delta_objects"])
            r.log("object delta for %s: %+d (Nov 28 - Dec 1: +73,742 / +79,082 / +110,052 / +193,544 / +97,252 - the +100k days were session days; Dec 2-3 carried the corporate-actions / shelf / ratios / dealer-fails sessions, Dec 4-5 had no session)" % (last_assess.get("day"), d_obj))
            facts["delta_objects"] = d_obj
            if d_obj >= 100000:
                r.warn("object delta %+d is above +100k - expected on a build-session day (Dec 2-3 were); above +100k on Dec 4 or 5 (no session) means a daily rewriter - a build session's job, Khalid's call" % d_obj)
        if st.get("version") != "1.6.1":
            r.warn("governor version %s - 1.6.1 (deployed 2026-11-03) expected; a newer version means a deploy this run did not know about" % st.get("version"))
        if st.get("anomaly_held"):
            r.warn("ANOM holds present (6 h cooldown each; a third hold in a month becomes CAP): %s" % st.get("anomaly_held"))
        capped_now = sorted(st.get("capped") or [])
        if capped_now != EXPECTED_CAP:
            r.warn("CAP list changed since Dec 3 (was %s): %s" % (EXPECTED_CAP, capped_now))
        try:   # read-only: pure scenarios + a live read of the bucket metrics and versioning; records nothing
            resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=b'{"action":"storage_selftest"}')
            sst = json.loads(resp["Payload"].read() or b"{}")
            live = sst.get("live") or {}
            r.log("storage_selftest ok %s | scenarios %s | live versioning %s | live error %s" % (
                sst.get("ok"), json.dumps(sst.get("scenarios")), live.get("versioning"), live.get("error")))
            r.log("storage_selftest live days: %s" % json.dumps(live.get("days") or {}, sort_keys=True)[:700])
            r.log("storage_selftest live partial: %s" % json.dumps(live.get("partial") or {}, sort_keys=True)[:700])
            facts["storage_live_partial_days"] = ",".join(sorted(live.get("partial") or {})) or "none"
            if live.get("partial"):
                r.warn("storage_selftest: %d of the last 6 days read as partial (%s)" % (
                    len(live["partial"]), "; ".join("%s: %s" % (d, v) for d, v in sorted(live["partial"].items()))[:500]))
        except Exception as exc:  # noqa: BLE001
            r.warn("storage_selftest invoke: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))

        r.section("B. meter: month-to-date top engines against the $50 per-engine cap")
        try:
            resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=b'{"action":"caps"}')
            caps = json.loads(resp["Payload"].read() or b"{}")
        except Exception as exc:  # noqa: BLE001
            caps = {"error": redact(str(exc))[:300]}
        if "error" in caps:
            r.warn("caps invoke failed: %s" % str(caps)[:400])
        else:
            r.log("engine cap $%s/month | overrides %s | held %s" % (caps.get("cap_usd_month"), caps.get("overrides"), caps.get("held")))
            r.log("released: %s" % json.dumps(caps.get("released") or {}, default=str)[:900])
            top = caps.get("month_to_date_top") or []
            r.log("month-to-date top %d: %s" % (len(top), ", ".join("%s $%.2f" % (fn.replace("justhodl-", ""), v) for fn, v in top[:20])))
            facts["meter_top"] = "; ".join("%s $%.2f" % (fn.replace("justhodl-", ""), v) for fn, v in top[:6]) or "(none yet)"
            near = [(fn, v) for fn, v in top if v >= 25.0]
            if near:
                r.warn("engines past half the $50 cap this month: %s" % near)

        r.section("C. governor event records since ops 7197 (2026-12-03 11:16 UTC) and the relay marker")
        try:
            kinds, newest, n = Counter(), "", 0
            for day in EVENT_DAYS:
                pg = s3.get_paginator("list_objects_v2")
                for page in pg.paginate(Bucket=PRIVATE, Prefix=EVENTS_PREFIX + day):
                    for o in page.get("Contents") or []:
                        key = o["Key"]
                        stamp = key[len(EVENTS_PREFIX):].split("_")[0].split("/")[0]
                        if stamp[:15] <= YESTERDAY_RUN[:15] and day == EVENT_DAYS[0]:
                            continue
                        n += 1
                        newest = max(newest, key)
                        kinds[re.sub(r"^\d{8}T\d{6}Z?[_-]?", "", key.rsplit("/", 1)[-1]).rsplit(".", 1)[0][:40]] += 1
            r.log("event records since the Dec 3 run: %d | kinds %s | newest %s (expected: anomaly 20261203T160737 + anomaly-release 20261203T230737 for openbb-websocket-handler, relayed as #176 / #177; anything else is new)" % (n, dict(kinds), newest or "-"))
            facts["events_since_7197"] = n
            other = [k for k in kinds if "service" not in k and "anomaly" not in k]
            if other:
                r.warn("%d governor event record(s) since the Dec 3 run beyond the known anomaly pair: %s - the kinds say which lever moved" % (n, dict(kinds)))
            elif n:
                r.log("the %d record(s) are the openbb-websocket-handler anomaly hold + release (#176 / #177) and/or service-spend notices - informational" % n)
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

        r.section("D. freshness of declared outputs (HEAD, bucket %s)" % LIVE)
        manifest = json.loads((ROOT / "engine-manifest.json").read_text(encoding="utf-8"))
        pairs = sorted({(e["engine"], k) for e in manifest["engines"] for k in (e.get("keys") or []) if k.startswith("data/")})
        keys = sorted({k for _, k in pairs})
        r.log("manifest %s: %d engines, %d declared data/ keys" % (manifest.get("generated_at"), len({e for e, _ in pairs}), len(keys)))
        ages = {}
        with cf.ThreadPoolExecutor(max_workers=24) as ex:
            for key, age, _size in ex.map(head, keys):
                ages[key] = age
        tiers = Counter(tier(a) for a in ages.values())
        r.log("outputs by tier: %s (Thu Dec 3, ops 7197: fresh 1152, stale 97, dead 151, missing 26 of 1,426 with 807 engines; a Sunday 11 UTC reads more stale: the weekly set + Saturday)" % dict(tiers))
        facts.update(outputs=len(keys), **{"out_" + k.lower(): v for k, v in tiers.items()})
        owner, by_engine = {}, {}
        for e, k in pairs:
            owner.setdefault(k, []).append(e)
            by_engine.setdefault(e, []).append(ages.get(k))
        held_names = set(st.get("capped") or []) | {fn for fn, _ in (st.get("anomaly_held") or []) if isinstance(fn, str)}
        two_slots = sorted(e for e, a in by_engine.items() if missed_two_slots(a))
        r.log("SILENT engines - ALL outputs 54 h - 7 d old (Thu Dec 3: 38; Mon Nov 30: 91 after a weekend; a Sunday should read 60-110): %d" % len(two_slots))
        if len(two_slots) > 120:
            r.warn("%d engines silent two daily slots on a Sunday morning (Mon Nov 30 read 91 after a weekend) - check the list below for a daily engine that stopped" % len(two_slots))
        for e in sorted(two_slots, key=lambda e: -min(x for x in by_engine[e] if x is not None))[:80]:
            a = [x for x in by_engine[e] if x is not None]
            r.log("  %s%s: %d output(s) %.0f-%.0f h" % (e.replace("justhodl-", ""), " [HELD]" if e in held_names else "", len(a), min(a), max(a)))
        facts["engines_missed_two_slots"] = len(two_slots)
        fresh_engines = sorted(e for e, a in by_engine.items() if any(x is not None and x < FRESH_H for x in a))
        r.log("engines with at least one output < 30 h: %d of %d (Thu Dec 3: 711 of 807; Mon Nov 30: 637 of 797)" % (len(fresh_engines), len(by_engine)))
        facts["engines_fresh"] = len(fresh_engines)
        stale_keys = sorted((k for k, a in ages.items() if a is not None and FRESH_H <= a < DEAD_H), key=lambda k: ages[k])
        r.log("STALE 30h-7d (%d), youngest 40: %s" % (len(stale_keys), ", ".join("%s %.0fh" % (k.replace("data/", ""), ages[k]) for k in stale_keys[:40])))
        dead = [k for k, a in ages.items() if a is not None and a >= DEAD_H]
        newly_dead = sorted((k for k in dead if ages[k] < DEAD_H + 72.1), key=lambda k: ages[k])   # three days since ops 7197
        r.log("DEAD >=7d (%d); crossed the line since the Dec 3 run (%d): %s" % (len(dead), len(newly_dead), ", ".join(
            "%s %.0fh<-%s" % (k.replace("data/", ""), ages[k], ",".join(owner[k])[:30]) for k in newly_dead[:40])))
        facts["newly_dead"] = len(newly_dead)
        if newly_dead:
            r.warn("%d declared output(s) crossed the 7-day line since the Dec 3 run (Dec 3 crossed: none; the standing dead set is cryptoquant, imf-full, feed-catalog, 10kq-filings, ici-flows, portfolio/snapshot): %s" % (len(newly_dead), ", ".join(
                "%s<-%s" % (k.replace("data/", ""), ",".join(owner[k])[:30]) for k in newly_dead[:20])))
        missing = [k for k, a in ages.items() if a is None]
        r.log("MISSING objects (%d): %s" % (len(missing), ", ".join("%s<-%s" % (k.replace("data/", ""), ",".join(owner[k])[:40]) for k in missing[:40])))
        r.log("watched outputs (desks, banks, monitors):")
        for key, age, size in map(head, WATCH):
            if age is None:
                r.warn("  %s: missing" % key)
            else:
                r.log("  %s: %.1f h old (%d B) -> %s" % (key, age, size, tier(age)))
                facts[key.replace("data/", "").replace("_health/", "").replace("/", "_").replace(".json", "") + "_age_h"] = round(age, 1)

        r.section("E. FMP bandwidth hold (walker + bank manifests) - both read clear Nov 25 through Dec 3")
        for key in FMP_MANIFESTS:
            try:
                obj = s3.get_object(Bucket=LIVE, Key=key)
                man = json.loads(obj["Body"].read() or b"{}")
                age = (now - obj["LastModified"]).total_seconds() / 3600
                hold = man.get("hold") or man.get("bandwidth_hold") or {}
                until = hold.get("until") if isinstance(hold, dict) else hold
                until_dt = None
                if isinstance(until, (int, float)):
                    until_dt = datetime.fromtimestamp(float(until), tz=timezone.utc)
                elif isinstance(until, str) and until:
                    try:
                        until_dt = datetime.fromisoformat(until.replace("Z", "+00:00"))
                    except ValueError:
                        until_dt = None
                held = bool(until_dt and until_dt > now)
                summary = {k: man.get(k) for k in ("version", "key_status", "last_run", "last_ok", "symbols", "cursor", "written", "refused", "status") if man.get(k) is not None}
                r.log("%s (%.1f h old): held %s until %s | %s" % (key, age, held, until_dt.isoformat() if until_dt else None, redact(json.dumps(summary, default=str))[:500]))
                facts["fmp_hold_" + key.split("/")[2]] = ("held until %s" % until_dt.isoformat()) if held else "clear"
                if held:
                    r.warn("  %s self-held again (FMP 429 Bandwidth Limit Reach) - it read clear Nov 25 through Dec 3" % key.split("/")[2])
            except Exception as exc:  # noqa: BLE001
                r.warn("%s unreadable: %s: %s" % (key, type(exc).__name__, redact(str(exc))[:160]))

        r.section("F. justhodl-fleet-error-monitor 1.3.0 - its latest own output (read-only)")
        try:
            obj = s3.get_object(Bucket=LIVE, Key=MONITOR_KEY)
            doc = json.loads(obj["Body"].read() or b"{}")
            age = (now - obj["LastModified"]).total_seconds() / 3600
            dlq = doc.get("dlq") or {}
            alerts = doc.get("alerts") or doc.get("raised") or []
            r.log("%s (%.1f h old): version %s | scanned %s | detected %s | raised %s | dlq %s | sns_sent %s telegram_sent %s" % (
                MONITOR_KEY, age, doc.get("version"), doc.get("scanned") or doc.get("functions_scanned"), doc.get("detected"),
                len(alerts) if isinstance(alerts, list) else alerts, redact(json.dumps(dlq, default=str))[:200], doc.get("sns_sent"), doc.get("telegram_sent")))
            for a in (alerts if isinstance(alerts, list) else [])[:10]:
                r.log("  alert: %s" % redact(json.dumps(a, default=str))[:300])
            facts["monitor_age_h"] = round(age, 1)
            facts["monitor_dlq_visible"] = dlq.get("visible") if isinstance(dlq, dict) else None
            if age > 30.0:
                r.warn("  monitor output is %.1f h old - its daily 03:39 UTC slot should have rewritten it" % age)
        except Exception as exc:  # noqa: BLE001
            r.warn("%s unreadable: %s: %s" % (MONITOR_KEY, type(exc).__name__, redact(str(exc))[:160]))

        r.section("G. the Sovereign desk research state + Repo desk / OFR bank outputs (ages only, first 60 keys per prefix)")
        for prefix in REPO_DESK_PREFIXES:
            try:
                resp = s3.list_objects_v2(Bucket=LIVE, Prefix=prefix, MaxKeys=60)
                objs = resp.get("Contents") or []
                if not objs:
                    r.log("%s: no objects" % prefix)
                    continue
                newest = max(objs, key=lambda o: o["LastModified"])
                oldest = min(objs, key=lambda o: o["LastModified"])
                r.log("%s: %d object(s)%s | newest %s %.1f h | oldest %s %.1f h" % (
                    prefix, len(objs), "+" if resp.get("IsTruncated") else "", newest["Key"].split("/")[-1][:50],
                    (now - newest["LastModified"]).total_seconds() / 3600, oldest["Key"].split("/")[-1][:50], (now - oldest["LastModified"]).total_seconds() / 3600))
                facts["repo_" + prefix.split("/")[-1] + "_newest_h"] = round((now - newest["LastModified"]).total_seconds() / 3600, 1)
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s: %s" % (prefix, type(exc).__name__, redact(str(exc))[:160]))

        r.section("H. capital-structure refresh control (read-only; the scheduled workflow is red by design while status is 'failed')")
        try:
            obj = s3.get_object(Bucket=LIVE, Key=CAPSTRUCT_CONTROL)
            ctl = json.loads(obj["Body"].read() or b"{}")
            age_d = (now - obj["LastModified"]).total_seconds() / 86400
            r.log("control %.1f d old: contract %s | status %s | started %s | failed_at %s | error_type %s | active_phase %s | completed %s | review %s" % (
                age_d, ctl.get("contract"), ctl.get("status"), ctl.get("started_at"), ctl.get("failed_at"), ctl.get("error_type"),
                ctl.get("active_phase"), ctl.get("completed_phases"), redact(json.dumps(ctl.get("review") or {}, default=str))[:300]))
            facts["capstruct_status"] = ctl.get("status")
            facts["capstruct_failed_at"] = ctl.get("failed_at")
            if ctl.get("status") == "failed":
                r.warn("capital-structure control still 'failed' (since %s) - every scheduled plan stops at 04:46 UTC until release_failed_control "
                       "runs with an ops number and a review note (Khalid's call; this run does not release it)" % ctl.get("failed_at"))
        except Exception as exc:  # noqa: BLE001
            r.warn("capital-structure control unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        r.section("I. statement-source-refresh journals of the red runs (Dec 4 47440921377, Dec 5 47577128092) - read-only")
        import hashlib
        SSR_PREFIX = "audit-private/20260909-originals/financial-statement-research/requests/"
        def jkey(request_id, label):
            return SSR_PREFIX + hashlib.sha256((request_id + ":" + label).encode()).hexdigest() + ".json"
        def sslabel(url):
            tail = url.split("?", 1)[0].rsplit("/", 2)[-2:]
            q = dict(p.split("=", 1) for p in url.split("?", 1)[1].split("&") if "=" in p) if "?" in url else {}
            return "/".join(tail) + " " + " ".join("%s=%s" % (k, v) for k, v in sorted(q.items()) if k.lower() not in ("apikey", "key", "token"))[:80]
        for run_id in ("47440921377", "47577128092"):
            rid = "scheduled-accounting-source:" + run_id
            try:
                obj = s3.get_object(Bucket=LIVE, Key=jkey(rid, "refresh"))
                j = json.loads(obj["Body"].read() or b"{}")
                errs = j.get("source_errors") or {}
                r.log("run %s: journal status %s | started %s | captures %d | source_errors %d | error_type %s | universe %s" % (
                    run_id, j.get("status"), j.get("started_at"), len(j.get("captures") or {}), len(errs), j.get("error_type"),
                    redact(json.dumps(j.get("universe"), default=str))[:120]))
                facts["ssr_%s_status" % run_id] = "%s/%d captures/%d errors" % (j.get("status"), len(j.get("captures") or {}), len(errs))
                codes = Counter()
                for url, et in list(errs.items())[:6]:
                    try:
                        pj = json.loads(s3.get_object(Bucket=LIVE, Key=jkey(rid, url))["Body"].read() or b"{}")
                        hdr = pj.get("headers") or {}
                        codes[pj.get("http_status")] += 1
                        r.log("  %s -> %s | status %s | http %s | requested %s received %s | ratelimit %s/%s reset %s | content-type %s" % (
                            sslabel(url), et, pj.get("status"), pj.get("http_status"), pj.get("requested_at"), pj.get("received_at"),
                            hdr.get("x-ratelimit-remaining"), hdr.get("x-ratelimit-limit"), hdr.get("x-ratelimit-reset"), hdr.get("content-type")))
                        orig = pj.get("original") or {}
                        if isinstance(orig, dict) and orig.get("key"):
                            try:
                                body = s3.get_object(Bucket=LIVE, Key=orig["key"])["Body"].read(400)
                                r.log("    body: %s" % redact(body.decode("utf-8", "replace").replace("\n", " "))[:300])
                            except Exception as exc:  # noqa: BLE001
                                r.log("    body unreadable: %s" % type(exc).__name__)
                    except Exception as exc:  # noqa: BLE001
                        r.log("  %s -> %s | per-request journal unreadable: %s" % (sslabel(url), et, type(exc).__name__))
                facts["ssr_%s_http" % run_id] = json.dumps(dict(codes))
            except Exception as exc:  # noqa: BLE001
                r.warn("run %s: main journal unreadable: %s: %s" % (run_id, type(exc).__name__, redact(str(exc))[:160]))

        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("read-only; nothing changed, nothing released, nothing re-invoked")
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
