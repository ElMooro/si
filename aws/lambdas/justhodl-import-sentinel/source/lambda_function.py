"""justhodl-import-sentinel v1.0 — the import pipelines' pulse monitor

ops 4576 (Khalid: "data import on data.html has been hitting so many
hiccups — monitor it continuously and fix bugs"). Every 10 minutes this
engine reads the ground truth of every import pipeline, classifies it,
heals the classes that are SAFE to heal, and publishes one honest
payload the Data hub can show.

CLASSIFICATION (per pipeline)
  OK / RUNNING            fresh progress or complete
  STALLED                 walking but no state movement beyond budget
  WEDGED                  lease held in the future yet state stale past
                          budget — the holder crashed (pre-v2.1 class)
  BLOCKED / KEY_INVALID   403 / dead key — NEVER auto-kicked (the
                          dual-crawler 403 incident rule)
  ACTION_REQUIRED         needs Khalid (key rotation, vendor block)

REMEDIATION ALLOWLIST — only what is provably safe:
  * FRED scoped import: clear a wedged lease, then ONE async kick
    (InvocationType=Event queues cleanly even when the single
    concurrency slot is busy — the 4575 lesson: a RequestResponse
    TooManyRequests means "already running", which is the single-flight
    system WORKING, not an error)
  * FRED expansion: when scoped status is COMPLETE*, key healthy, no
    403, throttles quiet → set /justhodl/fred/expand-all=1 exactly once
    (Khalid's standing order: most popular first, then the rest). The
    same AIMD/lease machinery carries the wider scope.
Everything else is report-only in v1 — SDMX walkers and the catalog are
classified and surfaced, never blind-kicked.

OUTPUT data/import-health.json — pipelines, velocity/ETA for the FRED
drain, last 100 incidents, actions taken this sweep.
"""
import json
import time
from datetime import datetime, timedelta, timezone

import boto3
import chain_guard  # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
from botocore.config import Config

REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/import-health.json"
FRED_FN = "justhodl-fred-catalog"
FRED_STATE = "data/_state/fred-scoped-import.json"
FRED_BUDGET_S = 780

s3 = boto3.client("s3", region_name=REGION)
lam = chain_guard.lambda_client(region_name=REGION, config=Config(read_timeout=20, retries={"max_attempts": 1}))
ssm = boto3.client("ssm", region_name=REGION)
cw = boto3.client("cloudwatch", region_name=REGION)

SDMX = ("eurostat", "oecd", "statcan", "bis", "ecb")


DEAD_LANE_H = 48   # a data lane silent this long is not merely slow
# Lanes that write their state less often by design, and how long they may be quiet (hours). fund-owners writes only when
# the SEC posts a new quarterly archive; imf-full runs once a week; institutions waits for new filings, none at weekends.
LANE_MAX_H = {"fund-owners": 110 * 24, "imf-full": 8 * 24, "institutions": 4 * 24}


def lane_limit(name):
    return LANE_MAX_H.get(name, DEAD_LANE_H)




def read_json(key):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:
        return None


def age_min(iso):
    if not iso:
        return None
    try:
        d = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return round((datetime.now(timezone.utc) - d).total_seconds() / 60, 1)
    except Exception:
        return None


def knob(name, default=None):
    try:
        return ssm.get_parameter(Name=name)["Parameter"]["Value"]
    except Exception:
        return default


def cw_sum(metric, minutes=15):
    try:
        end = datetime.now(timezone.utc)
        r = cw.get_metric_statistics(
            Namespace="AWS/Lambda", MetricName=metric,
            Dimensions=[{"Name": "FunctionName", "Value": FRED_FN}],
            StartTime=end - timedelta(minutes=minutes), EndTime=end,
            Period=60, Statistics=["Sum"])
        return int(sum(p["Sum"] for p in r.get("Datapoints", [])))
    except Exception:
        return None


def classify_fred(st, throttles):
    if not st:
        return "NO_STATE", "state file absent"
    status = str(st.get("status") or "")
    a = age_min(st.get("updated_at"))
    lease = st.get("lease_until") or 0
    now = time.time()
    if status == "KEY_INVALID":
        return "ACTION_REQUIRED", ("FRED key dead — drop the rotated key "
                                   "into SSM /justhodl/fred-api-key; the "
                                   "walk self-heals on rotation")
    if st.get("blocked_at") and (age_min(st.get("blocked_ts")) or 9e9) < 240:
        return "BLOCKED_403", ("FRED 403 within 4h — hands off per the "
                               "dual-crawler incident rule: %s"
                               % str(st.get("blocked_at"))[:80])
    if status.startswith("COMPLETE"):
        return "COMPLETE", status
    if status == "walking":
        if a is not None and a <= 15:
            return "RUNNING", "checkpoint %.0f min ago" % a
        if lease > now:
            if a is not None and a > (FRED_BUDGET_S / 60 + 8):
                return "WEDGED", ("lease held %.0fs into the future but "
                                  "state %.0f min stale — holder crashed"
                                  % (lease - now, a))
            return "RUNNING", "lease live, awaiting next checkpoint"
        if a is not None and a > 20:
            return "STALLED", "lease free, state %.0f min stale" % a
        return "RUNNING", "recent"
    return status or "UNKNOWN", "status=%s age=%s" % (status, a)


def classify_sdmx(name, st):
    if not st:
        return "NO_STATE", "state file absent"
    status = str(st.get("status") or st.get("phase") or "")
    a = age_min(st.get("updated_at") or st.get("as_of"))
    n_fail = len(st.get("failures") or {})
    done = st.get("n_done") or st.get("done") or st.get("n_imported")
    if isinstance(done, (list, tuple, set, dict)):
        done = len(done)          # walkers store done as the id list
    total = st.get("n_total")
    if isinstance(total, (list, tuple, set, dict)):
        total = len(total)
    if "COMPLETE" in status.upper() or (
            isinstance(done, (int, float))
            and isinstance(total, (int, float))
            and total > 0 and done >= total):
        return "COMPLETE", "%s/%s%s" % (done, total,
                                        (", %d source-side failures"
                                         % n_fail) if n_fail else "")
    if a is not None and a > 24 * 60:
        return "STALLED", "no movement in %.0f h (%s/%s)" % (a / 60, done, total)
    if status:
        return "RUNNING", "%s — %s/%s" % (status, done, total)
    return "UNKNOWN", "unrecognized state shape"


def lambda_handler(event=None, context=None):
    t0 = time.time()
    prev = read_json(OUT_KEY) or {}
    # ops 5056: incidents were carried forward and truncated to 100 but
    # never aged, so five entries from 2026-08-10 were still being
    # reported as "5 incidents logged" twenty days later. A log that only
    # ever grows stops meaning anything. Keep 14 days.
    now = datetime.now(timezone.utc)      # ops 5111: was undefined here (NameError on every run since ops 5056)
    _cut = (now - timedelta(days=14)).isoformat()
    incidents = [i for i in (prev.get("incidents") or [])[:100]
                 if str(i.get("at") or "") >= _cut]
    prev_fred = (prev.get("velocity") or {})
    actions = []
    pipelines = []
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")

    def incident(pipe, kind, detail):
        incidents.insert(0, {"at": now_iso, "pipeline": pipe,
                             "kind": kind, "detail": detail[:200]})

    # ── FRED ──────────────────────────────────────────────────────────
    st = read_json(FRED_STATE)
    throttles = cw_sum("Throttles")
    errors = cw_sum("Errors")
    status, detail = classify_fred(st, throttles)
    fred = {"name": "fred", "status": status, "detail": detail,
            "age_min": age_min((st or {}).get("updated_at")),
            "scope": (st or {}).get("import_scope") or "scoped_7_roots",
            "engine_version": (st or {}).get("engine_version"),
            "imported": (st or {}).get("series_imported"),
            "queue_total": (st or {}).get("queue_total"),
            "queue_cursor": (st or {}).get("queue_cursor"),
            "rate_rpm": (st or {}).get("rate_rpm"),
            "throttles_15m": throttles, "errors_15m": errors,
            "last_crash": next((k + ": " + v for k, v in reversed(list(
                ((st or {}).get("errors") or {}).items()))
                if k.startswith("_crash_")), None)}

    # velocity + ETA from the previous sweep's snapshot
    velocity = {"at": now_iso, "imported": fred["imported"],
                "cursor": fred["queue_cursor"]}
    try:
        dt_h = (age_min(prev_fred.get("at")) or 0) / 60.0
        d_imp = (fred["imported"] or 0) - (prev_fred.get("imported") or 0)
        if dt_h > 0.05 and d_imp >= 0:
            rate_h = d_imp / dt_h
            fred["series_per_hour"] = round(rate_h, 1)
            remaining = ((fred["queue_total"] or 0)
                         - (fred["queue_cursor"] or 0))
            if rate_h > 1 and remaining > 0:
                fred["eta_hours"] = round(remaining / rate_h, 1)
    except Exception:
        pass

    # ── remediation (allowlisted) ─────────────────────────────────────
    if status == "WEDGED" and st is not None:
        st["lease_until"] = 0
        try:
            s3.put_object(Bucket=BUCKET, Key=FRED_STATE,
                          Body=json.dumps(st, default=str).encode(),
                          ContentType="application/json")
            actions.append("fred: cleared wedged lease")
            incident("fred", "auto_heal", "wedged lease cleared")
            status = "STALLED"
        except Exception as e:
            incident("fred", "heal_failed", "lease clear: %s" % e)
    if status == "STALLED":
        try:
            lam.invoke(FunctionName=FRED_FN, InvocationType="Event",
                       Payload=json.dumps({"phase": "scoped_import",
                                           "kicked_by": "import-sentinel"}
                                          ).encode())
            actions.append("fred: async kick queued (Event invoke — "
                           "queues cleanly even when the slot is busy)")
            incident("fred", "auto_heal", "stalled — async kick queued")
        except Exception as e:
            incident("fred", "heal_failed", "kick: %s" % str(e)[:120])

    # ── expansion trigger (Khalid's standing order) ───────────────────
    expand = knob("/justhodl/fred/expand-all", "0")
    fred["expand_all_knob"] = expand
    if (status == "COMPLETE" and expand != "1"
            and fred["scope"] == "scoped_7_roots"
            and (throttles or 0) < 5
            and not str((st or {}).get("status")) == "KEY_INVALID"):
        try:
            ssm.put_parameter(Name="/justhodl/fred/expand-all",
                              Value="1", Type="String", Overwrite=True)
            lam.invoke(FunctionName=FRED_FN, InvocationType="Event",
                       Payload=json.dumps({"phase": "scoped_import",
                                           "kicked_by":
                                               "sentinel-expansion"}
                                          ).encode())
            actions.append("fred: scoped set COMPLETE — expand-all=1 set, "
                           "full-catalog walk kicked (popularity-desc, "
                           "same rate discipline)")
            incident("fred", "expansion",
                     "scoped COMPLETE → full catalog started")
        except Exception as e:
            incident("fred", "expansion_failed", str(e)[:150])
    pipelines.append(fred)

    # ── NY Fed — priority #2 (Khalid): the deep family (rates history /
    # markets+PD worklist / repo-op history) reads as one pipeline right
    # behind FRED. Shape-tolerant, evidence-first.
    try:
        ny = {"name": "nyfed", "status": "OK", "detail": ""}
        parts = []
        try:
            ls = s3.get_object(Bucket=BUCKET,
                               Key="data/warm/nyfed/latest-summary.json")
            age_h = (datetime.now(timezone.utc)
                     - ls["LastModified"]).total_seconds() / 3600
            parts.append("rates %.1fh" % age_h)
            if age_h > 30:
                ny["status"] = "STALLED"
        except Exception:
            parts.append("rates absent")
            ny["status"] = "STALLED"
        try:
            pdst = json.loads(s3.get_object(
                Bucket=BUCKET,
                Key="data/warm/nyfed-markets/pd-state.json")
                ["Body"].read())
            wl = (pdst.get("worklist") or pdst.get("timeseries")
                  or pdst.get("keys") or [])
            done = (pdst.get("done") or [])
            cur = pdst.get("cursor")
            n_t = len(wl) or pdst.get("n_total") or 0
            n_d = (cur if isinstance(cur, int)
                   else len(done)) or pdst.get("n_done") or 0
            parts.append("pd %s/%s" % (n_d, n_t or "?"))
            if n_t and n_d < n_t:
                if ny["status"] == "OK":
                    ny["status"] = "RUNNING"
        except Exception:
            parts.append("pd state absent")
        try:
            rp = s3.list_objects_v2(
                Bucket=BUCKET,
                Prefix="data/warm/nyfed-markets/rp-")
            newest = max((o["LastModified"]
                          for o in rp.get("Contents", [])),
                         default=None)
            if newest:
                age_h = (datetime.now(timezone.utc)
                         - newest).total_seconds() / 3600
                parts.append("repo %.1fh" % age_h)
                if age_h > 30 and ny["status"] == "OK":
                    ny["status"] = "STALLED"
            else:
                parts.append("repo history absent")
        except Exception:
            pass
        ny["detail"] = " · ".join(parts)
        pipelines.append(ny)
    except Exception as _e:
        pipelines.append({"name": "nyfed", "status": "UNKNOWN",
                          "detail": str(_e)[:80]})

    # ── SDMX walkers + phase-1 tree + catalog freshness ───────────────
    for name in SDMX:
        stx = read_json("data/_state/sdmx-walk-%s.json" % name)
        stt, det = classify_sdmx(name, stx)
        if name == "ecb" and stt == "NO_STATE":
            # ops 4893: the historical 406 was the CATALOG call only
            # (Accept: application/xml refused by the structure
            # endpoint) — fixed by porting the ciss-stress access
            # pattern. NO_STATE now just means the walk hasn't landed
            # yet; check justhodl-ecb-full-catalog output first.
            det = (det + " — ecb walk state absent; catalog dependency "
                   "data/warm/ecb/catalog.json.gz (rebuilt ops 4893)"
                   )[:180]
        pipelines.append({"name": "sdmx-" + name, "status": stt,
                          "detail": det,
                          "age_min": age_min((stx or {}).get("updated_at")
                                             if stx else None)})
    # ── Census Bureau EITS walker (ops 4944) ─────────────────────────
    cst = read_json("data/warm/census-us/_state/state.json")
    if not cst:
        pipelines.append({"name": "census-us", "status": "NO_STATE",
                          "detail": "walker state absent — first run "
                                    "pending", "age_min": None})
    else:
        c_age = age_min(cst.get("updated_at"))
        c_ph = cst.get("phase")
        c_det = "%s %s/%s datasets · %s rows" % (
            c_ph, cst.get("n_done"), cst.get("n_total"),
            cst.get("rows_total"))
        if c_ph == "COMPLETE":
            c_st = "COMPLETE" if (c_age or 9e9) < 26 * 60 else "STALE"
        elif (c_age or 9e9) > 45:
            c_st = "STALLED"
            # allowlisted heal: ONE async kick, same discipline as the
            # FRED kick above — never on key/403 classes.
            try:
                lam.invoke(FunctionName="justhodl-census-us",
                           InvocationType="Event",
                           Payload=json.dumps(
                               {"kicked_by": "import-sentinel"}
                           ).encode())
                actions.append("census-us: async kick queued")
                incident("census-us", "auto_heal",
                         "stalled — async kick queued")
            except Exception as e:
                incident("census-us", "heal_failed", str(e)[:120])
        else:
            c_st = "RUNNING"
        if len(cst.get("failures") or {}):
            c_det += " · %d source failures logged" % len(
                cst["failures"])
        pipelines.append({"name": "census-us", "status": c_st,
                          "detail": c_det[:160], "age_min": c_age})

    cat = read_json("data/provider-catalog.json")
    # ops 5073: DEAD-LANE DETECTION. Five of the fleet's largest gaps --
    # census-us, boj-full, gdelt-full, repo, fundamental-census -- were
    # not slow, throttled or refused. They had no trigger, or one that
    # had stopped firing, and sat idle for between 4 and 16 days while
    # their state documents looked perfectly healthy. Nothing checked,
    # which is exactly why nobody noticed.
    #
    # Staleness is the right signal because it is agnostic about cause:
    # an untriggered lane, a crashed lane and a throttled lane all stop
    # writing state. One HEAD per provider, no EventBridge or CloudWatch
    # calls, so it is cheap enough to run every sweep.
    try:
        provs, kw = [], {"Bucket": BUCKET, "Prefix": "data/warm/",
                         "Delimiter": "/"}
        while True:
            rr = s3.list_objects_v2(**kw)
            provs += [x["Prefix"] for x in rr.get("CommonPrefixes", [])]
            if not rr.get("IsTruncated"):
                break
            kw["ContinuationToken"] = rr.get("NextContinuationToken")
        stale, checked = [], 0
        for pref in provs:
            newest = None
            try:
                rr = s3.list_objects_v2(Bucket=BUCKET,
                                        Prefix=pref + "_state/",
                                        MaxKeys=40)
            except Exception:
                continue
            for o in rr.get("Contents", []):
                if newest is None or o["LastModified"] > newest:
                    newest = o["LastModified"]
            if newest is None:
                continue
            checked += 1
            age_h = (now - newest).total_seconds() / 3600.0
            lane = pref.split("/")[-2]
            if age_h > lane_limit(lane):
                stale.append((lane, round(age_h, 1)))
        stale.sort(key=lambda x: -x[1])
        if stale:
            pipelines.append({
                "name": "dead-lanes",
                "status": "ACTION_REQUIRED" if stale[0][1] > 168
                          else "STALE",
                "detail": ("%d lane(s) have not written state within their own limit (%dh unless slower by design): %s"
                           % (len(stale), DEAD_LANE_H,
                              ", ".join("%s %.0fh" % (n, a)
                                        for n, a in stale[:6])))})
        else:
            pipelines.append({
                "name": "dead-lanes", "status": "OK",
                "detail": "all %d lanes wrote state within %dh, or within their own slower cycle"
                          % (checked, DEAD_LANE_H)})
    except Exception as e:
        pipelines.append({"name": "dead-lanes", "status": "UNKNOWN",
                          "detail": str(e)[:110]})

    pipelines.append({"name": "provider-catalog",
                      "status": ("OK" if cat and (age_min(
                          cat.get("as_of") or cat.get("generated_at"))
                          or 9e9) < 26 * 60 else "STALE"),
                      "detail": "hub index freshness",
                      "age_min": age_min((cat or {}).get("as_of")
                                         or (cat or {}).get("generated_at"))})

    order = {"ACTION_REQUIRED": 0, "BLOCKED_403": 1, "BLOCKED": 1,
             "KEY_INVALID": 0, "WEDGED": 2, "STALLED": 3, "STALE": 4,
             "NO_STATE": 5, "UNKNOWN": 6, "RUNNING": 7, "COMPLETE": 8,
             "OK": 9}
    worst = min(pipelines, key=lambda p: order.get(p["status"], 6))
    overall = ("HEALTHY" if order.get(worst["status"], 6) >= 7
               else ("DEGRADED" if order.get(worst["status"], 6) >= 2
                     else "ACTION_REQUIRED"))

    out = {"engine": "import-sentinel", "version": "1.0.1",
           "generated_at": now_iso,
           "duration_s": round(time.time() - t0, 1),
           "overall": overall, "worst": worst["name"],
           "pipelines": pipelines,
           "velocity": velocity,
           "actions_this_sweep": actions,
           "incidents": incidents[:100],
           "remediation_allowlist": [
               "fred: wedged-lease clear", "fred: stalled async kick",
               "fred: expansion flip on scoped COMPLETE"],
           "rule": ("403/KEY_INVALID are never auto-kicked; Event "
                    "invokes only (queue cleanly at RC=1); every action "
                    "logged as an incident")}
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json",
                  CacheControl="public, max-age=60")
    print("[sentinel] %s worst=%s actions=%d fred=%s(%s) %.1fs"
          % (overall, worst["name"], len(actions), fred["status"],
             fred.get("detail", "")[:60], time.time() - t0))
    return {"statusCode": 200,
            "body": json.dumps({"overall": overall,
                                "fred": fred["status"],
                                "actions": actions})}
