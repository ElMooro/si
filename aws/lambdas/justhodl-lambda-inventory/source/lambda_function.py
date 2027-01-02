"""justhodl-lambda-inventory — SPEC D1+D2+D3 (ops 4429).

A living map of the 785-lambda fleet. Daily 06:00 UTC it walks the AWS
Lambda/EventBridge APIs and writes:

  data/audit/lambda-inventory.json      D1  memory, timeout, runtime, schedules,
                                            env-var KEY NAMES (never values),
                                            last-modified, code size
  data/audit/lambda-config-issues.json  D2  flags: <1024MB memory, no schedule,
                                            hardcoded model IDs in env, empty
                                            env values, very short timeouts
  data/audit/lambda-health.json         D3  DEAD detection — any SCHEDULED
                                            function with zero log events in
                                            24h+ is flagged, with its last
                                            seen timestamp

D3 is what stops the class of failure Khalid already hit: the mechanical bot
tried to restart a ghost lambda and crashed with ResourceNotFoundException.
The inventory is the source of truth the restart guard (D5) checks against.
"""
import json
import os
import re
from datetime import datetime, timezone, timedelta

import boto3
from botocore.config import Config

REGION = "us-east-1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
lam = boto3.client("lambda", region_name=REGION,
                   config=Config(read_timeout=60, retries={"max_attempts": 2}))
ev = boto3.client("events", region_name=REGION)
logs = boto3.client("logs", region_name=REGION)
s3 = boto3.client("s3", region_name=REGION)

MODEL_ID_RE = re.compile(r"(claude|gpt|gemini|glm|sonar)[-\w.]*", re.I)
SECRET_KEYS = ("KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL")


def _now():
    return datetime.now(timezone.utc)


def _put(key, obj):
    s3.put_object(Bucket=BUCKET, Key=key,
                  Body=json.dumps(obj, default=str).encode(),
                  ContentType="application/json", CacheControl="no-cache")


DAYS = ("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT")          # EventBridge counts Sunday as 1
MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")


def _field(text, low, high, names=()):
    """One EventBridge cron field as a set of numbers; None when it uses a form this reader does not know."""
    out = set()
    for part in text.upper().split(","):
        body, _, step = part.partition("/")
        ends = body.split("-")
        try:
            nums = [names.index(e) + low if e in names else int(e) for e in ends if e not in ("*", "?")]
            step = int(step) if step else 0
        except ValueError:
            return None
        if body in ("*", "?"):
            a, b = low, high
        elif len(nums) == 2:
            a, b = nums
        elif len(nums) == 1:
            a, b = nums[0], (high if step else nums[0])
        else:
            return None
        if a > b or a < low or b > high:
            return None
        out.update(range(a, b + 1, step or 1))
    return out


def due_since(expression, since, now):
    """Did this schedule have a start between `since` and `now` (UTC)?  A form that cannot be read counts as due, so
    a silent engine is never excused by mistake."""
    text = str(expression or "").strip()
    m = re.fullmatch(r"rate\((\d+) (minute|hour|day)s?\)", text)
    if m:                                       # the phase of a rate is not published: longer than the window = not known to be due
        return int(m.group(1)) * {"minute": 1, "hour": 60, "day": 1440}[m.group(2)] <= (now - since).total_seconds() / 60
    m = re.fullmatch(r"cron\((\S+) (\S+) (\S+) (\S+) (\S+) (\S+)\)", text)
    if not m:
        return True
    mins, hours = _field(m.group(1), 0, 59), _field(m.group(2), 0, 23)
    dom, month = _field(m.group(3), 1, 31), _field(m.group(4), 1, 12, MONTHS)
    dow, year = _field(m.group(5), 1, 7, DAYS), _field(m.group(6), 1970, 2199)
    if None in (mins, hours, dom, month, dow, year):
        return True
    t = since.replace(second=0, microsecond=0) + timedelta(minutes=1)
    while t <= now:
        if (t.minute in mins and t.hour in hours and t.day in dom and t.month in month
                and (t.isoweekday() % 7) + 1 in dow and t.year in year):
            return True
        t += timedelta(minutes=1)
    return False


def quiet_kind(schedules, since, now):
    """Why a scheduled engine left no log line: 'switched_off', 'not_due' (weekly or set-day) or 'dead'."""
    on = [r for r in schedules if r.get("state") != "DISABLED"]
    if not on:
        return "switched_off"
    return "dead" if any(due_since(r.get("schedule"), since, now) for r in on) else "not_due"


def lambda_handler(event, context):
    # ── D1: inventory ──
    fns, tok = [], None
    while True:
        kw = {"MaxItems": 50}
        if tok:
            kw["Marker"] = tok
        r = lam.list_functions(**kw)
        fns += r.get("Functions", [])
        tok = r.get("NextMarker")
        if not tok:
            break

    # schedules: one pass over rules, mapping target arn -> rule
    sched = {}
    try:
        rtok = None
        while True:
            kw = {"Limit": 100}
            if rtok:
                kw["NextToken"] = rtok
            rr = ev.list_rules(**kw)
            for rule in rr.get("Rules", []):
                try:
                    tg = ev.list_targets_by_rule(Rule=rule["Name"],
                                                 Limit=20).get("Targets", [])
                except Exception:
                    continue
                for t in tg:
                    arn = t.get("Arn", "")
                    if ":function:" in arn:
                        fn = arn.split(":function:")[-1].split(":")[0]
                        sched.setdefault(fn, []).append({
                            "rule": rule["Name"],
                            "schedule": rule.get("ScheduleExpression"),
                            "state": rule.get("State")})
            rtok = rr.get("NextToken")
            if not rtok:
                break
    except Exception as e:
        print("rule scan partial:", str(e)[:120])

    inventory, issues = {}, []
    for f in fns:
        name = f["FunctionName"]
        envv = (f.get("Environment", {}) or {}).get("Variables", {}) or {}
        env_keys = sorted(envv.keys())          # names only, never values
        rules = sched.get(name, [])
        rec = {
            "name": name, "runtime": f.get("Runtime"),
            "memory_mb": f.get("MemorySize"), "timeout_s": f.get("Timeout"),
            "code_size_kb": round(f.get("CodeSize", 0) / 1024, 1),
            "last_modified": f.get("LastModified"),
            "handler": f.get("Handler"), "state": f.get("State"),
            "schedules": rules, "scheduled": bool(rules),
            "env_key_count": len(env_keys),
            "env_keys": [k for k in env_keys
                         if not any(s in k.upper() for s in SECRET_KEYS)],
            "secret_env_keys": [k for k in env_keys
                                if any(s in k.upper() for s in SECRET_KEYS)],
        }
        inventory[name] = rec

        # ── D2: config completeness ──
        probs = []
        if (f.get("MemorySize") or 0) < 1024:
            probs.append(f"memory {f.get('MemorySize')}MB < 1024")
        if not rules and name.startswith("justhodl"):
            probs.append("no schedule bound")
        if (f.get("Timeout") or 0) < 30:
            probs.append(f"timeout {f.get('Timeout')}s is very short")
        for k, v in envv.items():
            if v == "":
                probs.append(f"empty env value: {k}")
            elif MODEL_ID_RE.fullmatch(str(v).strip()):
                probs.append(f"hardcoded model id in env {k}={v}")
            elif str(v).rstrip().endswith("."):
                probs.append(f"trailing-dot value in {k}={v}")
        if probs:
            issues.append({"name": name, "issues": probs})

    # ── D3: DEAD detection ──
    checked_at = _now()
    window = checked_at - timedelta(hours=26)
    since = int(window.timestamp() * 1000)
    dead, not_due, switched_off, alive, unknown = [], [], [], 0, 0
    for name, rec in inventory.items():
        if not rec["scheduled"]:
            continue
        try:
            e = logs.filter_log_events(logGroupName=f"/aws/lambda/{name}",
                                       startTime=since, limit=1)
            if e.get("events"):
                alive += 1
            else:
                # half an hour of grace: a start in the last minutes may not have written its first line yet
                kind = quiet_kind(rec["schedules"], window, checked_at - timedelta(minutes=30))
                row = {"name": name, "schedules": rec["schedules"], "last_modified": rec["last_modified"]}
                if kind == "switched_off":
                    switched_off.append(dict(row, verdict="Switched off — its schedule is disabled"))
                elif kind == "not_due":
                    not_due.append(dict(row, verdict="Not due — its schedule had no start in the last 26h"))
                else:
                    dead.append(dict(row, verdict="DEAD — scheduled but no logs in 26h"))
        except logs.exceptions.ResourceNotFoundException:
            dead.append({"name": name, "schedules": rec["schedules"],
                         "verdict": "DEAD — no log group (never ran)"})
        except Exception:
            unknown += 1

    ts = _now().isoformat(timespec="seconds")
    _put("data/audit/lambda-inventory.json",
         {"generated_at": ts, "n_functions": len(inventory),
          "n_scheduled": sum(1 for r in inventory.values() if r["scheduled"]),
          "functions": inventory,
          "note": "SPEC D1 — env VALUES are never recorded, only key names."})
    _put("data/audit/lambda-config-issues.json",
         {"generated_at": ts, "n_flagged": len(issues), "issues": issues,
          "checks": ["memory<1024MB", "no schedule", "timeout<30s",
                     "empty env value", "hardcoded model id",
                     "trailing-dot value"]})
    _put("data/audit/lambda-health.json",
         {"generated_at": ts, "alive": alive, "dead": len(dead),
          "unknown": unknown, "dead_functions": dead,
          "n_not_due": len(not_due), "not_due": not_due,
          "n_switched_off": len(switched_off), "switched_off": switched_off,
          "note": "SPEC D3 — a function that had a scheduled start in the last "
                  "26h and wrote no log is DEAD; weekly ones that were not due "
                  "and switched-off ones are listed apart. This is the source of truth the restart guard (D5) "
                  "checks so the mechanical bot cannot crash on ghosts."})

    res = {"ok": True, "n_functions": len(inventory),
           "n_scheduled": sum(1 for r in inventory.values() if r["scheduled"]),
           "config_issues": len(issues), "dead": len(dead), "alive": alive}
    print(json.dumps(res))
    return {"statusCode": 200, "body": json.dumps(res)}
