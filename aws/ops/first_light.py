"""What every first-light op does before it starts a new engine once, kept in one place.

  prepare()   the function is deployed, Active and equal to its config.json; its zip holds the repo's modules byte for
              byte; its schedule is live and equal to config.json; Lambda's own retry is set to 0 (once a day means a
              failed run waits for the next day); the DEPLOYED schedule manifest gains this one schedule, with a backup
              in the private bucket. Anything unexpected stops the op before anything is run.
  start_once() one asynchronous run, watched by a key it writes.
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[2]
REGION, LIVE, PRIVATE = "us-east-1", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
MANIFEST = "config/schedule-manifest.json"


def fn_of(arn):
    return str(arn or "").split(":function:")[-1].split(":")[0]


def entries(m):
    return {(e["kind"], e["name"]): e for sec in ("rules", "schedules") for e in m.get(sec, [])}


def prepare(r, say, check, stop, fn, modules):
    import boto3
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    sch = boto3.client("scheduler", region_name=REGION)
    r.section("The function, its code, its schedule")
    try:
        cf = lam.get_function_configuration(FunctionName=fn)
    except Exception as e:                       # noqa: BLE001
        stop("%s is not deployed yet (%s): wait for deploy-lambdas, then run this op again" % (fn, type(e).__name__))
    cfg = json.loads((ROOT / "aws/lambdas" / fn / "config.json").read_text(encoding="utf-8"))
    sched = cfg["eventbridge_scheduler"]["schedule_name"]
    env = (cf.get("Environment") or {}).get("Variables", {})
    say("%s: %s, %s MB, %s s, state %s, last update %s, code changed %s" % (fn, cf.get("Runtime"), cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), cf.get("LastUpdateStatus"), str(cf.get("LastModified"))[:19]))
    if cf.get("State") != "Active" or cf.get("LastUpdateStatus") not in (None, "Successful") or cf.get("Runtime") != cfg["runtime"] or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"] \
            or cf.get("Handler") != cfg["handler"] or any(env.get(k) != v for k, v in cfg["env"].items()):
        stop("the function is not Active or differs from its config.json: nothing is run")
    if cfg.get("ephemeral_storage") and (cf.get("EphemeralStorage") or {}).get("Size") != cfg["ephemeral_storage"]:
        stop("the function's scratch disk is %s MB, config.json says %s: nothing is run" % ((cf.get("EphemeralStorage") or {}).get("Size"), cfg["ephemeral_storage"]))
    with urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60) as resp:
        zf = zipfile.ZipFile(io.BytesIO(resp.read()))
    src = ROOT / "aws/lambdas" / fn / "source"
    same = [m for m in modules if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
    if not check(len(same) == len(modules), "the function holds the repo's %d modules, byte for byte: %s" % (len(modules), same)):
        stop("the deployed code is not the repo's: wait for deploy-lambdas, then run this op again. Nothing is run")
    try:
        live = sch.get_schedule(Name=sched, GroupName="default")
    except Exception as e:                       # noqa: BLE001
        stop("the schedule %s is missing (%s)" % (sched, type(e).__name__))
    sc = cfg["eventbridge_scheduler"]
    if live.get("ScheduleExpression") != sc["cron"] or fn_of((live.get("Target") or {}).get("Arn")) != fn or live.get("State") != "ENABLED":
        stop("the live schedule differs from config.json: %s %s -> %s" % (live.get("ScheduleExpression"), live.get("State"), fn_of((live.get("Target") or {}).get("Arn"))))
    try:
        attempts = lam.get_function_event_invoke_config(FunctionName=fn).get("MaximumRetryAttempts")
    except Exception:                            # noqa: BLE001 - none set: Lambda's default is two retries
        attempts = None
    if attempts != 0:
        lam.put_function_event_invoke_config(FunctionName=fn, MaximumRetryAttempts=0, MaximumEventAgeInSeconds=900)
        say("a failed run was set to be retried %s by Lambda itself; now 0: a run that fails waits for the next day" % ("twice (the default)" if attempts is None else attempts))
    r.ok("the function and %s %s (%s, target %s) match config.json; once a day, no self-retry" % (sched, live.get("ScheduleExpression"), live.get("ScheduleExpressionTimezone"), fn))

    r.section("The deployed schedule manifest gains this one schedule (nothing else in it is touched)")
    repo_text = (ROOT / MANIFEST).read_text(encoding="utf-8")
    old_text = s3.get_object(Bucket=LIVE, Key=MANIFEST)["Body"].read().decode("utf-8")
    a = entries(json.loads(old_text))
    if ("scheduler", sched) in a:
        e = a[("scheduler", sched)]
        check(e["expr"] == live.get("ScheduleExpression") and e["state"] == "ENABLED", "the deployed manifest already declares %s %s" % (sched, e["expr"]))
        return
    m = re.search(r'  \{\n   "expr": "[^"\n]*",\n   "group": "default",\n   "kind": "scheduler",\n   "name": "%s",\n.*?\n  \}' % re.escape(sched), repo_text, re.S)
    tail = "\n ]\n}\n"
    if not m or not old_text.endswith("  }" + tail):
        stop("the entry was not found in the repo's manifest, or the deployed manifest does not end as expected: nothing is uploaded")
    new_text = old_text[:-len(tail)] + ",\n" + m.group(0) + tail
    b = entries(json.loads(new_text))
    e = b.get(("scheduler", sched)) or {}
    if set(b) - set(a) != {("scheduler", sched)} or any(a[k] != b[k] for k in a) or e.get("expr") != live.get("ScheduleExpression") or fn_of(e["targets"][0]["arn"]) != fn:
        stop("the patched manifest is not the deployed one plus this schedule: nothing is uploaded")
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=old_text.encode("utf-8"), ServerSideEncryption="AES256")
    s3.put_object(Bucket=LIVE, Key=MANIFEST, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
    r.ok("manifest uploaded: %d entries + %s %s; backup backups/schedule-manifest/%s/ in the private bucket" % (len(a), sched, e["expr"], stamp))


def start_once(say, stop, fn, watch_key, wait_s, payload=b"{}"):
    """ONE asynchronous run; returns (started at, the watched key's head) once the key is written after the start."""
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name=REGION)
    lam_once = boto3.client("lambda", region_name=REGION, config=Config(retries={"max_attempts": 0}, read_timeout=60, connect_timeout=20))
    ran = datetime.now(timezone.utc)
    resp = lam_once.invoke(FunctionName=fn, InvocationType="Event", Payload=payload)
    say("ONE run started by hand at %s UTC (HTTP %s)" % (ran.strftime("%H:%M:%S"), resp.get("StatusCode")))
    head = None
    for _ in range(int(wait_s / 6)):
        time.sleep(6)
        try:
            head = s3.head_object(Bucket=LIVE, Key=watch_key)
        except Exception:                        # noqa: BLE001
            head = None
        if head and head["LastModified"] >= ran.replace(microsecond=0):
            say("%s was written %s UTC, %d s after the start" % (watch_key, head["LastModified"].strftime("%H:%M:%S"), (head["LastModified"] - ran).total_seconds()))
            return ran, head
    stop("%s was not written within %d s: the run did not finish; read its log before anything else. It is NOT started again" % (watch_key, wait_s))
