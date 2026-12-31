"""ops 19760 - Risk on, risk off (Khalid, 2026-12-31 01:14 UTC): wait for the deploys, run the engine, then its readers in their daily order, and read every
document back so that all of them give the same call. Counts, dates and the call only."""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
CHAIN = ("justhodl-risk-on-off", "justhodl-regime-verdict", "justhodl-decision-desk", "justhodl-best-trades", "justhodl-tool-verdicts")
s3 = boto3.client("s3", region_name="us-east-1")
lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def has_it(fn):
    try:
        f = lam.get_function(FunctionName=fn)
    except lam.exceptions.ResourceNotFoundException:
        return False
    if f["Configuration"].get("LastUpdateStatus") != "Successful" or f["Configuration"].get("State") != "Active":
        return False
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
    return all(p.name in z.namelist() and z.read(p.name) == p.read_bytes() for p in (ROOT / "aws/lambdas" / fn / "source").glob("*.py"))


with report("ops_19760_risk_on_off_first_run") as r:
    t0, bad = time.time(), []
    for fn in CHAIN:
        while not has_it(fn):
            if time.time() - t0 > 2400:
                r.fail(fn + " is not deployed")
                sys.exit(1)
            time.sleep(15)
        r.log("%s deployed after %d s" % (fn, time.time() - t0))
    for fn in CHAIN:
        a = lam.invoke(FunctionName=fn, Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(a.get("LogResult", "")).decode(errors="replace")
        r.log("%s: %s" % (fn, a["Payload"].read().decode()[:3000 if fn == CHAIN[0] else 700]))
        r.log("REPORT: " + " ".join(x for x in tail.splitlines() if x.startswith("REPORT")))
        if a.get("FunctionError"):
            r.log(tail[-2500:])
            r.fail(fn + " stopped")
            sys.exit(1)
    d, rv, dd, bt = get("data/risk-on-off.json"), get("data/regime-verdict.json"), get("data/decision-desk.json"), get("data/best-trades.json")
    side = d["call"]["state"]
    ax = next(x for x in rv["axes"] if x["id"] == "risk")
    topic = next((x for x in dd.get("topics") or dd.get("macro") or [] if x.get("id") == "risk"), {})
    r.log("call %s; regime %s %s before %s; decisions %s (%s); best trades %s %s" % (side, rv["headline"]["risk"], ax["score"], (ax.get("before") or {}).get("score"), topic.get("label"), topic.get("score"), bt["market"]["action"], bt["market"].get("by")))
    want = {"on": ("up", "buy"), "off": ("down", "wait")}[side]
    if ax["call"] != want[0] or not ax.get("by"):
        bad.append("Market regime")
    if topic and topic.get("call") != want[0]:
        bad.append("Final decisions")
    if bt["market"]["action"] != want[1]:
        bad.append("Best trades")
    for m in d["metrics"]:
        r.log("%-8s %s vote %s since %s value %s line %s day %s from %s" % (m["id"], "votes" if m["votes"] else "shown", m["vote"], m["since"], m["value"], m["line"], m["day"], m["from"]))
    for x in d["spells"][:6]:
        r.log(json.dumps(x))
    r.log("record " + json.dumps(d["record"]))
    r.log("stance: %s | timing: %s" % ((dd.get("conclusion") or {}).get("stance"), json.dumps((rv.get("record") or {}).get("risk_timing", {}).get("test"))[:500]))
    try:
        sc = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-risk-on-off-daily")
        r.log("schedule %s %s %s" % (sc["ScheduleExpression"], sc["ScheduleExpressionTimezone"], sc["State"]))
    except Exception as ex:  # noqa: BLE001
        r.log("schedule not there yet: %s" % type(ex).__name__)
    if bad:
        r.fail("a different call on: " + ", ".join(bad))
        sys.exit(1)
